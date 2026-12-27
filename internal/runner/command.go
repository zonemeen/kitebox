package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/creack/pty"
	"github.com/zonemeen/kitebox/internal/wire"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Each execution owns its environment and working directory. On Linux the
// child enters the open directory, even if a sibling renames it during spawn.
func (j *job) launch(ctx context.Context, s *Server, req *wire.Command) (*exec.Cmd, *os.File, error) {
	dir := s.root.Name()
	if req.Cwd != "" && req.Cwd != "." {
		f, err := s.open(req.Cwd, true)
		if err != nil {
			return nil, nil, err
		}
		defer f.Close()
		dir = filepath.Join(dir, req.Cwd)
		if runtime.GOOS == "linux" {
			dir = fmt.Sprintf("/proc/self/fd/%d", f.Fd())
		}
	}
	env := append([]string{}, s.env...)
	for name, val := range req.Env {
		env = append(env, name+"="+val)
	}
	cmd := command(ctx, dir, env, req.Argv)
	// exec.Command uses the Runner's PATH before Cmd.Env is applied. Resolve
	// explicit overrides per process without mutating other concurrent jobs.
	if path, ok := req.Env["PATH"]; ok && !strings.ContainsRune(req.Argv[0], '/') {
		cmd.Err = exec.ErrNotFound
		for _, element := range filepath.SplitList(path) {
			candidate := filepath.Join(element, req.Argv[0])
			check := candidate
			if !filepath.IsAbs(check) {
				check = filepath.Join(dir, candidate)
			}
			if _, err := exec.LookPath(check); err == nil {
				cmd.Path, cmd.Err = candidate, nil
				break
			}
		}
	}
	var in *os.File
	var err error
	if !req.Pty {
		cmd.Stdout, cmd.Stderr = output{j, "stdout"}, output{j, "stderr"}
		if req.Interactive {
			var reader *os.File
			reader, in, err = os.Pipe()
			if err != nil {
				return nil, nil, err
			}
			defer reader.Close()
			cmd.Stdin = reader
		} else if len(req.Stdin) > 0 {
			cmd.Stdin = bytes.NewReader(req.Stdin)
		}
	}
	// Serialize process creation with pause acknowledgements. Never run a
	// command that was accepted just before the pause and has not spawned yet.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.paused {
		if in != nil {
			in.Close()
		}
		return nil, nil, errPaused
	}
	if req.Pty {
		cmd.SysProcAttr.Setpgid = false // Setsid creates the process group.
		in, err = pty.StartWithSize(cmd, &pty.Winsize{Rows: 24, Cols: 80})
		if err == nil {
			// pty uses File.Fd for ioctls, which puts the master into
			// blocking mode. Close must interrupt both a read and a full write
			// if a background process keeps the slave open.
			if err = unix.SetNonblock(int(in.Fd()), true); err != nil {
				_ = cmd.Cancel()
				_ = cmd.Wait()
			}
		}
	} else {
		err = cmd.Start()
	}
	if err != nil {
		if in != nil {
			in.Close()
		}
		return nil, nil, err
	}
	j.pid = cmd.Process.Pid
	return cmd, in, nil
}

var errPaused = errors.New("paused before spawn")

func (j *job) run(ctx context.Context, s *Server, req *wire.Command) {
	cmd, in, err := j.launch(ctx, s, req)
	if err == nil {
		if in != nil {
			go pumpInput(ctx, in, j.input, req.Stdin, req.Pty)
		}
		var drained chan struct{}
		if req.Pty {
			drained = make(chan struct{})
			go func() { defer close(drained); _, _ = io.Copy(output{j, "stdout"}, in) }()
		}
		err = cmd.Wait()
		s.mu.Lock()
		j.pid = 0
		_ = cmd.Cancel()
		s.mu.Unlock()
		if req.Pty {
			// An orphan holding the slave open must not stall completion.
			select {
			case <-drained:
			case <-time.After(time.Second):
				in.Close()
				<-drained
			}
		}
		if in != nil {
			in.Close()
		}
	}
	res := &wire.Result{Id: req.Id, State: "exited"}
	switch {
	case ctx.Err() == context.Canceled:
		res.State = "canceled"
	case ctx.Err() == context.DeadlineExceeded:
		res.State = "timed_out"
	case err == errPaused:
		res.State, res.Reason = "failed", "paused_before_spawn"
	case cmd == nil || cmd.ProcessState == nil:
		res.State, res.Reason = "failed", "start_failed"
	default:
		res.ExitCode = proto.Int32(int32(cmd.ProcessState.ExitCode()))
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.input, j.cancel = nil, nil
	j.result = res
	j.append(&wire.Event{Stream: "result", Result: res})
}

// Admission is bounded. A process that never reads stdin cannot hold an RPC
// open or block cancellation, even with a full pipe.
func (s *Server) Input(_ context.Context, in *wire.WriteInput) (*wire.Empty, error) {
	if !in.Valid() {
		return nil, status.Error(codes.InvalidArgument, "invalid input")
	}
	j, err := s.lookup(in.Id)
	if err != nil {
		return nil, err
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.input == nil || j.closed || (in.Rows != 0 && !j.terminal) {
		return nil, status.Error(codes.FailedPrecondition, "input unavailable")
	}
	select {
	case j.input <- in:
		j.closed = in.Eof
		return &wire.Empty{}, nil
	default:
		return nil, status.Error(codes.ResourceExhausted, "input queue full")
	}
}

func pumpInput(ctx context.Context, f *os.File, queue <-chan *wire.WriteInput, initial []byte, terminal bool) {
	if len(initial) > 0 {
		if _, err := f.Write(initial); err != nil {
			return
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case in := <-queue:
			if in.Rows != 0 {
				// Resize without switching the master back to blocking I/O.
				if conn, err := f.SyscallConn(); err == nil {
					_ = conn.Control(func(fd uintptr) {
						_ = unix.IoctlSetWinsize(int(fd), unix.TIOCSWINSZ, &unix.Winsize{Row: uint16(in.Rows), Col: uint16(in.Cols)})
					})
				}
			}
			if len(in.Data) > 0 {
				if _, err := f.Write(in.Data); err != nil {
					return
				}
			}
			if in.Eof {
				if terminal {
					_, _ = f.Write([]byte{4})
				} else {
					f.Close()
				}
				return
			}
		}
	}
}

// Only the Runner manages these groups. Its own lease timer and the command
// deadlines keep running while jobs are suspended.
func (s *Server) setPaused(paused bool) error {
	if paused == s.paused {
		return nil
	}
	if len(s.services) != 0 {
		return status.Error(codes.FailedPrecondition, "managed services cannot pause")
	}
	sig := syscall.SIGSTOP
	if !paused {
		sig = syscall.SIGCONT
	}
	for _, j := range s.jobs {
		if j.pid != 0 {
			if err := syscall.Kill(-j.pid, sig); err != nil && err != syscall.ESRCH {
				return err
			}
		}
	}
	s.paused = paused
	return nil
}
