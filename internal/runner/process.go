// Package runner owns only the processes and files of one isolated environment.
package runner

import (
	"context"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/zonemeen/kitebox/internal/wire"
)

const (
	maxOutput = 256 << 10
	maxEvents = 256
	maxJobs   = 128
)

type Server struct {
	wire.UnimplementedRunnerServer
	id        string
	root      *os.Root
	env       []string
	mu        sync.Mutex
	jobs      map[string]*job
	slots     chan struct{}
	services  []*service
	verifyKey []byte
	expires   int64
	timer     *time.Timer
}

func New(id string, root *os.Root, env ...string) *Server {
	defaults := []string{"HOME=" + root.Name(), "TMPDIR=/tmp", "PATH=" + os.Getenv("PATH"), "LANG=C.UTF-8"}
	return &Server{id: id, root: root, env: append(defaults, env...), jobs: make(map[string]*job), slots: make(chan struct{}, 8)}
}

type job struct {
	mu      sync.Mutex
	command *wire.Command
	result  *wire.Result
	cancel  context.CancelFunc
	changed chan struct{}
	events  []*wire.Event
	bytes   int
	seq     uint64
}

func (s *Server) Start(_ context.Context, req *wire.Command) (*wire.Result, error) {
	if req.Id == "" || len(req.Argv) == 0 || req.Argv[0] == "" || req.Timeout < 1 || req.Timeout > 86400 {
		return nil, status.Error(codes.InvalidArgument, "invalid command")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if j := s.jobs[req.Id]; j != nil {
		if j.command != nil && !proto.Equal(j.command, req) {
			return nil, status.Error(codes.AlreadyExists, "execution conflict")
		}
		return j.snapshot(), nil
	}
	// IDs live for the whole sandbox lifetime. Evicting one would allow a replay.
	if len(s.jobs) >= maxJobs {
		return nil, status.Error(codes.ResourceExhausted, "execution budget exhausted")
	}
	select {
	case s.slots <- struct{}{}:
	default:
		return nil, status.Error(codes.ResourceExhausted, "too many concurrent processes")
	}
	// Execution belongs to the sandbox, not to the initiating HTTP connection.
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(req.Timeout)*time.Second)
	j := &job{command: req, result: &wire.Result{Id: req.Id, State: "running"}, cancel: cancel, changed: make(chan struct{})}
	s.jobs[req.Id] = j
	go func() {
		defer func() { <-s.slots }()
		defer cancel()
		j.run(ctx, s.root.Name(), s.env)
	}()
	return j.snapshot(), nil
}

func command(ctx context.Context, dir string, env, argv []string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = env
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
	cmd.WaitDelay = time.Second
	return cmd
}

func (j *job) run(ctx context.Context, dir string, env []string) {
	cmd := command(ctx, dir, env, j.command.Argv)
	cmd.Stdout = output{j, "stdout"}
	cmd.Stderr = output{j, "stderr"}
	err := cmd.Run()
	if cmd.Process != nil {
		_ = cmd.Cancel()
	}
	res := &wire.Result{Id: j.command.Id, State: "exited"}
	switch ctx.Err() {
	case context.Canceled:
		res.State = "canceled"
	case context.DeadlineExceeded:
		res.State = "timed_out"
	default:
		if err != nil && cmd.ProcessState == nil {
			res.State = "failed"
		} else {
			res.ExitCode = proto.Int32(int32(cmd.ProcessState.ExitCode()))
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	j.result = res
	j.append(&wire.Event{Stream: "result", Result: res})
}

type output struct {
	j      *job
	stream string
}

func (w output) Write(p []byte) (int, error) {
	w.j.mu.Lock()
	defer w.j.mu.Unlock()
	w.j.append(&wire.Event{Stream: w.stream, Data: append([]byte(nil), p...)})
	return len(p), nil
}

func (j *job) append(e *wire.Event) {
	j.seq++
	e.Seq = j.seq
	j.events = append(j.events, e)
	j.bytes += len(e.Data)
	for j.bytes > maxOutput || len(j.events) > maxEvents {
		j.bytes -= len(j.events[0].Data)
		j.events[0] = nil
		j.events = j.events[1:]
	}
	close(j.changed)
	j.changed = make(chan struct{})
}

func (j *job) snapshot() *wire.Result {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.result
}

func (s *Server) lookup(id string) (*job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[id]
	if j == nil {
		return nil, status.Error(codes.NotFound, "execution not found")
	}
	return j, nil
}

func (s *Server) Status(_ context.Context, r *wire.Key) (*wire.Result, error) {
	j, err := s.lookup(r.Id)
	if err != nil {
		return nil, err
	}
	return j.snapshot(), nil
}

func (s *Server) Cancel(_ context.Context, r *wire.Key) (*wire.Result, error) {
	if r.Id == "" {
		return nil, status.Error(codes.InvalidArgument, "missing execution id")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j := s.jobs[r.Id]
	if j == nil {
		// The manager has recorded this ID, but Cancel can arrive before Start.
		// Reserve the result under the same lock and budget used for admission.
		if len(s.jobs) >= maxJobs {
			return nil, status.Error(codes.ResourceExhausted, "execution budget exhausted")
		}
		j = &job{result: &wire.Result{Id: r.Id, State: "canceled"}, changed: make(chan struct{})}
		j.append(&wire.Event{Stream: "result", Result: j.result})
		s.jobs[r.Id] = j
	} else if j.cancel != nil {
		j.cancel()
	}
	return j.snapshot(), nil
}

func (s *Server) Follow(cur *wire.Cursor, stream grpc.ServerStreamingServer[wire.Event]) error {
	j, err := s.lookup(cur.Id)
	if err != nil {
		return err
	}
	after := cur.After
	var idle *time.Timer
	var heartbeat <-chan time.Time
	if cur.Keepalive {
		// Open a valid quiet subscription immediately, then only signal on idle.
		idle = time.NewTimer(0)
		defer idle.Stop()
		heartbeat = idle.C
	}
	for {
		j.mu.Lock()
		first := j.seq - uint64(len(j.events))
		var e *wire.Event
		switch {
		case after < first:
			e = &wire.Event{Seq: first, Stream: "gap"}
		case after < j.seq:
			e = j.events[after-first]
		case after > j.seq:
			j.mu.Unlock()
			return status.Error(codes.OutOfRange, "cursor ahead of output")
		}
		done, changed := j.result.State != "running", j.changed
		j.mu.Unlock()
		if e != nil {
			after = e.Seq
		} else if done {
			return nil
		} else {
			select {
			case <-stream.Context().Done():
				return stream.Context().Err()
			case <-changed:
				continue
			case <-heartbeat:
				e = &wire.Event{Stream: "keepalive"}
			}
		}
		if err := stream.Send(e); err != nil {
			return err
		}
		if idle != nil {
			idle.Reset(15 * time.Second)
		}
	}
}
