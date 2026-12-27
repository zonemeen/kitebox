// Package runner owns only the processes and files of one isolated environment.
package runner

import (
	"context"
	"crypto/sha256"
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
	maxOutput  = 256 << 10
	maxEvents  = 256
	maxJobs    = wire.DefaultExecutionLimit
	maxReplays = 16
)

type Server struct {
	wire.UnimplementedRunnerServer
	id        string
	root      *os.Root
	env       []string
	mu        sync.Mutex
	jobs      map[string]*job
	limit     int
	completed []*job
	version   int64
	paused    bool
	slots     chan struct{}
	services  []*service
	verifyKey []byte
	expires   int64
	timer     *time.Timer
}

func New(id string, root *os.Root, env ...string) *Server {
	defaults := []string{"HOME=" + root.Name(), "TMPDIR=/tmp", "PATH=" + os.Getenv("PATH"), "LANG=C.UTF-8"}
	return &Server{id: id, root: root, env: append(defaults, env...), limit: maxJobs, jobs: make(map[string]*job), slots: make(chan struct{}, 8)}
}

type job struct {
	mu       sync.Mutex
	digest   [32]byte
	pid      int
	input    chan *wire.WriteInput
	terminal bool
	closed   bool
	result   *wire.Result
	cancel   context.CancelFunc
	changed  chan struct{}
	events   []*wire.Event
	bytes    int
	seq      uint64
}

func (s *Server) Start(_ context.Context, req *wire.Command) (*wire.Result, error) {
	if !req.Valid() {
		return nil, status.Error(codes.InvalidArgument, "invalid command")
	}
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(req)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid command")
	}
	digest := sha256.Sum256(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	if j := s.jobs[req.Id]; j != nil {
		if j.digest != [32]byte{} && j.digest != digest {
			return nil, status.Error(codes.AlreadyExists, "execution conflict")
		}
		return j.snapshot(), nil
	}
	if s.paused {
		return &wire.Result{Id: req.Id, State: "rejected", Reason: "paused"}, nil
	}
	// IDs live for the whole sandbox lifetime. Evicting one would allow a replay.
	if len(s.jobs) >= s.limit {
		return &wire.Result{Id: req.Id, State: "rejected", Reason: "execution_limit"}, nil
	}
	select {
	case s.slots <- struct{}{}:
	default:
		return &wire.Result{Id: req.Id, State: "rejected", Reason: "concurrency_limit"}, nil
	}
	// Execution belongs to the sandbox, not to the initiating HTTP connection.
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(req.Timeout)*time.Second)
	j := &job{digest: digest, result: &wire.Result{Id: req.Id, State: "running"}, cancel: cancel, changed: make(chan struct{}), terminal: req.Pty}
	if req.Interactive || req.Pty {
		j.input = make(chan *wire.WriteInput, 8)
	}
	s.jobs[req.Id] = j
	go func() {
		defer cancel()
		j.run(ctx, s, req)
		<-s.slots
		s.remember(j)
	}()
	return j.snapshot(), nil
}

// Retain only a digest and terminal result for older executions. Subscribers
// whose cursor is behind the retained tail receive the usual gap then result.
func (s *Server) remember(j *job) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.completed = append(s.completed, j)
	if len(s.completed) <= maxReplays {
		return
	}
	old := s.completed[0]
	s.completed = s.completed[1:]
	old.mu.Lock()
	defer old.mu.Unlock()
	old.events = []*wire.Event{old.events[len(old.events)-1]}
	old.bytes = 0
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
		if len(s.jobs) >= s.limit {
			return nil, status.Error(codes.ResourceExhausted, "execution budget exhausted")
		}
		j = &job{result: &wire.Result{Id: r.Id, State: "canceled"}, changed: make(chan struct{})}
		j.append(&wire.Event{Stream: "result", Result: j.result})
		s.jobs[r.Id] = j
	} else {
		j.mu.Lock()
		if j.cancel != nil {
			j.cancel()
		}
		j.mu.Unlock()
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
