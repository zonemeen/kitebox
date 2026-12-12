package runner

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/protobuf/proto"
)

type service struct {
	spec   wire.Service
	mu     sync.Mutex
	status wire.ServiceStatus
	pid    int
}

// StartServices runs once, before serving RPCs. Managed services live with the
// Runner and never consume execution IDs or get replayed by another controller.
func (s *Server) StartServices(ctx context.Context, specs []wire.Service) func() {
	var wg sync.WaitGroup
	for _, spec := range specs {
		svc := &service{spec: spec, status: wire.ServiceStatus{Name: spec.Name, State: "starting", Restarts: proto.Uint32(0)}}
		s.services = append(s.services, svc)
		wg.Go(func() { svc.supervise(ctx, s.root.Name(), s.env) })
	}
	return wg.Wait
}

func (s *service) ready() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status.State == "ready"
}

func (s *service) supervise(ctx context.Context, dir string, env []string) {
	for attempt := 0; ctx.Err() == nil; attempt++ {
		reason := s.run(ctx, dir, env)
		if ctx.Err() != nil {
			return
		}
		s.mu.Lock()
		s.pid = 0
		s.status.Reason = reason
		if attempt >= s.spec.RestartLimit {
			s.status.State = "failed"
			s.mu.Unlock()
			return
		}
		s.status.State = "restarting"
		s.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second << min(attempt, 4)):
		}
		s.mu.Lock()
		s.status.Restarts = proto.Uint32(uint32(attempt + 1))
		s.status.State = "starting"
		s.status.StartupMs = nil
		s.mu.Unlock()
	}
}

func (s *service) run(ctx context.Context, dir string, env []string) string {
	start := time.Now()
	cmd := command(ctx, dir, env, s.spec.Argv)
	if err := cmd.Start(); err != nil {
		return "start_failed"
	}
	s.mu.Lock()
	s.pid = cmd.Process.Pid
	s.mu.Unlock()
	done := make(chan struct{})
	go func() { _ = cmd.Wait(); close(done) }()
	// Reap the leader and stop descendants even if the leader exited first.
	defer func() { _ = cmd.Cancel(); <-done }()
	grace := time.Duration(s.spec.StartupSeconds) * time.Second
	if grace == 0 {
		grace = 30 * time.Second
	}
	startup, cancel := context.WithDeadline(ctx, start.Add(grace))
	defer cancel()
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	failures := 0
	probeCtx := startup
	for {
		select {
		case <-probeCtx.Done():
			return "startup_timeout"
		case <-done:
			return "exit_" + strconv.Itoa(cmd.ProcessState.ExitCode())
		case <-timer.C:
		}
		ok := s.probe(probeCtx)
		if probeCtx.Err() != nil {
			return "startup_timeout"
		}
		s.mu.Lock()
		if ok {
			if s.status.StartupMs == nil {
				s.status.StartupMs = proto.Int64(time.Since(start).Milliseconds())
				probeCtx = ctx
				cancel()
			}
			s.status.State, s.status.Reason = "ready", ""
			failures = 0
		} else if s.status.StartupMs != nil {
			s.status.State, s.status.Reason = "unhealthy", "probe_failed"
			failures++
		}
		s.mu.Unlock()
		if failures >= 3 {
			return "probe_failed"
		}
		if probeCtx == startup {
			timer.Reset(250 * time.Millisecond)
		} else {
			timer.Reset(time.Second)
		}
	}
}

// Probes stay on loopback. Ignore proxy environment variables and redirects.
var probeClient = &http.Client{
	Transport:     &http.Transport{DisableKeepAlives: true},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	Timeout:       time.Second,
}

func (s *service) probe(ctx context.Context) bool {
	addr := "127.0.0.1:" + strconv.Itoa(s.spec.Port)
	if s.spec.HTTPPath == "" {
		d := net.Dialer{Timeout: time.Second}
		c, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return false
		}
		c.Close()
		return true
	}
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+addr+s.spec.HTTPPath, nil)
	if err != nil {
		return false
	}
	resp, err := probeClient.Do(req)
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode >= 200 && resp.StatusCode < 300
}
