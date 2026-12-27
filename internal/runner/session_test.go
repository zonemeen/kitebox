package runner

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestExecutionBudgetAndReplay(t *testing.T) {
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	s := New("test", root)
	if s.ConfigureLimit(-1) == nil || s.ConfigureLimit(4097) == nil {
		t.Fatal("invalid limit accepted")
	}
	if err = s.ConfigureLimit(140); err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 20*time.Second)
	defer stop()
	req := &wire.Command{Id: "0", Argv: []string{"sh", "-c", "echo a >> marker; echo hi"}, Timeout: 5}
	for i := 0; i < 140; i++ {
		cmd := &wire.Command{Id: fmt.Sprint(i), Argv: req.Argv, Timeout: 5}
		if i > 0 {
			cmd.Argv = []string{"true"}
		}
		res, err := s.Start(ctx, cmd)
		if err != nil || res.State == "rejected" {
			t.Fatal(i, err, res)
		}
		job, _ := s.lookup(cmd.Id)
		for {
			job.mu.Lock()
			done, changed := job.result.State != "running", job.changed
			job.mu.Unlock()
			if done {
				break
			}
			select {
			case <-changed:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		}
	}
	h, err := s.Check(ctx, &wire.Lease{})
	if err != nil || h.Health.GetExecutionLimit() != 140 || h.Health.ExecutionsRemaining == nil || *h.Health.ExecutionsRemaining != 0 {
		t.Fatal(h, err)
	}
	if old, err := s.Start(ctx, req); err != nil || old.State != "exited" {
		t.Fatal("replay", old, err)
	}
	if data, err := root.ReadFile("marker"); err != nil || string(data) != "a\n" {
		t.Fatal(string(data), err)
	}
	old, _ := s.lookup("0")
	old.mu.Lock()
	if len(old.events) != 1 || old.events[0].Stream != "result" || old.bytes != 0 || old.seq < 2 {
		t.Error("completed output was not evicted")
	}
	old.mu.Unlock()
	req.Argv = []string{"false"}
	if _, err = s.Start(ctx, req); status.Code(err) != codes.AlreadyExists {
		t.Fatal("changed replay", err)
	}
	req.Id = "new"
	if x, err := s.Start(ctx, req); err != nil || x.State != "rejected" || x.Reason != "execution_limit" {
		t.Fatal(x, err)
	}
}

func TestPauseFencing(t *testing.T) {
	pub, key, _ := ed25519.GenerateKey(nil)
	s := &Server{id: "test"}
	exp := time.Now().Unix() + 60
	if err := s.ArmLease(exp, pub, func() {}); err != nil {
		t.Fatal(err)
	}
	defer s.timer.Stop()
	check := func(v int64, paused bool) bool {
		req := &wire.Lease{Version: v, Paused: paused, ExpiresAt: exp, StateSignature: ed25519.Sign(key, wire.StateMessage("test", v, exp, paused))}
		res, err := s.Check(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		return res.Health.Paused
	}
	if !check(4, true) || !check(3, false) || check(5, false) || check(4, true) {
		t.Fatal("stale check overwrote pause state")
	}
	if _, err := s.Check(t.Context(), &wire.Lease{Version: 6, Paused: true}); status.Code(err) != codes.PermissionDenied {
		t.Fatal("unsigned state", err)
	}
}

func TestInteractiveExecution(t *testing.T) {
	c, _ := client(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for i := 0; i < 8; i++ {
		if _, err := c.Start(ctx, &wire.Command{Id: fmt.Sprint(i), Argv: []string{"cat"}, Interactive: true, Timeout: 8}); err != nil {
			t.Fatal(err)
		}
	}
	if x, err := c.Start(ctx, &wire.Command{Id: "overflow", Argv: []string{"true"}, Timeout: 1}); err != nil || x.Reason != "concurrency_limit" {
		t.Fatal(x, err)
	}
	if _, err := c.Input(ctx, &wire.WriteInput{Id: "0", Rows: 2, Cols: 2}); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		id := fmt.Sprint(i)
		if _, err := c.Input(ctx, &wire.WriteInput{Id: id, Data: []byte("hello"), Eof: true}); err != nil {
			t.Fatal(err)
		}
		stream, err := c.Follow(ctx, &wire.Cursor{Id: id})
		if err != nil {
			t.Fatal(err)
		}
		if e, err := stream.Recv(); err != nil || string(e.Data) != "hello" {
			t.Fatal(e, err)
		}
		if e, err := stream.Recv(); err != nil || e.GetResult().GetState() != "exited" {
			t.Fatal(e, err)
		}
	}
}
