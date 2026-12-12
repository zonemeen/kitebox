package runner

import (
	"context"
	"crypto/ed25519"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestServiceFailurePolicy(t *testing.T) {
	app := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/check" {
			http.Redirect(w, r, "/other", 302)
			return
		}
		w.WriteHeader(200)
	}))
	defer app.Close()
	port := app.Listener.Addr().(*net.TCPAddr).Port
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	s := New("box", root)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	wait := s.StartServices(ctx, []wire.Service{
		{Name: "redirect", Port: port, HTTPPath: "/check", Argv: []string{"sleep", "30"}, StartupSeconds: 1},
		{Name: "exits", Port: 4500, Argv: []string{"sh", "-c", "exit 7"}, RestartLimit: 1},
	})
	wait()
	result, err := s.Check(ctx, &wire.Lease{})
	if err != nil {
		t.Fatal(err)
	}
	a, b := result.Health.Services[0], result.Health.Services[1]
	if a.State != "failed" || a.Reason != "startup_timeout" || a.StartupMs != nil || a.GetRestarts() != 0 ||
		b.State != "failed" || b.Reason != "exit_7" || b.GetRestarts() != 1 {
		t.Fatal(a, b)
	}
	if len(s.jobs) != 0 {
		t.Fatal("service consumed execution budget")
	}
}

func TestRunnerLease(t *testing.T) {
	key, signer, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().Unix() + 30
	s := &Server{id: "box"}
	if err = s.ArmLease(start, key, func() {}); err != nil {
		t.Fatal(err)
	}
	defer s.timer.Stop()
	req := &wire.Lease{ExpiresAt: start + 10}
	req.Signature = ed25519.Sign(signer, wire.LeaseMessage("other", req.ExpiresAt))
	if _, err = s.confirm(req); status.Code(err) != codes.PermissionDenied {
		t.Fatal("foreign extension", err)
	}
	req.Signature = ed25519.Sign(signer, wire.LeaseMessage(s.id, req.ExpiresAt))
	if got, err := s.confirm(req); err != nil || got != start+10 {
		t.Fatal(got, err)
	}
	if got, err := s.confirm(&wire.Lease{ExpiresAt: start}); err != nil || got != start+10 {
		t.Fatal("stale heartbeat shortened lease", got, err)
	}
}
