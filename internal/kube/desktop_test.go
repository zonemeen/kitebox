//go:build kubernetes

package kube

import (
	"bufio"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/zonemeen/kitebox"
	"k8s.io/client-go/rest"
)

func TestDesktop(t *testing.T) {
	ns := os.Getenv("KITEBOX_TEST_NS")
	if !strings.HasPrefix(ns, "kitebox-test-") {
		t.Skip("run tests/desktop.sh")
	}
	cfg := &rest.Config{Host: "http://localhost", Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", os.Getenv("KITEBOX_TEST_SOCKET"))
	}}}
	ctx := t.Context()
	key := rand.Text() + rand.Text()
	rt, err := New(cfg, ns, "test-runner", "hostpath", key)
	if err != nil {
		t.Fatal(err)
	}
	if err = rt.checkPolicy(ctx); err != nil {
		t.Fatal(err)
	}
	// The desktop host cannot route to Pod IPs. Only the test supplies a
	// port-forward, through which the production mutual TLS handshake runs.
	rt.dial = func(_ context.Context, _ string) (net.Conn, error) {
		probe := exec.CommandContext(ctx, "kubectl", "--context", "docker-desktop", "-n", ns, "get", "pods", "-l", "kitebox.io/role=sandbox", "-o", "name")
		pod, err := probe.Output()
		if err != nil {
			return nil, err
		}
		cmd := exec.CommandContext(ctx, "kubectl", "--context", "docker-desktop", "-n", ns, "port-forward", "--address", "127.0.0.1", strings.TrimSpace(string(pod)), ":8443")
		out, err := cmd.StdoutPipe()
		if err != nil {
			return nil, err
		}
		if err := cmd.Start(); err != nil {
			return nil, err
		}
		line, _ := bufio.NewReader(out).ReadString('\n')
		go cmd.Wait()
		var port int
		if _, err = fmt.Sscanf(line, "Forwarding from 127.0.0.1:%d", &port); err != nil {
			return nil, err
		}
		return net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 2*time.Second)
	}
	dsn := os.Getenv("KITEBOX_TEST_PG")
	db, err := kitebox.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db2, err := kitebox.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	rt2, err := New(cfg, ns, "test-runner", "hostpath", key)
	if err != nil {
		t.Fatal(err)
	}
	rt2.dial = rt.dial
	a, b := kitebox.New(db, rt), kitebox.New(db2, rt2)
	parent, stop := context.WithCancel(ctx)
	done := make(chan bool, 2)
	for _, mgr := range []*kitebox.Manager{a, b} {
		go func() { mgr.Run(parent); done <- true }()
	}
	defer func() { stop(); <-done; <-done }()
	tenant := kitebox.Tenant{Name: "test", Limit: 1, WorkspaceLimit: 1, Profiles: map[string]kitebox.Profile{"demo": {
		Image:     "redis:7@sha256:2e3eb11462c4e3759e6972678dd051d150ff54b1e60714b3c33b701260172a90",
		CPUMillis: 200, MemoryMiB: 128, DiskMiB: 64,
		Services: []kitebox.Service{{Name: "cache", Port: 6379, RestartLimit: 1,
			Argv: []string{"redis-server", "--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir", "/tmp"}}},
	}}}
	request := kitebox.CreateRequest{Profile: "demo", TTL: 180, Workspace: "test"}
	var workspaceID string
	for cycle := range 2 {
		k := fmt.Sprint(cycle)
		box, err := a.Create(ctx, tenant, k, request)
		if err != nil {
			t.Fatal(err)
		}
		if box.WorkspaceID == "" || cycle > 0 && box.WorkspaceID != workspaceID {
			t.Fatal("workspace identity changed on reattachment")
		}
		workspaceID = box.WorkspaceID
		replay, err := b.Create(ctx, tenant, k, request)
		if err != nil || replay.ID != box.ID {
			t.Fatalf("replay %v", err)
		}
		if _, err = b.Create(ctx, tenant, k+"other", request); !errors.Is(err, kitebox.ErrQuota) {
			t.Fatalf("quota %v", err)
		}
		budget := tenant
		budget.Limit = 2
		budget.Quota = &kitebox.Quota{CPUMillis: 200, MemoryMiB: 128, StorageMiB: 96}
		if _, err = b.Create(ctx, budget, k+"budget", kitebox.CreateRequest{Profile: "demo", TTL: 60}); !errors.Is(err, kitebox.ErrQuota) {
			t.Fatalf("resource quota across replicas: %v", err)
		}
		wait := func(state string) {
			t.Helper()
			for range 100 {
				box, err = b.Get(ctx, "test", box.ID)
				if err != nil {
					t.Fatal(err)
				}
				if box.State == state {
					return
				}
				time.Sleep(time.Second)
			}
			t.Fatalf("got %v waiting for %s", box, state)
		}
		wait(kitebox.Ready)
		if box.Health == nil || len(box.Health.Services) != 1 || box.Health.Services[0].State != "ready" || box.Health.Services[0].StartupMs == nil {
			t.Fatalf("missing service status: %v", box.Health)
		}
		t.Log("ready", box.Health)
		if _, err = b.Renew(ctx, "test", box.ID, box.Expires+10, box.Version); err != nil {
			t.Fatal(err)
		}
		if _, err = a.Renew(ctx, "test", box.ID, box.Expires+20, box.Version); !errors.Is(err, kitebox.ErrConflict) {
			t.Fatalf("stale version %v", err)
		}
		// The inner shell exits first. Its short-lived child must be reaped by PID 1.
		script := `echo saved > marker
			child=$(sh -c 'sleep 0.1 >/dev/null 2>&1 & echo $!')
			sleep 1
			test ! -e /proc/$child/status`
		if cycle == 1 {
			script = "grep -qx saved marker"
		}
		run, err := a.Start(ctx, "test", box.ID, "once", kitebox.Command{Argv: []string{"/bin/sh", "-ec", script}, Timeout: 10})
		if err != nil {
			t.Fatal(err)
		}
		for range 50 {
			run, err = b.Execution(ctx, "test", box.ID, run.ID, false)
			if err != nil {
				t.Fatal(err)
			}
			if run.State == "exited" {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if run.ExitCode == nil || *run.ExitCode != 0 {
			t.Fatalf("unexpected execution %+v", run)
		}
		if cycle == 0 {
			if _, err = a.Start(ctx, "test", box.ID, "restart", kitebox.Command{Argv: []string{"redis-cli", "shutdown", "nosave"}, Timeout: 5}); err != nil {
				t.Fatal(err)
			}
			for range 40 {
				box, err = b.Get(ctx, "test", box.ID)
				if err != nil {
					t.Fatal(err)
				}
				if box.State == kitebox.Ready && box.Health.Services[0].GetRestarts() == 1 {
					break
				}
				time.Sleep(250 * time.Millisecond)
			}
			if box.State != kitebox.Ready || box.Health.Services[0].GetRestarts() != 1 {
				t.Fatal("no recovery", box.State, box.Health)
			}
			t.Log("recovered", box.Health)
		}
		if err = b.Delete(ctx, "test", box.ID); err != nil {
			t.Fatal(err)
		}
		wait(kitebox.Terminated)
		t.Log("confirmed deletion, cycle", cycle)
	}
	for range 30 {
		err = a.Release(ctx, "test", "test", workspaceID)
		if err == nil {
			// A reattachment must never recreate a missing PVC.
			i := kitebox.Instance{Volume: workspaceID, Profile: tenant.Profiles["demo"]}
			if err := rt.ensureVolume(ctx, i); !errors.Is(err, kitebox.ErrWorkspaceMissing) {
				t.Fatal("missing PVC", err)
			}
			return
		}
		if !errors.Is(err, kitebox.ErrPending) {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
	}
	t.Fatal("workspace release not confirmed")
}
