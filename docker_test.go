package kitebox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zonemeen/kitebox"
	"github.com/zonemeen/kitebox/internal/docker"
)

func TestDocker(t *testing.T) {
	if os.Getenv("KITEBOX_TEST_DOCKER") != "1" {
		t.Skip("run make test-docker")
	}
	runner, err := filepath.Abs(runnerPath())
	if err != nil {
		t.Fatal(err)
	}
	rt := docker.Runtime{Runner: runner}
	raw, err := os.ReadFile("kitebox.json")
	if err != nil {
		t.Fatal(err)
	}
	var cfg struct {
		Tenants []kitebox.Tenant `json:"tenants"`
	}
	if err = json.Unmarshal(raw, &cfg); err != nil {
		t.Fatal(err)
	}
	tenant := cfg.Tenants[0]
	tenant.WorkspaceLimit = 1
	custom := tenant.Profiles["python"]
	custom.WorkDir, custom.UID, custom.GID = "/project", 1101, 1202
	custom.Mounts = []kitebox.Mount{{Path: "/scratch", SizeMiB: 16}}
	custom.Env = map[string]string{"TMPDIR": "/scratch"}
	tenant.Profiles["custom"] = custom
	// The socket opens before the application is ready. A marker can also
	// simulate a non-responsive process without terminating the listener.
	app := custom
	app.Ports = []int{4500}
	app.Services = []kitebox.Service{{Name: "api", Port: 4500, HTTPPath: "/ready", RestartLimit: 1, Argv: []string{"python", "-c", `import http.server, os, time
from pathlib import Path
Path('hang').unlink(missing_ok=True)
started=time.monotonic()
with open('boots','a') as out: out.write('x')
class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if Path('hang').exists(): time.sleep(20)
        if self.path=='/ready' and time.monotonic()-started<1.5: self.send_response(503)
        else: self.send_response(200)
        self.end_headers()
        self.wfile.write(b'ok')
http.server.HTTPServer(('127.0.0.1',4500), Handler).serve_forever()`}}}
	tenant.Profiles["app"] = app
	broken := custom
	broken.Services = []kitebox.Service{{Name: "init", Port: 4500, Argv: []string{"sh", "-c", "echo data > marker; exit 1"}}}
	tenant.Profiles["broken"] = broken
	dbPath := filepath.Join(t.TempDir(), "test.db")
	var server *httptest.Server
	var shutdown func()
	boot := func() {
		db, err := kitebox.Open(dbPath)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		m := kitebox.New(db, rt)
		done := make(chan struct{})
		go func() { defer close(done); m.Run(ctx) }()
		server = httptest.NewServer(m.Handler(func(r *http.Request) (kitebox.Tenant, bool) { return tenant, true }))
		shutdown = func() { server.Close(); cancel(); <-done; db.Close(); shutdown = func() {} }
	}
	boot()
	defer func() { shutdown() }()
	call := func(method, path, key string, body []byte, expect int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, server.URL+"/v1/"+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if key != "" {
			if strings.HasPrefix(path, "workspaces/") {
				req.Header.Set("If-Match", `"`+key+`"`)
			} else {
				req.Header.Set("Idempotency-Key", key)
			}
		}
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != expect {
			t.Fatalf("%s %s: %v %d %.200s", method, path, err, res.StatusCode, data)
		}
		return data
	}
	wait := func(path, state string) kitebox.Sandbox {
		t.Helper()
		var box kitebox.Sandbox
		for range 200 {
			box = kitebox.Sandbox{}
			if err := json.Unmarshal(call("GET", path, "", nil, 200), &box); err != nil {
				t.Fatal(err)
			}
			if box.State == state {
				return box
			}
			time.Sleep(100 * time.Millisecond)
		}
		t.Fatalf("expected %s, got %+v", state, box)
		return box
	}
	var boxes []string
	defer func() {
		for _, id := range boxes {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_ = rt.Destroy(ctx, kitebox.Instance{ID: id})
			cancel()
		}
	}()
	create := func(key string, req string) string {
		var box kitebox.Sandbox
		if err := json.Unmarshal(call("POST", "sandboxes", key, []byte(req), 202), &box); err != nil {
			t.Fatal(err)
		}
		boxes = append(boxes, box.ID)
		return "sandboxes/" + box.ID
	}
	const spec = `{"profile":"python","workspace":"saved","ttl_seconds":120}`
	path := create("a", spec)
	workspaceID := wait(path, kitebox.Ready).WorkspaceID
	call("DELETE", "workspaces/saved", workspaceID, nil, 409)
	payload := bytes.Repeat([]byte{0, 255, 1, 2}, 1<<20)
	begin := time.Now()
	call("PUT", path+"/files?path=sub/data", "", payload, 204)
	data := call("GET", path+"/files?path=sub/data", "", nil, 200)
	if !bytes.Equal(data, payload) {
		t.Fatal("round trip")
	}
	t.Log("4 MiB upload and download", time.Since(begin))
	call("GET", path+"/entries?path=sub", "", nil, 200)
	call("PUT", path+"/files?path=../outside", "", payload[:8], 400)
	exec := path + "/executions"
	// Leave one result unread until after another controller takes over and deletes the box.
	unread := []byte(`{"argv":["sh","-c","exit 7"],"timeout_seconds":5}`)
	var saved kitebox.Execution
	if err := json.Unmarshal(call("POST", exec, "unread", unread, 202), &saved); err != nil {
		t.Fatal(err)
	}
	cmd := []byte(`{"argv":["python","-c","import time;open('count','a').write('x');time.sleep(1);print('ok')"],"timeout_seconds":10}`)
	var x kitebox.Execution
	if err := json.Unmarshal(call("POST", exec, "cmd", cmd, 202), &x); err != nil {
		t.Fatal(err)
	}
	if x.State != "running" {
		t.Fatalf("unexpected status %+v", x)
	}
	shutdown()
	boot()
	var dup kitebox.Execution
	if err := json.Unmarshal(call("POST", exec, "cmd", cmd, 202), &dup); err != nil || dup.ID != x.ID {
		t.Fatal("duplicate")
	}
	events := string(call("GET", exec+"/"+x.ID+"/events", "", nil, 200))
	if !strings.Contains(events, "event: stdout") || !strings.Contains(events, `"exit_code":0`) {
		t.Fatal(events)
	}
	if data := call("GET", path+"/files?path=count", "", nil, 200); string(data) != "x" {
		t.Fatal("command ran twice")
	}
	sleep := []byte(`{"argv":["sleep","30"],"timeout_seconds":35}`)
	if err := json.Unmarshal(call("POST", exec, "stop", sleep, 202), &x); err != nil {
		t.Fatal(err)
	}
	quiet, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(quiet, "GET", server.URL+"/v1/"+exec+"/"+x.ID+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	stream.Body.Close()
	if stream.StatusCode != 200 || stream.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatal("quiet subscription", stream.Status)
	}
	call("DELETE", exec+"/"+x.ID, "", nil, 200)
	if !bytes.Contains(call("GET", exec+"/"+x.ID+"/events", "", nil, 200), []byte("canceled")) {
		t.Fatal("cancel")
	}
	call("DELETE", path, "", nil, 202)
	wait(path, kitebox.Terminated)
	if err := json.Unmarshal(call("POST", exec, "unread", unread, 202), &dup); err != nil || dup.ID != saved.ID || dup.State != "exited" || dup.ExitCode == nil || *dup.ExitCode != 7 {
		t.Fatal("lost execution result", dup, err)
	}
	call("POST", exec, "unread", cmd, 409)
	path = create("b", spec)
	if wait(path, kitebox.Ready).WorkspaceID != workspaceID {
		t.Fatal("workspace identity changed")
	}
	if !bytes.Equal(call("GET", path+"/files?path=sub/data", "", nil, 200), payload) {
		t.Fatal("workspace lost")
	}
	call("DELETE", path+"/files?path=sub/data", "", nil, 204)
	call("DELETE", path, "", nil, 202)
	wait(path, kitebox.Terminated)
	checkLoss := func(volume string) {
		t.Helper()
		// Remove only the disposable test volume, leaving its database record intact.
		if err := rt.Release(t.Context(), volume); err != nil {
			t.Fatal(err)
		}
		if lost := wait(create("lost-"+volume, spec), kitebox.Terminated); lost.Reason != "workspace_missing" || lost.WorkspaceID != volume {
			t.Fatal("unexpected outcome after volume loss", lost)
		}
		for range 2 {
			call("DELETE", "workspaces/saved", volume, nil, 204)
		}
	}
	checkLoss(workspaceID)
	first := wait(create("broken", `{"profile":"broken","workspace":"saved","ttl_seconds":60}`), kitebox.Terminated)
	if first.Reason != "service_failed" {
		t.Fatal("expected failure before readiness", first)
	}
	checkLoss(first.WorkspaceID)
	path = create("replacement", spec)
	replacement := wait(path, kitebox.Ready).WorkspaceID
	call("PUT", path+"/files?path=marker", "", []byte("new"), 204)
	call("DELETE", path, "", nil, 202)
	wait(path, kitebox.Terminated)
	call("DELETE", "workspaces/saved", "", nil, 428)
	call("DELETE", "workspaces/saved", workspaceID, nil, 412)
	path = create("verify", spec)
	wait(path, kitebox.Ready)
	if string(call("GET", path+"/files?path=marker", "", nil, 200)) != "new" {
		t.Fatal("stale delete removed replacement data")
	}
	call("DELETE", path, "", nil, 202)
	wait(path, kitebox.Terminated)
	call("DELETE", "workspaces/saved", replacement, nil, 204)
	service := create("app", `{"profile":"app","ttl_seconds":75}`)
	ready := wait(service, kitebox.Ready)
	if ready.Health == nil || len(ready.Health.Services) != 1 || ready.Health.Services[0].GetStartupMs() < 1500 ||
		ready.Health.MemoryBytes == nil || ready.Health.CpuUsageUsec == nil || ready.Health.Services[0].RssBytes == nil || ready.Health.Services[0].CpuUsageUsec == nil {
		t.Fatal("incorrect readiness or resource sample", ready.Health)
	}
	t.Log("application ready", ready.Health)
	if string(call("GET", service+"/ports/4500/", "", nil, 200)) != "ok" {
		t.Fatal("service proxy")
	}
	shutdown()
	boot()
	if got := string(call("GET", service+"/files?path=boots", "", nil, 200)); got != "x" {
		t.Fatal("controller replayed service", got)
	}
	// Leave a result unread through automatic expiry, shorter than a normal probe interval.
	short := create("short", `{"profile":"python","ttl_seconds":7}`)
	wait(short, kitebox.Ready)
	if err := json.Unmarshal(call("POST", short+"/executions", "unread", unread, 202), &saved); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(call("POST", service+"/executions", "stop", sleep, 202), &x); err != nil {
		t.Fatal(err)
	}
	for attempt := 0; attempt <= 1; attempt++ {
		call("PUT", service+"/files?path=hang", "", []byte("1"), 204)
		wait(service, kitebox.Unavailable)
		call("GET", service+"/ports/4500/", "", nil, 409)
		if attempt == 0 {
			call("POST", service+"/executions", "blocked", cmd, 409)
			call("PUT", service+"/files?path=blocked", "", []byte("1"), 409)
			run := service + "/executions/" + x.ID
			call("GET", run, "", nil, 200)
			call("DELETE", run, "", nil, 200)
			if !bytes.Contains(call("GET", run+"/events", "", nil, 200), []byte("canceled")) {
				t.Fatal("could not cancel while service was unhealthy")
			}
			recovered := wait(service, kitebox.Ready)
			if recovered.Health.Services[0].GetRestarts() != 1 || recovered.Health.Services[0].Reason != "" || string(call("GET", service+"/files?path=boots", "", nil, 200)) != "xx" {
				t.Fatal("restart", recovered.Health)
			}
			t.Log("recovered", recovered.Health)
		}
	}
	failed := wait(service, kitebox.Terminated)
	if failed.Reason != "service_failed" || failed.Health.Services[0].Reason != "probe_failed" || failed.Health.Services[0].GetRestarts() != 1 {
		t.Fatal("restart budget", failed)
	}
	t.Log("restart budget exhausted", failed.Health)
	if wait(short, kitebox.Terminated).Reason != "expired" {
		t.Fatal("expected automatic expiry")
	}
	var result kitebox.Execution
	if err := json.Unmarshal(call("GET", short+"/executions/"+saved.ID, "", nil, 200), &result); err != nil || result.State != "exited" || result.ExitCode == nil || *result.ExitCode != 7 {
		t.Fatal("lost result at expiry", result, err)
	}
	ephemeral := create("expire", `{"profile":"custom","ttl_seconds":7}`)
	original := wait(ephemeral, kitebox.Ready)
	verify := []byte(`{"argv":["python","-c","import os,tempfile; assert (os.getcwd(),os.getuid(),os.getgid(),tempfile.gettempdir()) == ('/project',1101,1202,'/scratch'); open('custom','w').write(os.environ['HOME'])"],"timeout_seconds":3}`)
	if err := json.Unmarshal(call("POST", ephemeral+"/executions", "custom", verify, 202), &x); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(call("GET", ephemeral+"/executions/"+x.ID+"/events", "", nil, 200), []byte(`"exit_code":0`)) ||
		string(call("GET", ephemeral+"/files?path=custom", "", nil, 200)) != "/project" {
		t.Fatal("custom profile")
	}
	renewal, _ := json.Marshal(map[string]int64{"expires_at": original.Expires + 5, "version": original.Version})
	call("POST", ephemeral+"/renew", "", renewal, 200)
	shutdown()
	// No controller, reconciliation loop or database connection is running.
	running := func() bool {
		out, err := osexec.CommandContext(t.Context(), "docker", "ps", "--filter", "label=kitebox.id="+original.ID, "--format", "{{.ID}}").Output()
		if err != nil {
			t.Fatal(err)
		}
		return len(out) > 0
	}
	time.Sleep(time.Until(time.Unix(original.Expires+1, 0)))
	if !running() {
		t.Fatal("renewal did not reach the Runner")
	}
	time.Sleep(time.Until(time.Unix(original.Expires+6, 0)))
	for range 20 {
		if !running() {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if running() {
		t.Fatal("expired workload survived controller outage")
	}
	t.Log("renewed container expired offline")
	boot()
	if wait(ephemeral, kitebox.Terminated).Reason != "expired" {
		t.Fatal("not expired")
	}
}

func runnerPath() string {
	if path := os.Getenv("KITEBOX_TEST_RUNNER"); path != "" {
		return path
	}
	return "bin/kitebox-runner"
}
