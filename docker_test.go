package kitebox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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
	runner, err := filepath.Abs("bin/kitebox-runner")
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
		shutdown = func() { server.Close(); cancel(); <-done; db.Close() }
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
	if err := json.Unmarshal(call("POST", exec, "stop", []byte(`{"argv":["sleep","30"],"timeout_seconds":35}`), 202), &x); err != nil {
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
	// Remove only the disposable test volume, leaving its database record intact.
	if err := rt.Release(t.Context(), workspaceID); err != nil {
		t.Fatal(err)
	}
	if lost := wait(create("lost", spec), kitebox.Terminated); lost.Reason != "workspace_missing" {
		t.Fatal("unexpected outcome after volume loss", lost)
	}
	for range 2 {
		call("DELETE", "workspaces/saved", workspaceID, nil, 204)
	}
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
	ephemeral := create("expire", `{"profile":"custom","ttl_seconds":7}`)
	wait(ephemeral, kitebox.Ready)
	verify := []byte(`{"argv":["python","-c","import os,tempfile; assert (os.getcwd(),os.getuid(),os.getgid(),tempfile.gettempdir()) == ('/project',1101,1202,'/scratch'); open('custom','w').write(os.environ['HOME'])"],"timeout_seconds":3}`)
	if err := json.Unmarshal(call("POST", ephemeral+"/executions", "custom", verify, 202), &x); err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(call("GET", ephemeral+"/executions/"+x.ID+"/events", "", nil, 200), []byte(`"exit_code":0`)) ||
		string(call("GET", ephemeral+"/files?path=custom", "", nil, 200)) != "/project" {
		t.Fatal("custom profile")
	}
	if wait(ephemeral, kitebox.Terminated).Reason != "expired" {
		t.Fatal("not expired")
	}
}
