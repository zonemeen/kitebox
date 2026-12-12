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

	"kitebox"
	"kitebox/internal/docker"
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
	call := func(method, path, idem string, body []byte, expect int) []byte {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, server.URL+"/v1/"+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Idempotency-Key", idem)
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
	start := func(key string, req string) string {
		var box kitebox.Sandbox
		if err := json.Unmarshal(call("POST", "sandboxes", key, []byte(req), 202), &box); err != nil {
			t.Fatal(err)
		}
		boxes = append(boxes, box.ID)
		path := "sandboxes/" + box.ID
		wait(path, kitebox.Ready)
		return path
	}
	const spec = `{"profile":"python","workspace":"saved","ttl_seconds":120}`
	path := start("a", spec)
	call("DELETE", "workspaces/saved", "", nil, 409)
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
	call("DELETE", exec+"/"+x.ID, "", nil, 200)
	if !bytes.Contains(call("GET", exec+"/"+x.ID+"/events", "", nil, 200), []byte("canceled")) {
		t.Fatal("cancel")
	}
	call("DELETE", path, "", nil, 202)
	wait(path, kitebox.Terminated)
	path = start("b", spec)
	if !bytes.Equal(call("GET", path+"/files?path=sub/data", "", nil, 200), payload) {
		t.Fatal("workspace lost")
	}
	call("DELETE", path+"/files?path=sub/data", "", nil, 204)
	call("DELETE", path, "", nil, 202)
	wait(path, kitebox.Terminated)
	call("DELETE", "workspaces/saved", "", nil, 204)
	ephemeral := start("expire", `{"profile":"python","ttl_seconds":7}`)
	if wait(ephemeral, kitebox.Terminated).Reason != "expired" {
		t.Fatal("not expired")
	}
}
