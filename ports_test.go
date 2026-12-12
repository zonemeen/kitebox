package kitebox

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zonemeen/kitebox/internal/runner"
	"github.com/zonemeen/kitebox/internal/wire"
	"golang.org/x/net/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

func TestServicePort(t *testing.T) {
	service := http.NewServeMux()
	service.Handle("/ws", websocket.Handler(func(c *websocket.Conn) { io.Copy(c, c) }))
	service.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		wantAuth := ""
		if r.URL.Path != "/" {
			wantAuth = "service"
		}
		if r.Header.Get("Authorization") != wantAuth || r.Header.Get("Cookie") != "" || r.Header.Get("X-KiteBox-Service-Authorization") != "" {
			t.Error("incorrect upstream headers")
		}
		w.Header().Set("Set-Cookie", "example=1")
		_ = http.NewResponseController(w).EnableFullDuplex()
		io.WriteString(w, r.RequestURI+"\n")
		_ = http.NewResponseController(w).Flush()
		io.Copy(w, r.Body)
	})
	upstream := httptest.NewServer(service)
	defer upstream.Close()
	port := upstream.Listener.Addr().(*net.TCPAddr).Port

	m := testManager(t)
	tenant := testTenant()
	p := tenant.Profiles["dev"]
	p.Ports = []int{port}
	tenant.Profiles["dev"] = p
	b, err := m.Create(t.Context(), tenant, "box", CreateRequest{Profile: "dev", TTL: 60})
	if err != nil || len(b.Ports) != 1 || b.Ports[0] != port {
		t.Fatal(b, err)
	}
	// A config change affects new sandboxes only.
	p.Ports[0] = 4500
	if _, err := m.db.Exec("UPDATE boxes SET state='Ready' WHERE id=$1", b.ID); err != nil {
		t.Fatal(err)
	}
	listener := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	wire.RegisterRunnerServer(s, &runner.Server{})
	go s.Serve(listener)
	defer s.Stop()
	m.conns[b.ID], err = grpc.NewClient("passthrough:///test", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	defer m.disconnect(b.ID)

	api := httptest.NewServer(m.Handler(func(r *http.Request) (Tenant, bool) {
		if r.Header.Get("Authorization") == "other" {
			return Tenant{Name: "other"}, true
		}
		return tenant, r.Header.Get("Authorization") == "controller"
	}))
	defer api.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	base := api.URL + "/v1/sandboxes/" + b.ID + "/ports/"
	url := base + strconv.Itoa(port)
	body := strings.Repeat("x", 100<<10)
	check := func(endpoint, auth string, want int) {
		t.Helper()
		var payload io.Reader = strings.NewReader(body)
		var upload *io.PipeWriter
		if want == 200 && endpoint == url {
			// Hold the request open until the client sees the response headers.
			payload, upload = io.Pipe()
			defer upload.Close()
		}
		req, err := http.NewRequestWithContext(ctx, "POST", endpoint, payload)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", auth)
		path := strings.TrimPrefix(endpoint, url)
		if path == "" {
			path = "/"
		} else {
			req.Header.Set("X-KiteBox-Service-Authorization", "service")
		}
		req.Header.Set("Cookie", "do-not-forward=1")
		res, err := api.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if upload != nil {
			go func() { _, _ = io.WriteString(upload, body); upload.Close() }()
		}
		data, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != want || res.Header.Get("Set-Cookie") != "" {
			t.Fatal(res.Status, err)
		}
		if want == 200 && string(data) != path+"\n"+body {
			t.Fatal("path, query or body changed")
		}
	}
	check(url, "", 401)
	check(url, "other", 404)
	check(base+"4500", "controller", 404)
	check(url, "controller", 200)
	check(url+"/a%2Fb?q=1", "controller", 200)
	cfg, err := websocket.NewConfig("ws"+strings.TrimPrefix(url, "http")+"/ws", api.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Header.Set("Authorization", "controller")
	ws, err := cfg.DialContext(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	ws.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := ws.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(ws, buf); err != nil || string(buf) != "hello" {
		t.Fatal(string(buf), err)
	}
	ws.Close()
	upstream.Close()
	check(url, "controller", 502)
}
