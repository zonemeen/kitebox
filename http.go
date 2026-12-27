package kitebox

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Authenticate returns the server-authorized tenant, never a client-selected tenant ID.
type Authenticate func(*http.Request) (Tenant, bool)
type handler func(http.ResponseWriter, *http.Request, Tenant) error

var workspaceTag = regexp.MustCompile(`^"[0-9a-f]{32}"$`)

func (m *Manager) Handler(auth Authenticate) http.Handler {
	mux := http.NewServeMux()
	var counts [6]atomic.Uint64
	files := make(chan struct{}, 16)
	streams := make(chan struct{}, 128)
	control := make(chan struct{}, 64)
	route := func(pattern string, slots chan struct{}, h handler) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			t, ok := auth(r)
			if !ok {
				counts[4].Add(1)
				w.Header().Set("WWW-Authenticate", "Bearer")
				reply(w, 401, map[string]string{"error": "unauthorized"})
				return
			}
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			default:
				counts[4].Add(1)
				reply(w, 429, map[string]string{"error": "busy"})
				return
			}
			timeout := 10 * time.Second
			if slots == files {
				timeout = 2 * time.Minute
			}
			if slots == streams {
				timeout = MaxLife
			}
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			if slots != streams {
				rc := http.NewResponseController(w)
				_ = rc.SetReadDeadline(time.Now().Add(timeout))
				_ = rc.SetWriteDeadline(time.Now().Add(timeout + time.Second))
			}
			out := &response{ResponseWriter: w}
			start := time.Now()
			err := h(out, r.WithContext(ctx), t)
			if err != nil && out.code == 0 {
				code, msg := httpError(err)
				reply(out, code, map[string]string{"error": msg})
			}
			if out.code == 0 {
				out.WriteHeader(http.StatusNoContent)
			}
			if out.code < 600 {
				counts[out.code/100].Add(1)
			}
			if r.Method != "GET" || out.code >= 400 {
				slog.Info("request", "tenant", t.Name, "route", pattern, "sandbox", r.PathValue("box"), "execution", r.PathValue("run"), "status", out.code, "ms", time.Since(start).Milliseconds())
			}
		})
	}
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if m.db.PingContext(ctx) != nil {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})
	route("GET /metrics", control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		// Release the database cursor before waiting on the HTTP client.
		var out strings.Builder
		if err := m.metrics(r.Context(), t.Name, &out); err != nil {
			return err
		}
		for _, n := range []int{2, 4, 5} {
			fmt.Fprintf(&out, "kitebox_requests_total{class=\"%dxx\"} %d\n", n, counts[n].Load())
		}
		_, err := io.WriteString(w, out.String())
		return err
	})
	route("POST /v1/sandboxes", control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		var in CreateRequest
		if err := decode(w, r, &in); err != nil {
			return err
		}
		b, err := m.Create(r.Context(), t, r.Header.Get("Idempotency-Key"), in)
		if err != nil {
			return err
		}
		return reply(w, 202, b)
	})
	route("GET /v1/sandboxes", control, listPage(m.List))
	route("GET /v1/workspaces", control, listPage(m.ListWorkspaces))
	const box = "/v1/sandboxes/{box}"
	for _, op := range []string{"pause", "resume"} {
		route("POST "+box+"/"+op, control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
			var req struct {
				Version int64 `json:"version"`
			}
			if err := decode(w, r, &req); err != nil {
				return err
			}
			b, err := m.SetPaused(r.Context(), t.Name, r.PathValue("box"), op == "pause", req.Version)
			if err != nil {
				return err
			}
			return reply(w, 200, b)
		})
	}
	route("GET "+box+"/budget", control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		h, err := m.Budget(r.Context(), t.Name, r.PathValue("box"))
		if err != nil {
			return err
		}
		return reply(w, 200, map[string]uint32{"execution_limit": h.ExecutionLimit, "executions_remaining": h.GetExecutionsRemaining()})
	})
	route("GET "+box, control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		b, err := m.Get(r.Context(), t.Name, r.PathValue("box"))
		if err != nil {
			return err
		}
		return reply(w, 200, b)
	})
	route("DELETE "+box, control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		if err := m.Delete(r.Context(), t.Name, r.PathValue("box")); err != nil {
			return err
		}
		w.WriteHeader(202)
		return nil
	})
	route("POST "+box+"/renew", control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		var in struct {
			Expires int64 `json:"expires_at"`
			Version int64 `json:"version"`
		}
		if err := decode(w, r, &in); err != nil {
			return err
		}
		b, err := m.Renew(r.Context(), t.Name, r.PathValue("box"), in.Expires, in.Version)
		if err != nil {
			return err
		}
		return reply(w, 200, b)
	})
	route("DELETE /v1/workspaces/{name}", control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		tags := r.Header.Values("If-Match")
		if len(tags) == 0 {
			return reply(w, http.StatusPreconditionRequired, map[string]string{"error": "workspace_id_required"})
		}
		tag := tags[0]
		if len(tags) != 1 || !workspaceTag.MatchString(tag) {
			return ErrInvalid
		}
		return m.Release(r.Context(), t.Name, r.PathValue("name"), tag[1:len(tag)-1])
	})
	route("POST "+box+"/executions", control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		var in Command
		if err := decode(w, r, &in); err != nil {
			return err
		}
		x, err := m.Start(r.Context(), t.Name, r.PathValue("box"), r.Header.Get("Idempotency-Key"), in)
		if err != nil {
			return err
		}
		return reply(w, 202, x)
	})
	const run = box + "/executions/{run}"
	route("POST "+run+"/input", control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		var in wire.WriteInput
		if err := decode(w, r, &in); err != nil {
			return err
		}
		if in.Id != "" {
			return ErrInvalid
		}
		in.Id = r.PathValue("run")
		return m.Input(r.Context(), t.Name, r.PathValue("box"), &in)
	})
	for _, method := range []string{"GET", "DELETE"} {
		route(method+" "+run, control, func(w http.ResponseWriter, r *http.Request, t Tenant) error {
			x, err := m.Execution(r.Context(), t.Name, r.PathValue("box"), r.PathValue("run"), method == "DELETE")
			if err != nil {
				return err
			}
			return reply(w, 200, x)
		})
	}
	route("GET "+run+"/events", streams, m.events)
	for _, method := range []string{"GET", "PUT", "DELETE"} {
		route(method+" "+box+"/files", files, m.files)
	}
	route("GET "+box+"/entries", files, m.entries)
	route(box+"/ports/{port}", streams, m.port)
	route(box+"/ports/{port}/{path...}", streams, m.port)
	return mux
}

func listPage[T any](load func(context.Context, string, int, int) ([]T, error)) handler {
	return func(w http.ResponseWriter, r *http.Request, t Tenant) error {
		q := r.URL.Query()
		limit, offset := 50, 0
		if q.Has("limit") {
			limit, _ = strconv.Atoi(q.Get("limit"))
		}
		if q.Has("offset") {
			var err error
			offset, err = strconv.Atoi(q.Get("offset"))
			if err != nil {
				return ErrInvalid
			}
		}
		items, err := load(r.Context(), t.Name, limit, offset)
		if err != nil {
			return err
		}
		return reply(w, 200, items)
	}
}

type response struct {
	http.ResponseWriter
	code int
}

func (w *response) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err == nil {
		w.code = http.StatusSwitchingProtocols
	}
	return c, rw, err
}

func (w *response) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *response) WriteHeader(n int)           { w.code = n; w.ResponseWriter.WriteHeader(n) }
func (w *response) Write(b []byte) (int, error) {
	if w.code == 0 {
		w.WriteHeader(200)
	}
	return w.ResponseWriter.Write(b)
}

func (m *Manager) events(w http.ResponseWriter, r *http.Request, t Tenant) error {
	var after uint64
	if raw := r.Header.Get("Last-Event-ID"); raw != "" {
		var err error
		after, err = strconv.ParseUint(raw, 10, 64)
		if err != nil {
			return ErrInvalid
		}
	}
	rc := http.NewResponseController(w)
	limiter := rate.NewLimiter(4<<20, 256<<10)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("X-Accel-Buffering", "no")
	return m.follow(r.Context(), t.Name, r.PathValue("box"), r.PathValue("run"), after, func(e *wire.Event) error {
		switch e.Stream {
		case "stdout", "stderr", "result", "gap", "keepalive":
		default:
			return ErrUnavailable
		}
		if err := limiter.WaitN(r.Context(), len(e.Data)); err != nil {
			return err
		}
		_ = rc.SetWriteDeadline(time.Now().Add(15 * time.Second))
		defer rc.SetWriteDeadline(time.Time{})
		if e.Stream == "keepalive" {
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return err
			}
			return rc.Flush()
		}
		data, err := json.Marshal(e)
		if err != nil {
			return err
		}
		if _, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", e.Seq, e.Stream, data); err != nil {
			return err
		}
		return rc.Flush()
	})
}

func (m *Manager) entries(w http.ResponseWriter, r *http.Request, t Tenant) error {
	c, err := m.active(r.Context(), t.Name, r.PathValue("box"))
	if err != nil {
		return err
	}
	key := &wire.Key{Id: r.URL.Query().Get("path")}
	if key.Id == "" {
		key.Id = "."
	}
	out, err := c.List(r.Context(), key)
	if err != nil {
		return err
	}
	return reply(w, 200, out)
}

func (m *Manager) files(w http.ResponseWriter, r *http.Request, t Tenant) error {
	c, err := m.active(r.Context(), t.Name, r.PathValue("box"))
	if err != nil {
		return err
	}
	key := &wire.Key{Id: r.URL.Query().Get("path")}
	switch r.Method {
	case "DELETE":
		_, err = c.Remove(r.Context(), key)
		return err
	case "GET":
		src, err := c.Read(r.Context(), key)
		if err != nil {
			return err
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		started := false
		for {
			part, err := src.Recv()
			if err == io.EOF {
				if !started {
					w.WriteHeader(200)
				}
				return nil
			}
			if err != nil {
				if started {
					panic(http.ErrAbortHandler)
				}
				return err
			}
			if _, err = w.Write(part.Data); err != nil {
				return err
			}
			started = true
		}
	case "PUT":
		dst, err := c.Write(r.Context())
		if err != nil {
			return err
		}
		if err = dst.Send(&wire.Chunk{Path: key.Id}); err != nil {
			return err
		}
		body := http.MaxBytesReader(w, r.Body, 64<<20)
		buf := make([]byte, 64<<10)
		for {
			n, err := body.Read(buf)
			if n > 0 {
				if e := dst.Send(&wire.Chunk{Data: buf[:n]}); e != nil {
					_, err = dst.CloseAndRecv()
					return err
				}
			}
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
		}
		_, err = dst.CloseAndRecv()
		return err
	}
	return ErrInvalid
}

func reply(w http.ResponseWriter, code int, v any) error {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	return json.NewEncoder(w).Encode(v)
}
func decode(w http.ResponseWriter, r *http.Request, out any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return errors.Join(ErrInvalid, err)
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return errors.Join(ErrInvalid, err)
	}
	return nil
}
func httpError(err error) (int, string) {
	var large *http.MaxBytesError
	code := status.Code(err)
	switch {
	case errors.As(err, &large):
		return 413, "too_large"
	case errors.Is(err, ErrInvalid) || code == codes.InvalidArgument || code == codes.OutOfRange:
		return 400, "invalid_request"
	case errors.Is(err, ErrMissing) || code == codes.NotFound:
		return 404, "not_found"
	case errors.Is(err, ErrConflict) || code == codes.AlreadyExists || code == codes.FailedPrecondition:
		return 409, "conflict"
	case errors.Is(err, ErrWorkspaceChanged):
		return http.StatusPreconditionFailed, "workspace_changed"
	case errors.Is(err, ErrQuota) || code == codes.ResourceExhausted:
		return 429, "quota_exceeded"
	case errors.Is(err, ErrPending):
		return 409, "pending"
	default:
		return 503, "unavailable"
	}
}
