package kitebox

import (
	"context"
	"net"
	"net/http"
	"net/http/httputil"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
)

// An authenticated request uses the sandbox's existing private Runner channel.
// No host port, Pod service or per-sandbox listener is required.
func (m *Manager) port(w http.ResponseWriter, r *http.Request, t Tenant) error {
	upgrade := r.Header.Get("Upgrade")
	if r.Method == http.MethodConnect || (upgrade != "" && !strings.EqualFold(upgrade, "websocket")) {
		return ErrInvalid
	}
	number := r.PathValue("port")
	port, err := strconv.Atoi(number)
	if err != nil || strconv.Itoa(port) != number {
		return ErrInvalid
	}
	b, err := m.get(r.Context(), t.Name, r.PathValue("box"))
	if err != nil {
		return err
	}
	if !slices.Contains(b.Ports, port) {
		return ErrMissing
	}
	c, err := m.readyClient(r.Context(), b)
	if err != nil {
		return err
	}
	// A new connection after renewal receives the updated deadline.
	ctx, cancel := context.WithDeadline(r.Context(), time.Unix(b.Expires, 0))
	defer cancel()
	transport := &http.Transport{
		DisableKeepAlives:     true,
		ResponseHeaderTimeout: 30 * time.Second,
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			stream, err := c.Port(ctx)
			if err != nil {
				return nil, err
			}
			if err := stream.Send(&wire.Chunk{Port: uint32(port)}); err != nil {
				return nil, err
			}
			client, tunnel := net.Pipe()
			go wire.Relay(tunnel, stream)
			return client, nil
		},
	}
	proxy := httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(p *httputil.ProxyRequest) {
			u := p.Out.URL
			u.Scheme, u.Host = "http", "127.0.0.1:"+number
			p.Out.Host = u.Host
			u.Path = "/" + p.In.PathValue("path")
			u.RawPath = strings.TrimPrefix(u.RawPath, "/v1/sandboxes/"+b.ID+"/ports/"+number)
			h := p.Out.Header
			h.Del("Cookie")
			h.Del("Authorization")
			if v := h.Get("X-KiteBox-Service-Authorization"); v != "" {
				h.Set("Authorization", v)
			}
			h.Del("X-KiteBox-Service-Authorization")
		},
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Del("Set-Cookie")
			resp.Header.Del("Cache-Control")
			resp.Header.Set("Content-Security-Policy", "sandbox; default-src 'none'")
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			reply(w, http.StatusBadGateway, map[string]string{"error": "service_unavailable"})
		},
	}
	// A streaming service may reply before the upload finishes. Prevent the
	// HTTP/1 server from draining the request body out from under the proxy.
	_ = http.NewResponseController(w).EnableFullDuplex()
	proxy.ServeHTTP(w, r.WithContext(ctx))
	return nil
}
