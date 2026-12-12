package kitebox

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/protobuf/proto"
)

func TestServiceReadinessAndMetrics(t *testing.T) {
	m := testManager(t)
	tenant := testTenant()
	p := tenant.Profiles["dev"]
	p.Services = []Service{{Name: "web", Port: 4500, Argv: []string{"web"}}, {Name: "cache", Port: 6379, Argv: []string{"cache"}}}
	tenant.Profiles["dev"] = p
	box, err := m.Create(t.Context(), tenant, "services", CreateRequest{Profile: "dev", TTL: 120})
	if err != nil {
		t.Fatal(err)
	}
	if len(box.Ports) != 0 {
		t.Fatal("probes granted external access")
	}
	sample := func(web, cache, want string) *Health {
		t.Helper()
		b, err := m.get(t.Context(), tenant.Name, box.ID)
		if err != nil {
			t.Fatal(err)
		}
		h := &Health{MemoryBytes: proto.Uint64(1234), CpuUsageUsec: proto.Uint64(250000),
			Services: []*wire.ServiceStatus{{Name: "web", State: web, Restarts: proto.Uint32(1), StartupMs: proto.Int64(600), RssBytes: proto.Uint64(900)}, {Name: "cache", State: cache}}}
		state, reason, delay := b.observe(h)
		if state != want {
			t.Fatalf("%s: %s, want %s", state, reason, want)
		}
		if err = m.finish(b, state, reason, delay); err != nil {
			t.Fatal(err)
		}
		return h
	}
	if sample("ready", "starting", Provisioning).StartupMs != nil {
		t.Fatal("early Ready")
	}
	first := sample("ready", "ready", Ready)
	sample("unhealthy", "ready", Unavailable)
	if got := sample("ready", "ready", Ready); first.StartupMs == nil || got.GetStartupMs() != first.GetStartupMs() {
		t.Fatal("lost first readiness")
	}

	handler := m.Handler(func(r *http.Request) (Tenant, bool) {
		return Tenant{Name: r.Header.Get("Tenant")}, r.Header.Get("Tenant") != ""
	})
	scrape := func(tenant string, want int) string {
		req := httptest.NewRequest("GET", "/metrics", nil)
		req.Header.Set("Tenant", tenant)
		out := httptest.NewRecorder()
		handler.ServeHTTP(out, req)
		if out.Code != want {
			t.Fatal(out.Code)
		}
		return out.Body.String()
	}
	scrape("", 401)
	if body := scrape("other", 200); strings.Contains(body, box.ID) || strings.Contains(body, "kitebox_service_") {
		t.Fatal("foreign metrics", body)
	}
	body := scrape(tenant.Name, 200)
	for _, metric := range []string{
		"kitebox_sandbox_memory_bytes{sandbox=%q} 1234", "kitebox_sandbox_cpu_seconds_total{sandbox=%q} 0.250000",
		"kitebox_service_startup_seconds{sandbox=%q,service=\"web\"} 0.600",
		"kitebox_service_restarts_total{sandbox=%q,service=\"web\"} 1",
		"kitebox_service_rss_bytes{sandbox=%q,service=\"web\"} 900",
	} {
		if !strings.Contains(body, fmt.Sprintf(metric, box.ID)) {
			t.Fatal(metric, body)
		}
	}
	sample("failed", "starting", Terminating)
}
