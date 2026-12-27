package kitebox

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"time"
)

const serviceUnhealthy = "service_unhealthy"

// A failed application probe does not stop the Runner managing existing jobs.
func canManageRuns(state, reason string) bool {
	return state == Ready || state == Paused || state == Unavailable && reason == serviceUnhealthy
}

// observe records the last complete sample in the existing, version-fenced
// reconciliation update. Reading a sandbox or scraping metrics never dials it.
func (b *record) observe(h *Health) (state, reason string, delay int64) {
	specs := b.instance.Profile.Services
	if len(h.GetServices()) != len(specs) {
		return Terminating, "service_mismatch", 0
	}
	if h == nil { // Older Runner without managed services.
		return Ready, "", 10
	}
	h.CheckedAt = time.Now().Unix()
	h.StartupMs = nil
	if b.Health != nil {
		h.StartupMs = b.Health.StartupMs
	}
	b.Health = h
	if b.State == Paused {
		return Paused, "", 10
	}
	state, delay = Ready, 10
	for i, svc := range h.Services {
		if svc.Name != specs[i].Name {
			return Terminating, "service_mismatch", 0
		}
		delay = 1
		switch svc.State {
		case "ready":
		case "failed":
			return Terminating, "service_failed", 0
		default:
			if b.State == Provisioning {
				state, reason = Provisioning, "service_starting"
			} else {
				state, reason = Unavailable, serviceUnhealthy
			}
		}
	}
	if state == Ready && h.StartupMs == nil {
		elapsed := max(int64(0), time.Now().UnixMilli()-b.Created*1000)
		h.StartupMs = &elapsed
	}
	return state, reason, delay
}

func (m *Manager) metrics(ctx context.Context, tenant string, w io.Writer) error {
	rows, err := m.db.QueryContext(ctx, "SELECT id,state,health FROM boxes WHERE tenant=$1 AND state<>'Terminated'", tenant)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id, state, raw string
		if err := rows.Scan(&id, &state, &raw); err != nil {
			return err
		}
		var h *Health
		if err := json.Unmarshal([]byte(raw), &h); err != nil {
			return err
		}
		fmt.Fprintf(w, "kitebox_sandbox_info{sandbox=%q,state=%q} 1\n", id, state)
		if h == nil {
			continue
		}
		fmt.Fprintf(w, "kitebox_sandbox_checked_timestamp_seconds{sandbox=%q} %d\n", id, h.CheckedAt)
		if h.StartupMs != nil {
			fmt.Fprintf(w, "kitebox_sandbox_startup_seconds{sandbox=%q} %.3f\n", id, float64(*h.StartupMs)/1000)
		}
		if h.CpuUsageUsec != nil {
			fmt.Fprintf(w, "kitebox_sandbox_cpu_seconds_total{sandbox=%q} %.6f\n", id, float64(*h.CpuUsageUsec)/1e6)
		}
		if h.MemoryBytes != nil {
			fmt.Fprintf(w, "kitebox_sandbox_memory_bytes{sandbox=%q} %d\n", id, *h.MemoryBytes)
		}
		for _, svc := range h.Services {
			labels := fmt.Sprintf("sandbox=%q,service=%q", id, svc.Name)
			fmt.Fprintf(w, "kitebox_service_info{%s,state=%q} 1\n", labels, svc.State)
			fmt.Fprintf(w, "kitebox_service_restarts_total{%s} %d\n", labels, svc.GetRestarts())
			if svc.StartupMs != nil {
				fmt.Fprintf(w, "kitebox_service_startup_seconds{%s} %.3f\n", labels, float64(*svc.StartupMs)/1000)
			}
			if svc.CpuUsageUsec != nil {
				fmt.Fprintf(w, "kitebox_service_cpu_seconds_total{%s} %.6f\n", labels, float64(*svc.CpuUsageUsec)/1e6)
			}
			if svc.RssBytes != nil {
				fmt.Fprintf(w, "kitebox_service_rss_bytes{%s} %d\n", labels, *svc.RssBytes)
			}
		}
	}
	return rows.Err()
}
