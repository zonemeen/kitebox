package kitebox

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func testTenant() Tenant {
	return Tenant{Name: "alpha", Limit: 2, WorkspaceLimit: 1, Profiles: map[string]Profile{"dev": {
		Image: "sample@sha256:" + strings.Repeat("a", 64), CPUMillis: 500, MemoryMiB: 128, DiskMiB: 128,
	}}}
}

func testManager(t *testing.T) *Manager {
	t.Helper()
	db, err := Open(filepath.Join(t.TempDir(), "state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	var journal string
	if err := db.QueryRow("PRAGMA journal_mode").Scan(&journal); err != nil || journal != "wal" {
		t.Fatal("expected WAL", err)
	}
	return New(db, nil)
}

func TestAdmission(t *testing.T) {
	m := testManager(t)
	ctx := t.Context()
	tenant := testTenant()
	if err := tenant.Validate(); err != nil {
		t.Fatal(err)
	}
	in := CreateRequest{Profile: "dev", TTL: 60, Workspace: "cache"}
	var wg sync.WaitGroup
	out := make(chan string, 12)
	for range cap(out) {
		wg.Go(func() {
			box, err := m.Create(ctx, tenant, "one", in)
			if err != nil {
				t.Error(err)
			}
			out <- box.ID
		})
	}
	wg.Wait()
	close(out)
	id := <-out
	for other := range out {
		if other != id {
			t.Fatal("duplicate environment")
		}
	}
	if err := m.Release(ctx, "alpha", "cache"); !errors.Is(err, ErrConflict) {
		t.Fatalf("released mounted volume: %v", err)
	}
	_, err := m.Create(ctx, tenant, "two", in)
	if !errors.Is(err, ErrConflict) {
		t.Fatal("workspace is not exclusive", err)
	}
	in.Workspace = "other"
	if _, err = m.Create(ctx, tenant, "two", in); !errors.Is(err, ErrQuota) {
		t.Fatal("workspace quota", err)
	}
	in.Workspace = ""
	if _, err = m.Create(ctx, tenant, "one", in); !errors.Is(err, ErrConflict) {
		t.Fatal("request conflict", err)
	}
	second, err := m.Create(ctx, tenant, "two", in)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.Delete(ctx, "alpha", id); err != nil {
		t.Fatal(err)
	}
	if _, err = m.Create(ctx, tenant, "three", in); !errors.Is(err, ErrQuota) {
		t.Fatal("returned quota before deletion", err)
	}
	items, err := m.List(ctx, "alpha", 1, 1)
	if err != nil || len(items) != 1 {
		t.Fatal("pagination", err)
	}
	if _, err = m.Get(ctx, "beta", id); !errors.Is(err, ErrMissing) {
		t.Fatal("foreign read", err)
	}
	if err = m.Delete(ctx, "beta", second.ID); !errors.Is(err, ErrMissing) {
		t.Fatal("foreign delete", err)
	}
	var count int
	if err = m.db.QueryRow("SELECT count(*) FROM audit WHERE action='create'").Scan(&count); err != nil || count != 2 {
		t.Fatal("create audit", err, count)
	}
}

type deletion struct {
	Runtime
	pending bool
}

func (d *deletion) Destroy(context.Context, Instance) error {
	if d.pending {
		return ErrPending
	}
	return nil
}

func TestRenewAndExpiry(t *testing.T) {
	m := testManager(t)
	ctx := t.Context()
	d := &deletion{pending: true}
	m.rt = d
	b, err := m.Create(ctx, testTenant(), "test", CreateRequest{Profile: "dev", TTL: 60})
	if err != nil {
		t.Fatal(err)
	}
	start, err := m.get(ctx, "alpha", b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err = m.finish(start, Ready, "", 100); err != nil {
		t.Fatal(err)
	}
	row, err := m.get(ctx, "alpha", b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Renew(ctx, "alpha", b.ID, b.Expires+100000, row.Version); !errors.Is(err, ErrInvalid) {
		t.Fatal("max lease not enforced", err)
	}
	renewed, err := m.Renew(ctx, "alpha", b.ID, b.Expires+10, row.Version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = m.Renew(ctx, "alpha", b.ID, b.Expires+20, row.Version); !errors.Is(err, ErrConflict) {
		t.Fatal("stale version", err)
	}
	if err = m.finish(row, Unavailable, "", 1); err != nil {
		t.Fatal(err)
	}
	now, err := m.Get(ctx, "alpha", b.ID)
	if err != nil || now != renewed {
		t.Fatal("stale probe replaced lease", err)
	}
	if _, err = m.db.Exec("UPDATE boxes SET expires=$1 WHERE id=$2", time.Now().Unix()-1, b.ID); err != nil {
		t.Fatal(err)
	}
	if err = m.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	now, err = m.Get(ctx, "alpha", b.ID)
	if err != nil || now.State != Terminating || now.Reason != "expired" {
		t.Fatal("expiry", err, now)
	}
	if _, err = m.Renew(ctx, "alpha", b.ID, renewed.Expires+1, now.Version); !errors.Is(err, ErrConflict) {
		t.Fatal("expired lease renewed")
	}
	d.pending = false
	if _, err = m.db.Exec("UPDATE boxes SET due=0"); err != nil {
		t.Fatal(err)
	}
	restarted := New(m.db, d)
	if err = restarted.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	now, err = restarted.Get(ctx, "alpha", b.ID)
	if err != nil || now.State != Terminated {
		t.Fatal("recovery", err, now)
	}
}

func TestHTTPAdmission(t *testing.T) {
	m := testManager(t)
	h := m.Handler(func(r *http.Request) (Tenant, bool) {
		return testTenant(), r.Header.Get("Authorization") == "Bearer local"
	})
	for _, test := range []struct {
		body, key string
		want      int
	}{
		{`{}`, "noauth", 401},
		{`{"profile":"dev","ttl_seconds":10}`, "", 400},
		{`{"profile":"dev","ttl_seconds":10,"tenant":"other"}`, "a", 400},
		{`{"profile":"other","ttl_seconds":10}`, "a", 400},
		{`{"profile":"dev","ttl_seconds":86401}`, "a", 400},
		{`{"profile":"dev","ttl_seconds":10} {}`, "a", 400},
		{`{"profile":"dev","ttl_seconds":10}`, "a", 202},
		{`{"profile":"dev","ttl_seconds":11}`, "a", 409},
	} {
		r := httptest.NewRequest("POST", "/v1/sandboxes", strings.NewReader(test.body))
		if test.key != "noauth" {
			r.Header.Set("Authorization", "Bearer local")
		}
		r.Header.Set("Idempotency-Key", test.key)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != test.want || !json.Valid(w.Body.Bytes()) {
			t.Fatalf("%s got %d %s", test.body, w.Code, w.Body)
		}
	}
}
