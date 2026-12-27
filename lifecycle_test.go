package kitebox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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
	original, err := m.Get(ctx, "alpha", id)
	if err != nil || original.WorkspaceID == "" {
		t.Fatal("missing workspace id", err)
	}
	if err := m.Release(ctx, "alpha", "cache", original.WorkspaceID); !errors.Is(err, ErrConflict) {
		t.Fatalf("released mounted volume: %v", err)
	}
	_, err = m.Create(ctx, tenant, "two", in)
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

func TestStaleClaim(t *testing.T) {
	m := testManager(t)
	ctx := t.Context()
	b, err := m.Create(ctx, testTenant(), "claim", CreateRequest{Profile: "dev", TTL: 60})
	if err != nil {
		t.Fatal(err)
	}
	stale, err := m.get(ctx, "alpha", b.ID)
	if err != nil {
		t.Fatal(err)
	}
	stale.claimToken = "previous"
	deadline := time.Now().Unix() + 20
	if _, err := m.db.Exec("UPDATE boxes SET claimed=$1,claim_token='current' WHERE id=$2", deadline, b.ID); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{Provisioning, Terminating} {
		if state == Terminating {
			if err := m.Delete(ctx, "alpha", b.ID); err != nil {
				t.Fatal(err)
			}
		}
		if err := m.finish(stale, Ready, "", 10); err != nil {
			t.Fatal(err)
		}
		var got, token string
		var claimed int64
		err := m.db.QueryRow("SELECT state,claimed,claim_token FROM boxes WHERE id=$1", b.ID).Scan(&got, &claimed, &token)
		if err != nil || got != state || token != "current" || claimed != deadline {
			t.Fatal("old result changed current claim", got, claimed, token, err)
		}
	}
}

type terminateOnConnect struct {
	Runtime
	peer *Manager
}

func (r *terminateOnConnect) Connect(ctx context.Context, i Instance) (*grpc.ClientConn, error) {
	if err := r.peer.Delete(ctx, "alpha", i.ID); err != nil {
		return nil, err
	}
	if err := r.peer.step(ctx, i.ID); err != nil {
		return nil, err
	}
	return grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func TestStartRacingTermination(t *testing.T) {
	m := testManager(t)
	ctx := t.Context()
	m.rt = &terminateOnConnect{peer: New(m.db, &deletion{})}
	b, err := m.Create(ctx, testTenant(), "race", CreateRequest{Profile: "dev", TTL: 60})
	if err != nil {
		t.Fatal(err)
	}
	defer m.disconnect(b.ID)
	if _, err := m.db.Exec("UPDATE boxes SET state='Ready' WHERE id=$1", b.ID); err != nil {
		t.Fatal(err)
	}
	_, err = m.Start(ctx, "alpha", b.ID, "cmd", Command{Argv: []string{"true"}, Timeout: 1})
	if !errors.Is(err, ErrConflict) {
		t.Fatal("accepted after termination", err)
	}
	var n int
	if err := m.db.QueryRow("SELECT count(*) FROM runs WHERE box=$1", b.ID).Scan(&n); err != nil || n != 0 {
		t.Fatal("orphan execution", n, err)
	}
}

func TestProbeConfirmsTransientTimeout(t *testing.T) {
	m := testManager(t)
	ctx := t.Context()
	b, err := m.Create(ctx, testTenant(), "probe", CreateRequest{Profile: "dev", TTL: 60})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.db.Exec("UPDATE boxes SET state='Ready' WHERE id=$1", b.ID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(_ context.Context, method string, _, out any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption) error {
			calls++
			if calls == 1 {
				return status.Error(codes.DeadlineExceeded, "delayed check")
			}
			if method != wire.Runner_Check_FullMethodName {
				t.Fatalf("unexpected RPC %s", method)
			}
			result := out.(*wire.CheckResult)
			result.Id, result.ExpiresAt = b.ID, b.Expires
			return nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	m.conns[b.ID] = conn
	if err := m.step(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := m.Get(ctx, "alpha", b.ID); err != nil || got.State != Ready || m.conns[b.ID] != conn || calls != 2 {
		t.Fatalf("single timeout interrupted live channel: %v, %v, %d checks", got, err, calls)
	}
}

func TestUpgradeExistingState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(schema + `
	DROP INDEX boxes_active_tenant;
	INSERT INTO workspaces VALUES('alpha','cache','vol','');
	INSERT INTO boxes(id,tenant,idem,digest,profile,spec,workspace,volume,state,created,expires)
	VALUES('box','alpha','a','','dev','{}','cache','vol','Terminated',1,2);
	INSERT INTO runs(id,box,idem,digest,state,created) VALUES('run','box','b','','dispatching',1);`)
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	db, err = Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var active int
	if err := db.QueryRow("SELECT COUNT(*) FROM boxes INDEXED BY boxes_active_tenant WHERE tenant='alpha' AND state<>'Terminated'").Scan(&active); err != nil || active != 0 {
		t.Fatal("active quota index", active, err)
	}
	var initialized bool
	if err := db.QueryRow("SELECT initialized FROM workspaces WHERE volume='vol'").Scan(&initialized); err != nil || !initialized {
		t.Fatal("legacy workspace treated as new", err)
	}
	// A later release left initialized false when a service failed before Ready.
	if _, err := db.Exec(`UPDATE boxes SET uid='previous',reason='service_failed';
	UPDATE workspaces SET initialized=FALSE;
	INSERT INTO workspaces(tenant,name,volume,owner,initialized) VALUES('alpha','unused','new','',FALSE)`); err != nil {
		t.Fatal(err)
	}
	if err := initSchema(db, false); err != nil {
		t.Fatal(err)
	}
	for volume, want := range map[string]bool{"vol": true, "new": false} {
		if err := db.QueryRow("SELECT initialized FROM workspaces WHERE volume=$1", volume).Scan(&initialized); err != nil || initialized != want {
			t.Fatal("incorrect attachment after upgrade", volume, initialized, err)
		}
	}
	run, err := New(db, nil).Execution(t.Context(), "alpha", "box", "run", false)
	if err != nil || run.State != "unknown" {
		t.Fatal("unresolved execution", run, err)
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
	if _, err = m.Renew(ctx, "alpha", b.ID, b.Expires, 0); !errors.Is(err, ErrInvalid) {
		t.Fatal("missing version accepted", err)
	}
	if same, err := m.Renew(ctx, "alpha", b.ID, b.Expires, row.Version); err != nil || !reflect.DeepEqual(same, row.Sandbox) {
		t.Fatal("unchanged expiry", same, err)
	}
	renewed, err := m.Renew(ctx, "alpha", b.ID, b.Expires+10, row.Version)
	if err != nil {
		t.Fatal(err)
	}
	for _, expires := range []int64{renewed.Expires, renewed.Expires + 10} {
		if _, err = m.Renew(ctx, "alpha", b.ID, expires, row.Version); !errors.Is(err, ErrConflict) {
			t.Fatal("stale version", err)
		}
	}
	if err = m.finish(row, Unavailable, "", 1); err != nil {
		t.Fatal(err)
	}
	now, err := m.Get(ctx, "alpha", b.ID)
	if err != nil || !reflect.DeepEqual(now, renewed) {
		t.Fatal("stale probe replaced lease", err)
	}
	if _, err = m.db.Exec("UPDATE boxes SET expires=$1 WHERE id=$2", time.Now().Unix()-1, b.ID); err != nil {
		t.Fatal(err)
	}
	if err = m.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	m.workers.Wait()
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
	restarted.workers.Wait()
	now, err = restarted.Get(ctx, "alpha", b.ID)
	if err != nil || now.State != Terminated {
		t.Fatal("recovery", err, now)
	}
}

type slowStarts struct {
	Runtime
	destroyed chan string
}

func (*slowStarts) Ensure(ctx context.Context, _ Instance) (string, error) {
	<-ctx.Done()
	return "", ErrPending
}

func (r *slowStarts) Destroy(_ context.Context, i Instance) error {
	r.destroyed <- i.ID
	return nil
}

func TestExpiryDuringSlowStarts(t *testing.T) {
	m := testManager(t)
	rt := &slowStarts{destroyed: make(chan string, 1)}
	m.rt = rt
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer func() { cancel(); m.workers.Wait() }()
	tenant := testTenant()
	tenant.Limit = 40
	in := CreateRequest{Profile: "dev", TTL: 60}
	for range tenant.Limit - 1 {
		if _, err := m.Create(ctx, tenant, newID(), in); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	// Expire an unrelated sandbox while all startup slots remain occupied.
	b, err := m.Create(ctx, tenant, "expires", in)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.db.ExecContext(ctx, "UPDATE boxes SET expires=0 WHERE id=$1", b.ID); err != nil {
		t.Fatal(err)
	}
	if err := m.reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-rt.destroyed:
		if got != b.ID {
			t.Fatal("wrong sandbox", got)
		}
	case <-ctx.Done():
		t.Fatal("slow starts blocked cleanup")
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

func TestResourceQuota(t *testing.T) {
	for _, test := range []struct {
		name  string
		quota Quota
	}{
		{"cpu", Quota{750, 1024, 1024}},
		{"memory", Quota{2000, 192, 1024}},
		{"storage", Quota{2000, 1024, 304}},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := testManager(t)
			m.rt = &deletion{}
			ctx := t.Context()
			tenant := testTenant()
			tenant.Limit = 5
			tenant.Quota = &test.quota
			p := tenant.Profiles["dev"]
			p.Mounts = []Mount{{Path: "/scratch", SizeMiB: 16}}
			tenant.Profiles["dev"] = p
			if err := tenant.Validate(); err != nil {
				t.Fatal(err)
			}
			in := CreateRequest{Profile: "dev", TTL: 60}
			first, err := m.Create(ctx, tenant, "one", in)
			if err != nil {
				t.Fatal(err)
			}
			replay, err := m.Create(ctx, tenant, "one", in)
			if err != nil || replay.ID != first.ID {
				t.Fatal("replay was charged twice", err)
			}
			// The new profile fits twice, but not alongside the original reservation.
			p.CPUMillis, p.MemoryMiB, p.DiskMiB = 300, 96, 96
			tenant.Profiles["dev"] = p
			full := func() {
				t.Helper()
				if _, err := m.Create(ctx, tenant, "two", in); !errors.Is(err, ErrQuota) {
					t.Fatal("accepted excess reservation", err)
				}
			}
			full()
			other := tenant
			other.Name = "other"
			if _, err = m.Create(ctx, other, "two", in); err != nil {
				t.Fatal("charged another tenant", err)
			}
			if err = m.Delete(ctx, tenant.Name, first.ID); err != nil {
				t.Fatal(err)
			}
			full()
			if err = m.step(ctx, first.ID); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"two", "three"} {
				if _, err = m.Create(ctx, tenant, key, in); err != nil {
					t.Fatal("quota not released", err)
				}
			}
		})
	}
}

func TestConcurrentResourceQuota(t *testing.T) {
	m := testManager(t)
	tenant := testTenant()
	tenant.Limit = 20
	tenant.Quota = &Quota{1000, 256, 320}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, err := m.Create(t.Context(), tenant, newID(), CreateRequest{Profile: "dev", TTL: 60})
			if err != nil && !errors.Is(err, ErrQuota) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	boxes, err := m.List(t.Context(), tenant.Name, 20, 0)
	if err != nil || len(boxes) != 2 {
		t.Fatalf("expected two reservations, got %d: %v", len(boxes), err)
	}
}
