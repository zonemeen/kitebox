package kitebox

import (
	"context"
	"errors"
	"testing"
	"time"
)

type pendingRelease struct {
	deletion
	calls int
}

func (p *pendingRelease) Release(_ context.Context, _ string) error {
	p.calls++
	if p.calls == 1 {
		return ErrPending
	}
	return nil
}

func TestRecoverDeletionAndHistory(t *testing.T) {
	m := testManager(t)
	rt := &pendingRelease{}
	m.rt = rt
	ctx := t.Context()
	tenant := testTenant()
	makeBox := func(key, workspace string) Sandbox {
		b, err := m.Create(ctx, tenant, key, CreateRequest{Profile: "dev", TTL: 300, Workspace: workspace})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	dead := makeBox("old", "saved")
	live := makeBox("active", "")
	if _, err := m.db.Exec(`INSERT INTO runs(id,box,idem,digest,state,created) VALUES('run',$1,'key','hash','exited',0)`, dead.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.db.Exec("INSERT INTO audit VALUES ('alpha','run','start',0)"); err != nil {
		t.Fatal(err)
	}
	if err := m.Delete(ctx, "alpha", dead.ID); err != nil {
		t.Fatal(err)
	}
	if err := m.step(ctx, dead.ID); err != nil {
		t.Fatal(err)
	}
	if err := m.Release(ctx, "alpha", "saved", dead.WorkspaceID); !errors.Is(err, ErrPending) {
		t.Fatal(err)
	}
	if _, err := m.db.Exec("UPDATE workspaces SET retry_at=0"); err != nil {
		t.Fatal(err)
	}
	restarted := New(m.db, rt)
	if err := restarted.maintain(ctx); err != nil || rt.calls != 2 {
		t.Fatal(err, rt.calls)
	}
	if replay := makeBox("old", "saved"); replay.ID != dead.ID {
		t.Fatal("default purge")
	}
	if err := m.purge(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Get(ctx, "alpha", dead.ID); err != nil {
		t.Fatal("early purge", err)
	}
	if _, err := m.db.Exec("UPDATE boxes SET terminated_at=1 WHERE id=$1", dead.ID); err != nil {
		t.Fatal(err)
	}
	restarted.HistoryRetention = time.Hour
	if err := restarted.maintain(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Get(ctx, "alpha", dead.ID); !errors.Is(err, ErrMissing) {
		t.Fatal("stale sandbox", err)
	}
	if _, err := m.Get(ctx, "alpha", live.ID); err != nil {
		t.Fatal("deleted live box", err)
	}
	if _, err := m.Execution(ctx, "alpha", dead.ID, "run", false); !errors.Is(err, ErrMissing) {
		t.Fatal("stale execution", err)
	}
	var n int
	if err := m.db.QueryRow("SELECT count(*) FROM audit").Scan(&n); err != nil || n != 1 {
		t.Fatal("audit", n, err)
	}
	if replacement := makeBox("old", "saved"); replacement.WorkspaceID == dead.WorkspaceID {
		t.Fatal("stale workspace")
	}
}

func BenchmarkCreateReplay(b *testing.B) {
	db, err := Open(b.TempDir() + "/state.db")
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	m := New(db, nil)
	t := testTenant()
	b.ReportAllocs()
	for b.Loop() {
		if _, err := m.Create(b.Context(), t, "same", CreateRequest{Profile: "dev", TTL: 60}); err != nil {
			b.Fatal(err)
		}
	}
}

func TestWorkspaceRetention(t *testing.T) {
	testWorkspaceRetention(t, testManager(t))
}

func TestWorkspaceRetrySurvivesPurgeFailure(t *testing.T) {
	m := testManager(t)
	rt := &pendingRelease{}
	m.rt = rt
	m.HistoryRetention = time.Hour
	if _, err := m.db.Exec(`INSERT INTO workspaces(tenant,name,volume,owner)
		VALUES('alpha','docs','old','deleting'); DROP TABLE boxes`); err != nil {
		t.Fatal(err)
	}
	if err := m.maintain(t.Context()); err == nil || rt.calls != 1 {
		t.Fatalf("purge error %v, release calls %d", err, rt.calls)
	}
}

func testWorkspaceRetention(t *testing.T, m *Manager) {
	rt := &pendingRelease{}
	m.rt = rt
	ctx, tenant := t.Context(), testTenant()
	list := func(state string) Workspace {
		t.Helper()
		ws, err := m.ListWorkspaces(ctx, tenant.Name, 100, 0)
		if err != nil || len(ws) != 1 || ws[0].State != state || ws[0].Name != "docs" {
			t.Fatalf("want %s, got %+v %v", state, ws, err)
		}
		return ws[0]
	}
	attach := func(key string) Sandbox {
		t.Helper()
		box, err := m.Create(ctx, tenant, key, CreateRequest{Profile: "dev", TTL: 300, Workspace: "docs"})
		if err != nil {
			t.Fatal(err)
		}
		if ws := list("attached"); ws.ID != box.WorkspaceID || ws.IdleSince != 0 || ws.Expires != 0 {
			t.Fatal("unexpected workspace on attach", ws)
		}
		return box
	}
	detach := func(box Sandbox) {
		t.Helper()
		if err := m.Delete(ctx, tenant.Name, box.ID); err != nil {
			t.Fatal(err)
		}
		if err := m.step(ctx, box.ID); err != nil {
			t.Fatal(err)
		}
	}
	tick := func(calls int) {
		t.Helper()
		if err := m.maintain(ctx); err != nil || rt.calls != calls {
			t.Fatal("unexpected deletion count", rt.calls, err)
		}
	}
	age := func() {
		t.Helper()
		if _, err := m.db.Exec("UPDATE workspaces SET idle_since=1 WHERE name='docs'"); err != nil {
			t.Fatal(err)
		}
	}
	box := attach("first")
	if ws, err := m.ListWorkspaces(ctx, "beta", 100, 0); err != nil || len(ws) != 0 {
		t.Fatal("workspace visible across tenants", ws, err)
	}
	detach(box)
	age()
	tick(0) // A detached volume is retained indefinitely by default.
	if ws := list("idle"); ws.Expires != 0 {
		t.Fatal(ws)
	}
	if err := m.purge(ctx, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	m.WorkspaceRetention = 24 * time.Hour
	if ws := list("idle"); ws.ID != box.WorkspaceID || ws.Expires != 86401 {
		t.Fatal("history purge changed the volume", ws)
	}
	box = attach("second")
	tick(0)
	detach(box)
	tick(0) // A new detachment receives its own retention period.
	age()
	tick(1)
	list("deleting")
	if _, err := m.Create(ctx, tenant, "retry", CreateRequest{Profile: "dev", TTL: 60, Workspace: "docs"}); !errors.Is(err, ErrConflict) {
		t.Fatal("mounted volume pending deletion", err)
	}
	if _, err := m.db.Exec("UPDATE workspaces SET retry_at=0 WHERE name='docs'"); err != nil {
		t.Fatal(err)
	}
	m = New(m.db, rt)
	tick(2) // A controller restart must complete an already claimed deletion.
	fresh := attach("new")
	detach(fresh)
	if err := m.Release(ctx, tenant.Name, "docs", box.WorkspaceID); !errors.Is(err, ErrWorkspaceChanged) {
		t.Fatal("stale delete", err)
	}
	if ws := list("idle"); ws.ID != fresh.WorkspaceID || rt.calls != 2 {
		t.Fatal("replacement lost", ws)
	}
}
