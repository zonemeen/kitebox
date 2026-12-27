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
