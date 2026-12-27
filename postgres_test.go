package kitebox

import (
	"errors"
	"os"
	"sync"
	"testing"

	_ "github.com/lib/pq"
	"github.com/zonemeen/kitebox/internal/wire"
)

// The fixture owns a fresh, private database. Use two independent connection
// pools so SQLite's single-writer behavior cannot mask a replica race.
func TestPostgres(t *testing.T) {
	dsn := os.Getenv("KB_DISPOSABLE_POSTGRES")
	if dsn == "" {
		t.Skip("run make test-postgres")
	}
	ctx := t.Context()
	var peers [2]*Manager
	for i := range peers {
		db, err := Open(dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		peers[i] = New(db, &deletion{})
	}
	testWorkspaceRetention(t, peers[0])
	tenant := testTenant()
	tenant.Name, tenant.Limit = "concurrent", 1
	create := func(i int) (Sandbox, error) {
		return peers[i%2].Create(ctx, tenant, "job", CreateRequest{Profile: "dev", TTL: 300})
	}
	var wg sync.WaitGroup
	boxes := make([]Sandbox, 16)
	for i := range boxes {
		wg.Go(func() {
			b, err := create(i)
			if err != nil {
				t.Error(err)
			}
			boxes[i] = b
		})
	}
	wg.Wait()
	b := boxes[0]
	for _, other := range boxes {
		if other.ID == "" || other.ID != b.ID {
			t.Fatal("duplicate sandbox after concurrent requests")
		}
	}
	if _, err := peers[0].db.Exec("UPDATE boxes SET state='Ready' WHERE id=$1", b.ID); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for i, m := range peers {
		wg.Go(func() {
			_, err := m.Renew(ctx, tenant.Name, b.ID, b.Expires+int64(1+i), b.Version)
			results <- err
		})
	}
	wg.Wait()
	close(results)
	ok := 0
	for err := range results {
		if err == nil {
			ok++
		} else if !errors.Is(err, ErrConflict) {
			t.Fatal(err)
		}
	}
	if ok != 1 {
		t.Fatal("concurrent renewals accepted", ok)
	}
	var id string
	for _, m := range peers {
		x, err := keyedExecution(m.db.QueryRow(m.runInsert(), newID(), b.ID, "task", "digest", b.Created, tenant.Name), "digest")
		if err != nil || x.State != "dispatching" || (id != "" && id != x.ID) {
			t.Fatal(x, err)
		}
		id = x.ID
	}
	if _, err := peers[1].saveResult(ctx, b.ID, &wire.Result{Id: id, State: "rejected", Reason: "execution_limit"}, id); err != nil {
		t.Fatal(err)
	}
	if x, err := peers[0].Execution(ctx, tenant.Name, b.ID, id, false); err != nil || x.Reason != "execution_limit" {
		t.Fatal(x, err)
	}
	if err := peers[0].Delete(ctx, tenant.Name, b.ID); err != nil {
		t.Fatal(err)
	}
	if err := peers[1].step(ctx, b.ID); err != nil {
		t.Fatal(err)
	}
}
