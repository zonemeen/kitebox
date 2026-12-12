package kitebox

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Command struct {
	Argv    []string `json:"argv"`
	Timeout int32    `json:"timeout_seconds"`
}

type Execution struct {
	ID       string `json:"id"`
	State    string `json:"state"`
	ExitCode *int32 `json:"exit_code,omitempty"`
}

func (m *Manager) active(ctx context.Context, tenant, id string) (wire.RunnerClient, error) {
	b, err := m.get(ctx, tenant, id)
	if err != nil {
		return nil, err
	}
	return m.readyClient(ctx, b)
}

func (m *Manager) readyClient(ctx context.Context, b record) (wire.RunnerClient, error) {
	if b.State != Ready || time.Now().Unix() >= b.Expires {
		return nil, ErrConflict
	}
	return m.client(ctx, b.instance)
}

func keyedExecution(r row, want string) (Execution, error) {
	var x Execution
	var digest string
	if err := r.Scan(&x.ID, &digest, &x.State, &x.ExitCode); err != nil {
		return Execution{}, err
	}
	if digest != want {
		return Execution{}, ErrConflict
	}
	return x, nil
}

func (m *Manager) Start(ctx context.Context, tenant, id, key string, in Command) (Execution, error) {
	if key == "" || len(key) > 128 || len(in.Argv) == 0 || in.Argv[0] == "" || in.Timeout < 1 || in.Timeout > 86400 {
		return Execution{}, ErrInvalid
	}
	// Replays need only the durable record, even after the Runner is gone.
	digest := hash(in)
	existing := m.db.QueryRowContext(ctx, `SELECT r.id,r.digest,r.state,r.code FROM runs r JOIN boxes b ON b.id=r.box
	WHERE b.tenant=$1 AND b.id=$2 AND r.idem=$3`, tenant, id, key)
	x, err := keyedExecution(existing, digest)
	if !errors.Is(err, sql.ErrNoRows) {
		return x, err
	}
	c, err := m.active(ctx, tenant, id)
	if err != nil {
		return x, err
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return x, err
	}
	defer tx.Rollback()
	// A concurrent first request may have claimed this key while we connected.
	runID := newID()
	inserted := tx.QueryRowContext(ctx, m.runInsert(), runID, id, key, digest, time.Now().Unix(), tenant)
	x, err = keyedExecution(inserted, digest)
	if errors.Is(err, sql.ErrNoRows) {
		return Execution{}, ErrConflict
	}
	if err != nil || x.ID != runID {
		return x, err
	}
	if err = audit(tx, tenant, x.ID, "start"); err != nil {
		return x, err
	}
	if err = tx.Commit(); err != nil {
		return x, err
	}
	// Once dispatched, a broken connection never triggers another Start.
	send, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer stop()
	res, err := c.Start(send, &wire.Command{Id: x.ID, Argv: in.Argv, Timeout: in.Timeout})
	if err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			return m.saveResult(send, id, &wire.Result{Id: x.ID, State: "rejected"}, x.ID)
		}
		return x, nil
	}
	return m.saveResult(send, id, res, x.ID)
}

func (m *Manager) saveResult(ctx context.Context, box string, res *wire.Result, want string) (Execution, error) {
	if res == nil || res.Id != want {
		return Execution{}, ErrUnavailable
	}
	x := Execution{res.Id, res.State, res.ExitCode}
	switch x.State {
	case "running", "exited", "canceled", "timed_out", "failed", "rejected", "unknown":
	default:
		return Execution{}, ErrUnavailable
	}
	result, err := m.db.ExecContext(ctx, `UPDATE runs SET state=$1,code=$2 WHERE box=$3 AND id=$4 AND state IN ('dispatching','running')`, x.State, x.ExitCode, box, want)
	if err != nil {
		return x, err
	}
	if n, _ := result.RowsAffected(); n == 0 {
		// A cancellation or termination may already have committed a final result.
		err = m.db.QueryRowContext(ctx, "SELECT state,code FROM runs WHERE box=$1 AND id=$2", box, want).Scan(&x.State, &x.ExitCode)
	}
	return x, err
}

func (m *Manager) execution(ctx context.Context, tenant, box, id string) (Execution, error) {
	var x Execution
	err := m.db.QueryRowContext(ctx, `SELECT r.id,r.state,r.code FROM runs r JOIN boxes b ON b.id=r.box WHERE b.tenant=$1 AND b.id=$2 AND r.id=$3`, tenant, box, id).Scan(&x.ID, &x.State, &x.ExitCode)
	if errors.Is(err, sql.ErrNoRows) {
		return x, ErrMissing
	}
	return x, err
}

func (m *Manager) executionClient(ctx context.Context, tenant, box string) (wire.RunnerClient, error) {
	b, err := m.get(ctx, tenant, box)
	if err != nil {
		return nil, err
	}
	if !canManageRuns(b.State, b.Reason) || time.Now().Unix() >= b.Expires {
		return nil, ErrConflict
	}
	return m.client(ctx, b.instance)
}

func (m *Manager) Execution(ctx context.Context, tenant, box, id string, cancel bool) (Execution, error) {
	x, err := m.execution(ctx, tenant, box, id)
	if err != nil || (x.State != "running" && x.State != "dispatching") {
		return x, err
	}
	c, err := m.executionClient(ctx, tenant, box)
	if err != nil {
		return x, err
	}
	var res *wire.Result
	if cancel {
		res, err = c.Cancel(ctx, &wire.Key{Id: id})
	} else {
		res, err = c.Status(ctx, &wire.Key{Id: id})
	}
	if status.Code(err) == codes.NotFound && x.State == "dispatching" {
		if cancel {
			return x, ErrPending
		}
		return x, nil
	}
	if err != nil {
		return x, err
	}
	return m.saveResult(ctx, box, res, id)
}

// Capture terminal results for disconnected callers, without storing output.
func (m *Manager) collect(ctx context.Context, i Instance) {
	rows, err := m.db.QueryContext(ctx, "SELECT id,created FROM runs WHERE box=$1 AND state IN ('dispatching','running')", i.ID)
	if err != nil {
		return
	}
	pending := map[string]int64{}
	for rows.Next() {
		var id string
		var created int64
		if rows.Scan(&id, &created) == nil {
			pending[id] = created
		}
	}
	rows.Close()
	if len(pending) == 0 {
		return
	}
	c, err := m.client(ctx, i)
	if err != nil {
		return
	}
	for id, created := range pending {
		res, err := c.Status(ctx, &wire.Key{Id: id})
		if status.Code(err) == codes.NotFound && time.Now().Unix()-created > 10 {
			res = &wire.Result{Id: id, State: "unknown"}
		}
		if res != nil && res.State != "running" {
			_, _ = m.saveResult(ctx, i.ID, res, id)
		}
	}
}

func (m *Manager) follow(ctx context.Context, tenant, box, id string, after uint64, send func(*wire.Event) error) error {
	if _, err := m.execution(ctx, tenant, box, id); err != nil {
		return err
	}
	c, err := m.executionClient(ctx, tenant, box)
	if err != nil {
		return err
	}
	stream, err := c.Follow(ctx, &wire.Cursor{Id: id, After: after, Keepalive: true})
	if err != nil {
		return err
	}
	for {
		e, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if e.Result != nil {
			if _, err = m.saveResult(ctx, box, e.Result, id); err != nil {
				return err
			}
		}
		if err = send(e); err != nil {
			return err
		}
	}
}
