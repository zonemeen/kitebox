package kitebox

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"kitebox/internal/wire"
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
	if b.State != Ready || time.Now().Unix() >= b.Expires {
		return nil, ErrConflict
	}
	return m.client(ctx, b.instance)
}

func (m *Manager) Start(ctx context.Context, tenant, id, key string, in Command) (Execution, error) {
	var x Execution
	if key == "" || len(key) > 128 || len(in.Argv) == 0 || in.Argv[0] == "" || in.Timeout < 1 || in.Timeout > 86400 {
		return x, ErrInvalid
	}
	c, err := m.active(ctx, tenant, id)
	if err != nil {
		return x, err
	}
	x.ID = newID()
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return x, err
	}
	defer tx.Rollback()
	var digest string
	var old string
	err = tx.QueryRow(`INSERT INTO runs(id,box,idem,digest,state,created) VALUES($1,$2,$3,$4,'dispatching',$5)
	ON CONFLICT(box,idem) DO UPDATE SET idem=excluded.idem RETURNING id,digest,state,code`, x.ID, id, key, hash(in), time.Now().Unix()).Scan(&old, &digest, &x.State, &x.ExitCode)
	if err != nil {
		return x, err
	}
	if x.ID != old {
		if digest != hash(in) {
			return x, ErrConflict
		}
		x.ID = old
		return x, nil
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
			x.State = "rejected"
			_, err = m.db.ExecContext(send, "UPDATE runs SET state='rejected' WHERE id=$1", x.ID)
			return x, err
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
	case "running", "exited", "canceled", "timed_out", "failed", "unknown":
	default:
		return Execution{}, ErrUnavailable
	}
	_, err := m.db.ExecContext(ctx, `UPDATE runs SET state=$1,code=$2 WHERE box=$3 AND id=$4 AND state IN ('dispatching','running')`, x.State, x.ExitCode, box, want)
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

func (m *Manager) Execution(ctx context.Context, tenant, box, id string, cancel bool) (Execution, error) {
	x, err := m.execution(ctx, tenant, box, id)
	if err != nil || (x.State != "running" && x.State != "dispatching") {
		return x, err
	}
	c, err := m.active(ctx, tenant, box)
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
		return x, nil
	}
	if err != nil {
		return x, err
	}
	return m.saveResult(ctx, box, res, id)
}

// Capture terminal results for disconnected callers, without storing output.
func (m *Manager) collect(ctx context.Context, box string, c wire.RunnerClient) {
	rows, err := m.db.QueryContext(ctx, "SELECT id,created FROM runs WHERE box=$1 AND state IN ('dispatching','running')", box)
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
	for id, created := range pending {
		res, err := c.Status(ctx, &wire.Key{Id: id})
		if status.Code(err) == codes.NotFound && time.Now().Unix()-created > 10 {
			res = &wire.Result{Id: id, State: "unknown"}
		}
		if res != nil && res.State != "running" {
			_, _ = m.saveResult(ctx, box, res, id)
		}
	}
}

func (m *Manager) follow(ctx context.Context, tenant, box, id string, after uint64, send func(*wire.Event) error) error {
	c, err := m.active(ctx, tenant, box)
	if err != nil {
		return err
	}
	if _, err = m.execution(ctx, tenant, box, id); err != nil {
		return err
	}
	stream, err := c.Follow(ctx, &wire.Cursor{Id: id, After: after})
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
