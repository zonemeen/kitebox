package kitebox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

const schema = `
CREATE TABLE IF NOT EXISTS tenants (name TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS boxes (
 id TEXT PRIMARY KEY, tenant TEXT NOT NULL, idem TEXT NOT NULL, digest TEXT NOT NULL,
 profile TEXT NOT NULL, spec TEXT NOT NULL, workspace TEXT NOT NULL, volume TEXT NOT NULL, uid TEXT NOT NULL DEFAULT '',
 state TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', created BIGINT NOT NULL, expires BIGINT NOT NULL,
 version BIGINT NOT NULL DEFAULT 1, due BIGINT NOT NULL DEFAULT 0, claimed BIGINT NOT NULL DEFAULT 0,
 UNIQUE(tenant,idem)
);
CREATE INDEX IF NOT EXISTS boxes_due ON boxes (due) WHERE state<>'Terminated';
CREATE INDEX IF NOT EXISTS boxes_expiration ON boxes(expires) WHERE state IN ('Ready','Provisioning','Unavailable');
CREATE INDEX IF NOT EXISTS boxes_owner ON boxes(tenant,created,id);
CREATE TABLE IF NOT EXISTS workspaces (
 tenant TEXT NOT NULL, name TEXT NOT NULL, volume TEXT NOT NULL UNIQUE, owner TEXT NOT NULL, PRIMARY KEY(tenant,name)
);
CREATE TABLE IF NOT EXISTS runs (
 id TEXT PRIMARY KEY, box TEXT NOT NULL, idem TEXT NOT NULL, digest TEXT NOT NULL,
 state TEXT NOT NULL, code INTEGER, created BIGINT NOT NULL, UNIQUE(box,idem)
);
CREATE TABLE IF NOT EXISTS audit (
 tenant TEXT NOT NULL, object_id TEXT NOT NULL, action TEXT NOT NULL, occurred BIGINT NOT NULL
);
`

// Open accepts a local SQLite path or a PostgreSQL URL (when the pg driver is linked).
func Open(dsn string) (*sql.DB, error) {
	pg := strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://")
	driver := "sqlite"
	if pg {
		driver = "postgres"
	}
	db, err := sql.Open(driver, dsn)
	if err != nil {
		return nil, err
	}
	if !pg {
		db.SetMaxOpenConns(1)
		_, err = db.Exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;")
	} else {
		db.SetMaxOpenConns(24)
	}
	if err == nil {
		_, err = db.Exec(schema)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

type record struct {
	Sandbox
	tenant, digest string
	instance       Instance
}

const fields = "id,profile,workspace,state,reason,created,expires,version,tenant,digest,uid,volume,spec"

type row interface{ Scan(...any) error }

func scan(r row) (record, error) {
	var b record
	var raw string
	err := r.Scan(&b.ID, &b.Profile, &b.Workspace, &b.State, &b.Reason, &b.Created, &b.Expires, &b.Version, &b.tenant, &b.digest, &b.instance.UID, &b.instance.Volume, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrMissing
	}
	if err != nil {
		return b, err
	}
	b.instance.ID = b.ID
	return b, json.Unmarshal([]byte(raw), &b.instance.Profile)
}

func audit(tx *sql.Tx, tenant, id, action string) error {
	_, err := tx.Exec("INSERT INTO audit VALUES ($1,$2,$3,$4)", tenant, id, action, time.Now().Unix())
	return err
}

func (m *Manager) Create(ctx context.Context, t Tenant, key string, in CreateRequest) (Sandbox, error) {
	var zero Sandbox
	profile, ok := t.Profiles[in.Profile]
	if !ok || key == "" || len(key) > 128 || in.TTL < 1 || in.TTL > int(MaxLife.Seconds()) ||
		(in.Workspace != "" && !name.MatchString(in.Workspace)) {
		return zero, ErrInvalid
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	// The upsert serializes admissions within one tenant, including on PostgreSQL.
	if _, err = tx.Exec("INSERT INTO tenants VALUES ($1) ON CONFLICT(name) DO UPDATE SET name=excluded.name", t.Name); err != nil {
		return zero, err
	}
	b, err := scan(tx.QueryRow("SELECT "+fields+" FROM boxes WHERE tenant=$1 AND idem=$2", t.Name, key))
	if err == nil {
		if b.digest != hash(in) {
			return zero, ErrConflict
		}
		return b.Sandbox, nil
	}
	if !errors.Is(err, ErrMissing) {
		return zero, err
	}
	var n int
	if err = tx.QueryRow("SELECT COUNT(*) FROM boxes WHERE tenant=$1 AND state<>'Terminated'", t.Name).Scan(&n); err != nil {
		return zero, err
	}
	if n >= t.Limit {
		return zero, ErrQuota
	}
	now := time.Now().Unix()
	s := Sandbox{ID: newID(), Profile: in.Profile, Workspace: in.Workspace, State: Provisioning, Created: now, Expires: now + int64(in.TTL), Version: 1}
	volume := ""
	if in.Workspace != "" {
		if err = tx.QueryRow("SELECT COUNT(*) FROM workspaces WHERE tenant=$1 AND name<>$2", t.Name, in.Workspace).Scan(&n); err != nil {
			return zero, err
		}
		if n >= t.WorkspaceLimit {
			return zero, ErrQuota
		}
		err = tx.QueryRow(`INSERT INTO workspaces VALUES($1,$2,$3,$4)
		ON CONFLICT(tenant,name) DO UPDATE SET owner=excluded.owner WHERE workspaces.owner='' RETURNING volume`, t.Name, in.Workspace, newID(), s.ID).Scan(&volume)
		if errors.Is(err, sql.ErrNoRows) {
			return zero, ErrConflict
		}
		if err != nil {
			return zero, err
		}
	}
	spec, _ := json.Marshal(profile)
	_, err = tx.Exec(`INSERT INTO boxes (id,tenant,idem,digest,profile,spec,workspace,volume,state,created,expires)
	VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`, s.ID, t.Name, key, hash(in), in.Profile, string(spec), in.Workspace, volume, s.State, now, s.Expires)
	if err != nil {
		return zero, err
	}
	if err = audit(tx, t.Name, s.ID, "create"); err != nil {
		return zero, err
	}
	if err = tx.Commit(); err != nil {
		return zero, err
	}
	m.signal()
	return s, nil
}

func (m *Manager) get(ctx context.Context, tenant, id string) (record, error) {
	return scan(m.db.QueryRowContext(ctx, "SELECT "+fields+" FROM boxes WHERE tenant=$1 AND id=$2", tenant, id))
}

func (m *Manager) Get(ctx context.Context, tenant, id string) (Sandbox, error) {
	b, err := m.get(ctx, tenant, id)
	return b.Sandbox, err
}

func (m *Manager) List(ctx context.Context, tenant string, limit, offset int) ([]Sandbox, error) {
	if limit < 1 || limit > 100 || offset < 0 {
		return nil, ErrInvalid
	}
	rows, err := m.db.QueryContext(ctx, "SELECT "+fields+" FROM boxes WHERE tenant=$1 ORDER BY created DESC,id DESC LIMIT $2 OFFSET $3", tenant, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Sandbox{}
	for rows.Next() {
		b, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, b.Sandbox)
	}
	return out, rows.Err()
}

func (m *Manager) Renew(ctx context.Context, tenant, id string, expires, version int64) (Sandbox, error) {
	b, err := m.Get(ctx, tenant, id)
	if err != nil {
		return Sandbox{}, err
	}
	if expires > b.Created+int64(MaxLife.Seconds()) || expires < b.Expires {
		return Sandbox{}, ErrInvalid
	}
	if expires == b.Expires && b.State == Ready && expires > time.Now().Unix() {
		return b, nil
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return Sandbox{}, err
	}
	defer tx.Rollback()
	updated, err := scan(tx.QueryRow(`UPDATE boxes SET expires=$1,version=version+1 WHERE tenant=$2 AND id=$3 AND state='Ready' AND expires>$4 AND version=$5 RETURNING `+fields, expires, tenant, id, time.Now().Unix(), version))
	if errors.Is(err, ErrMissing) {
		return Sandbox{}, ErrConflict
	}
	if err != nil {
		return Sandbox{}, err
	}
	if err = audit(tx, tenant, id, "renew"); err != nil {
		return Sandbox{}, err
	}
	return updated.Sandbox, tx.Commit()
}

func (m *Manager) Delete(ctx context.Context, tenant, id string) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.Exec(`UPDATE boxes SET state='Terminating',reason='deleted',version=version+1,due=0 WHERE tenant=$1 AND id=$2 AND state NOT IN ('Terminating','Terminated')`, tenant, id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		_, err = scan(tx.QueryRow("SELECT "+fields+" FROM boxes WHERE tenant=$1 AND id=$2", tenant, id))
		return err
	}
	if err = audit(tx, tenant, id, "delete"); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	m.signal()
	return nil
}

func (m *Manager) finish(b record, state, reason string, delay int64) error {
	tx, err := m.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	next := b.Version
	if state != b.State {
		next++
	}
	res, err := tx.Exec(`UPDATE boxes SET state=$1,reason=$2,uid=$3,version=$4,due=$5,claimed=0 WHERE id=$6 AND version=$7`, state, reason, b.instance.UID, next, time.Now().Unix()+delay, b.ID, b.Version)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		_, err = tx.Exec("UPDATE boxes SET claimed=0 WHERE id=$1", b.ID)
		if err != nil {
			return err
		}
	} else if state != b.State {
		if err = audit(tx, b.tenant, b.ID, state); err != nil {
			return err
		}
		if state == Terminated {
			if _, err = tx.Exec("UPDATE workspaces SET owner='' WHERE owner=$1", b.ID); err != nil {
				return err
			}
			if _, err = tx.Exec("UPDATE runs SET state='unknown' WHERE box=$1 AND state IN ('running','dispatching')", b.ID); err != nil {
				return err
			}
		}
	}
	return tx.Commit()
}

func (m *Manager) Release(ctx context.Context, tenant, workspace string) error {
	var vol string
	err := m.db.QueryRowContext(ctx, `UPDATE workspaces SET owner='deleting' WHERE tenant=$1 AND name=$2 AND owner IN ('','deleting') RETURNING volume`, tenant, workspace).Scan(&vol)
	if errors.Is(err, sql.ErrNoRows) {
		var exists int
		if err = m.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM workspaces WHERE tenant=$1 AND name=$2", tenant, workspace).Scan(&exists); err != nil {
			return err
		}
		if exists > 0 {
			return ErrConflict
		}
		return nil
	}
	if err != nil {
		return err
	}
	if err = m.rt.Release(ctx, vol); err != nil {
		return err
	}
	_, err = m.db.ExecContext(ctx, "DELETE FROM workspaces WHERE volume=$1 AND owner='deleting'", vol)
	return err
}
