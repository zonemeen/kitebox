package kitebox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"modernc.org/sqlite"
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
CREATE INDEX IF NOT EXISTS boxes_expiration_live ON boxes(expires) WHERE state IN ('Ready','Paused','Provisioning','Unavailable');
CREATE INDEX IF NOT EXISTS boxes_owner ON boxes(tenant,created,id);
CREATE INDEX IF NOT EXISTS boxes_active_tenant ON boxes(tenant) WHERE state<>'Terminated';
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
		err = initSchema(db, pg)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// Upgrade the original schema atomically. Existing volumes are never treated
// as new, even if their backing storage was lost before the upgrade.
func initSchema(db *sql.DB, pg bool) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if pg {
		if _, err = tx.Exec("SELECT pg_advisory_xact_lock(hashtext('kitebox.schema'))"); err != nil {
			return err
		}
	}
	if _, err = tx.Exec(schema); err != nil {
		return err
	}
	columns, err := tableColumns(tx, "SELECT * FROM boxes LIMIT 0")
	if err != nil {
		return err
	}
	if !slices.Contains(columns, "claim_token") {
		_, err = tx.Exec(`ALTER TABLE boxes ADD COLUMN claim_token TEXT NOT NULL DEFAULT '';
		ALTER TABLE workspaces ADD COLUMN initialized BOOLEAN NOT NULL DEFAULT TRUE;
		UPDATE runs SET state='unknown' WHERE state IN ('dispatching','running')
		AND EXISTS (SELECT 1 FROM boxes WHERE boxes.id=runs.box AND boxes.state='Terminated');`)
		if err != nil {
			return err
		}
	}
	if !slices.Contains(columns, "lease_key") {
		if _, err = tx.Exec("ALTER TABLE boxes ADD COLUMN lease_key TEXT NOT NULL DEFAULT ''"); err != nil {
			return err
		}
	}
	if !slices.Contains(columns, "health") {
		if _, err = tx.Exec("ALTER TABLE boxes ADD COLUMN health TEXT NOT NULL DEFAULT 'null'"); err != nil {
			return err
		}
	}
	if !slices.Contains(columns, "terminated_at") {
		_, err = tx.Exec(`ALTER TABLE boxes ADD COLUMN terminated_at BIGINT NOT NULL DEFAULT 0;
		ALTER TABLE runs ADD COLUMN reason TEXT NOT NULL DEFAULT '';
		ALTER TABLE workspaces ADD COLUMN retry_at BIGINT NOT NULL DEFAULT 0;
		CREATE INDEX IF NOT EXISTS audit_object ON audit (object_id);
		CREATE INDEX IF NOT EXISTS boxes_history ON boxes (terminated_at) WHERE state='Terminated';
		CREATE INDEX IF NOT EXISTS workspace_retry ON workspaces (retry_at) WHERE owner='deleting';
		DROP INDEX IF EXISTS boxes_expiration;`)
		if err != nil {
			return err
		}
		// Start the retention window at migration for pre-existing history.
		if _, err = tx.Exec("UPDATE boxes SET terminated_at=$1 WHERE state='Terminated'", time.Now().Unix()); err != nil {
			return err
		}
	}
	columns, err = tableColumns(tx, "SELECT * FROM workspaces LIMIT 0")
	if err != nil {
		return err
	}
	if !slices.Contains(columns, "idle_since") {
		if _, err = tx.Exec(`ALTER TABLE workspaces ADD COLUMN idle_since BIGINT NOT NULL DEFAULT 0;
		CREATE INDEX IF NOT EXISTS workspace_idle ON workspaces (idle_since) WHERE owner='';`); err != nil {
			return err
		}
		// The previous schema has no reliable time for the last detach.
		if _, err = tx.Exec("UPDATE workspaces SET idle_since=$1 WHERE owner=''", time.Now().Unix()); err != nil {
			return err
		}
	}
	// Older controllers only recorded the first attachment after service readiness.
	if _, err = tx.Exec(`UPDATE workspaces SET initialized=TRUE WHERE NOT initialized
	AND EXISTS (SELECT 1 FROM boxes WHERE boxes.tenant=workspaces.tenant AND boxes.volume=workspaces.volume AND uid<>'')`); err != nil {
		return err
	}
	return tx.Commit()
}

func tableColumns(tx *sql.Tx, query string) ([]string, error) {
	rows, err := tx.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return rows.Columns()
}

type record struct {
	Sandbox
	tenant, digest, claimToken string
	instance                   Instance
}

const fields = "id,profile,workspace,state,reason,created,expires,version,tenant,digest,uid,volume,spec,claim_token,health,lease_key"

type row interface{ Scan(...any) error }

func scan(r row) (record, error) {
	var b record
	var raw, health string
	err := r.Scan(&b.ID, &b.Profile, &b.Workspace, &b.State, &b.Reason, &b.Created, &b.Expires, &b.Version, &b.tenant, &b.digest, &b.instance.UID, &b.WorkspaceID, &raw, &b.claimToken, &health, &b.instance.leaseKey)
	if errors.Is(err, sql.ErrNoRows) {
		return b, ErrMissing
	}
	if err != nil {
		return b, err
	}
	if err = json.Unmarshal([]byte(health), &b.Health); err != nil {
		return b, err
	}
	b.instance.Expires = b.Expires
	b.instance.version, b.instance.paused = b.Version, b.State == Paused
	b.instance.ID = b.ID
	b.instance.Volume = b.WorkspaceID
	err = json.Unmarshal([]byte(raw), &b.instance.Profile)
	b.Ports = b.instance.Profile.Ports
	return b, err
}

func audit(tx *sql.Tx, tenant, id, action string) error {
	_, err := tx.Exec("INSERT INTO audit VALUES ($1,$2,$3,$4)", tenant, id, action, time.Now().Unix())
	return err
}

// SQLite uses a single connection. PostgreSQL must serialize lifecycle
// decisions on the sandbox row until the transaction commits.
func (m *Manager) forUpdate() string {
	if _, local := m.db.Driver().(*sqlite.Driver); local {
		return ""
	}
	return " FOR UPDATE"
}

func (m *Manager) runInsert() string {
	return `INSERT INTO runs(id,box,idem,digest,state,created)
	SELECT $1,id,$3,$4,'dispatching',$5 FROM boxes
	WHERE id=$2 AND tenant=$6 AND state='Ready' AND expires>$5` + m.forUpdate() + `
	ON CONFLICT(box,idem) DO UPDATE SET idem=excluded.idem RETURNING id,digest,state,code,reason`
}

// The caller holds the tenant admission lock. Charge the original snapshots
// until destruction is confirmed, even if the operator has changed profiles.
func checkQuota(ctx context.Context, tx *sql.Tx, t Tenant, p Profile) error {
	var n int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM boxes WHERE tenant=$1 AND state<>'Terminated'", t.Name).Scan(&n); err != nil {
		return err
	}
	if n >= t.Limit {
		return ErrQuota
	}
	if t.Quota == nil {
		return nil
	}
	remaining := *t.Quota
	if !remaining.reserve(p) {
		return ErrQuota
	}
	rows, err := tx.QueryContext(ctx, "SELECT spec FROM boxes WHERE tenant=$1 AND state<>'Terminated'", t.Name)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var raw []byte
		var active Profile
		if err := rows.Scan(&raw); err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &active); err != nil {
			return err
		}
		if !remaining.reserve(active) {
			return ErrQuota
		}
	}
	return rows.Err()
}

func (m *Manager) Create(ctx context.Context, t Tenant, key string, in CreateRequest) (Sandbox, error) {
	var zero Sandbox
	profile, ok := t.Profiles[in.Profile]
	if !ok || !profile.valid() || key == "" || len(key) > 128 || in.TTL < 1 || in.TTL > int(MaxLife.Seconds()) ||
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
	if err = checkQuota(ctx, tx, t, profile); err != nil {
		return zero, err
	}
	now := time.Now().Unix()
	s := Sandbox{ID: newID(), Profile: in.Profile, Ports: slices.Clone(profile.Ports), Workspace: in.Workspace, State: Provisioning, Created: now, Expires: now + int64(in.TTL), Version: 1}
	if in.Workspace != "" {
		var n int
		if err = tx.QueryRow("SELECT COUNT(*) FROM workspaces WHERE tenant=$1 AND name<>$2", t.Name, in.Workspace).Scan(&n); err != nil {
			return zero, err
		}
		if n >= t.WorkspaceLimit {
			return zero, ErrQuota
		}
		err = tx.QueryRow(`INSERT INTO workspaces(tenant,name,volume,owner,initialized) VALUES($1,$2,$3,$4,FALSE)
		ON CONFLICT(tenant,name) DO UPDATE SET owner=excluded.owner,idle_since=0 WHERE workspaces.owner='' RETURNING volume`, t.Name, in.Workspace, newID(), s.ID).Scan(&s.WorkspaceID)
		if errors.Is(err, sql.ErrNoRows) {
			return zero, ErrConflict
		}
		if err != nil {
			return zero, err
		}
	}
	spec, _ := json.Marshal(profile)
	_, err = tx.Exec(`INSERT INTO boxes (id,tenant,idem,digest,profile,spec,workspace,volume,state,created,expires,lease_key)
	VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`, s.ID, t.Name, key, hash(in), in.Profile, string(spec), in.Workspace, s.WorkspaceID, s.State, now, s.Expires, newID())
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
	if version < 1 || expires < 1 {
		return Sandbox{}, ErrInvalid
	}
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return Sandbox{}, err
	}
	defer tx.Rollback()
	b, err := scan(tx.QueryRowContext(ctx, "SELECT "+fields+" FROM boxes WHERE tenant=$1 AND id=$2"+m.forUpdate(), tenant, id))
	if err != nil {
		return Sandbox{}, err
	}
	// A lock wait can outlast the lease, even for a no-op request.
	if (b.State != Ready && b.State != Paused) || b.Version != version || b.Expires <= time.Now().Unix() {
		return Sandbox{}, ErrConflict
	}
	if expires > b.Created+int64(MaxLife.Seconds()) || expires < b.Expires {
		return Sandbox{}, ErrInvalid
	}
	if expires != b.Expires {
		if _, err = tx.ExecContext(ctx, "UPDATE boxes SET expires=$1,version=version+1,due=0 WHERE id=$2", expires, id); err != nil {
			return Sandbox{}, err
		}
		if err = audit(tx, tenant, id, "renew"); err != nil {
			return Sandbox{}, err
		}
		b.Expires, b.instance.Expires = expires, expires
		b.Version++
		b.instance.version = b.Version
	}
	if err = tx.Commit(); err != nil {
		return Sandbox{}, err
	}
	// Only sign committed deadlines. A missed acknowledgement is retried by
	// reconciliation and by an idempotent renewal with the current version.
	if b.instance.leaseKey != "" && b.instance.UID != "" {
		if _, err = m.check(context.WithoutCancel(ctx), b.instance); err != nil {
			m.signal()
			return Sandbox{}, ErrUnavailable
		}
	}
	return b.Sandbox, nil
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
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	next := b.Version
	if state != b.State {
		next++
	}
	health, err := json.Marshal(b.Health)
	if err != nil {
		return err
	}
	var ended int64
	if state == Terminated {
		ended = time.Now().Unix()
	}
	res, err := tx.ExecContext(ctx, `UPDATE boxes SET state=$1,reason=$2,uid=$3,version=$4,due=$5,health=$9,terminated_at=$10,claimed=0,claim_token=''
	WHERE id=$6 AND version=$7 AND claim_token=$8`, state, reason, b.instance.UID, next, time.Now().Unix()+delay, b.ID, b.Version, b.claimToken, string(health), ended)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		// A concurrent renew/delete may change the version. Only release our own claim.
		_, err = tx.ExecContext(ctx, "UPDATE boxes SET claimed=0,claim_token='' WHERE id=$1 AND claim_token=$2", b.ID, b.claimToken)
		if err != nil {
			return err
		}
	} else if state != b.State {
		if err = audit(tx, b.tenant, b.ID, state); err != nil {
			return err
		}
		if state == Terminated {
			if _, err = tx.Exec("UPDATE workspaces SET owner='',idle_since=$2 WHERE owner=$1", b.ID, ended); err != nil {
				return err
			}
			if _, err = tx.Exec("UPDATE runs SET state='unknown' WHERE box=$1 AND state IN ('running','dispatching')", b.ID); err != nil {
				return err
			}
		}
	}
	// Services can write before Ready, even if a concurrent delete won the version race.
	if b.instance.CreateVolume && b.instance.UID != "" {
		if _, err = tx.Exec("UPDATE workspaces SET initialized=TRUE WHERE volume=$1 AND owner=$2", b.WorkspaceID, b.ID); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// Workspaces remain discoverable after the last sandbox's history is purged.
type Workspace struct {
	Name      string `json:"name"`
	ID        string `json:"workspace_id"`
	State     string `json:"state"`
	IdleSince int64  `json:"idle_since,omitempty"`
	Expires   int64  `json:"expires_at,omitempty"`
}

func (m *Manager) ListWorkspaces(ctx context.Context, tenant string, limit, offset int) ([]Workspace, error) {
	if limit < 1 || limit > 100 || offset < 0 {
		return nil, ErrInvalid
	}
	rows, err := m.db.QueryContext(ctx, `SELECT name,volume,owner,idle_since FROM workspaces
		WHERE tenant=$1 ORDER BY name LIMIT $2 OFFSET $3`, tenant, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []Workspace{}
	for rows.Next() {
		var w Workspace
		var owner string
		if err := rows.Scan(&w.Name, &w.ID, &owner, &w.IdleSince); err != nil {
			return nil, err
		}
		switch owner {
		case "":
			w.State = "idle"
			if m.WorkspaceRetention > 0 && w.IdleSince > 0 {
				w.Expires = time.Unix(w.IdleSince, 0).Add(m.WorkspaceRetention).Unix()
			}
		case "deleting":
			w.State = "deleting"
		default:
			w.State = "attached"
		}
		items = append(items, w)
	}
	return items, rows.Err()
}

func (m *Manager) Release(ctx context.Context, tenant, workspace, vol string) error {
	if vol == "" {
		return ErrInvalid
	}
	res, err := m.db.ExecContext(ctx, `UPDATE workspaces SET owner='deleting',retry_at=$4
	WHERE tenant=$1 AND name=$2 AND volume=$3 AND owner IN ('','deleting')`, tenant, workspace, vol, time.Now().Unix()+30)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		var current string
		err = m.db.QueryRowContext(ctx, "SELECT volume FROM workspaces WHERE tenant=$1 AND name=$2", tenant, workspace).Scan(&current)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if current != vol {
			return ErrWorkspaceChanged
		}
		return ErrConflict
	}
	if err = m.rt.Release(ctx, vol); err != nil {
		return err
	}
	_, err = m.db.ExecContext(ctx, "DELETE FROM workspaces WHERE volume=$1 AND owner='deleting'", vol)
	return err
}
