// Package kitebox manages tenant-scoped, leased sandboxes. Runtime adapters
// supply compute isolation, while the manager owns the durable lifecycle.
package kitebox

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	ErrConflict         = errors.New("operation conflicts with existing state")
	ErrInvalid          = errors.New("invalid request")
	ErrQuota            = errors.New("quota exceeded")
	ErrMissing          = errors.New("not found")
	ErrGone             = errors.New("runtime instance is gone")
	ErrWorkspaceMissing = errors.New("workspace storage is missing")
	ErrWorkspaceChanged = errors.New("workspace was replaced")
	ErrPending          = errors.New("instance not ready")
	ErrUnavailable      = errors.New("runtime unavailable")
	ErrIsolation        = errors.New("sandbox isolation requirements not met")
)

const (
	Provisioning = "Provisioning"
	Ready        = "Ready"
	Paused       = "Paused"
	Unavailable  = "Unavailable"
	Terminating  = "Terminating"
	Terminated   = "Terminated"
	MaxLife      = 24 * time.Hour
)

type Tenant struct {
	Name           string             `json:"name"`
	Limit          int                `json:"limit"`
	WorkspaceLimit int                `json:"workspace_limit,omitempty"`
	Quota          *Quota             `json:"quota,omitempty"`
	Profiles       map[string]Profile `json:"profiles"`
}

// Quota covers the sum of active reservations, independent of observed usage.
type Quota struct {
	CPUMillis  int64 `json:"cpu_millis"`
	MemoryMiB  int64 `json:"memory_mib"`
	StorageMiB int64 `json:"storage_mib"`
}

func (q *Quota) reserve(p Profile) bool {
	p = p.WithDefaults()
	if q.CPUMillis <= 0 || q.MemoryMiB <= 0 || q.StorageMiB <= 0 {
		return false
	}
	q.CPUMillis -= int64(p.CPUMillis)
	q.MemoryMiB -= int64(p.MemoryMiB)
	q.StorageMiB -= int64(p.DiskMiB + p.TmpMiB)
	for _, mount := range p.Mounts {
		q.StorageMiB -= int64(mount.SizeMiB)
	}
	return q.CPUMillis >= 0 && q.MemoryMiB >= 0 && q.StorageMiB >= 0
}

type CreateRequest struct {
	Profile   string `json:"profile"`
	TTL       int    `json:"ttl_seconds"`
	Workspace string `json:"workspace,omitempty"`
}

type Health = wire.Health

type Sandbox struct {
	Health      *Health `json:"health,omitempty"`
	ID          string  `json:"id"`
	Profile     string  `json:"profile"`
	Ports       []int   `json:"ports,omitempty"`
	Workspace   string  `json:"workspace,omitempty"`
	WorkspaceID string  `json:"workspace_id,omitempty"`
	State       string  `json:"state"`
	Reason      string  `json:"reason,omitempty"`
	Created     int64   `json:"created_at"`
	Expires     int64   `json:"expires_at"`
	Version     int64   `json:"version"`
}

// A sandbox ID binds one instance and profile. A fresh environment always gets a
// fresh ID, even if the caller retains and reattaches a workspace.
type Instance struct {
	ID, UID, Volume string
	Expires         int64
	version         int64
	paused          bool
	leaseKey        string
	CreateVolume    bool // Only allowed before the first successful attachment.
	Profile         Profile
}

type Runtime interface {
	// Ensure is idempotent by ID. Never replace a missing bound UID.
	Ensure(context.Context, Instance) (string, error)
	Connect(context.Context, Instance) (*grpc.ClientConn, error)
	// Destroy returns nil only after confirming absence.
	Destroy(context.Context, Instance) error
	Release(context.Context, string) error
}

type Manager struct {
	// HistoryRetention applies only to terminated boxes. Zero keeps history.
	HistoryRetention time.Duration
	// WorkspaceRetention is measured from detachment. Zero never expires data.
	WorkspaceRetention time.Duration
	db                 *sql.DB
	rt                 Runtime
	wake               chan struct{}
	work               chan struct{}
	cleanup            chan struct{}
	workers            sync.WaitGroup
	mu                 sync.Mutex
	conns              map[string]*grpc.ClientConn
}

func New(db *sql.DB, rt Runtime) *Manager {
	return &Manager{
		db: db, rt: rt, wake: make(chan struct{}, 1), conns: make(map[string]*grpc.ClientConn),
		work: make(chan struct{}, 6), cleanup: make(chan struct{}, 2),
	}
}

var name = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`)
var image = regexp.MustCompile(`^[a-z0-9][a-zA-Z0-9./:_-]*@sha256:[0-9a-f]{64}$`)

func (t Tenant) Validate() error {
	if !name.MatchString(t.Name) || t.Limit < 1 || t.WorkspaceLimit < 0 || len(t.Profiles) == 0 {
		return ErrInvalid
	}
	for key, p := range t.Profiles {
		if !name.MatchString(key) || !p.valid() {
			return ErrInvalid
		}
		if t.Quota != nil {
			remaining := *t.Quota
			if !remaining.reserve(p) {
				return ErrInvalid
			}
		}
	}
	return nil
}

func newID() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func hash(v any) string { b, _ := json.Marshal(v); return fmt.Sprintf("%x", sha256.Sum256(b)) }
func (m *Manager) signal() {
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

// Run performs runtime work outside transactions. Each claim fences old
// workers independently of the public version used for lifecycle changes.
func (m *Manager) Run(ctx context.Context) {
	defer func() {
		m.mu.Lock()
		defer m.mu.Unlock()
		for _, c := range m.conns {
			c.Close()
		}
	}()
	defer m.workers.Wait()
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	prune := time.NewTicker(time.Minute)
	defer prune.Stop()
	for {
		if err := m.reconcile(ctx); err != nil && ctx.Err() == nil {
			slog.Error("reconcile", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-prune.C:
			m.prune(ctx)
			m.workers.Go(func() {
				c, stop := context.WithTimeout(ctx, 30*time.Second)
				defer stop()
				if err := m.maintain(c); err != nil && ctx.Err() == nil {
					slog.Warn("maintenance", "error", err)
				}
			})
		case <-m.wake:
		}
	}
}

func (m *Manager) reconcile(ctx context.Context) error {
	now := time.Now().Unix()
	_, err := m.db.ExecContext(ctx, `UPDATE boxes SET state='Terminating', reason='expired', version=version+1, due=0
	WHERE expires<=$1 AND state IN ('Ready','Paused','Provisioning','Unavailable')`, now)
	if err != nil {
		return err
	}
	// Slow starts must not block expiry scans or occupy the cleanup slots.
	if err := m.dispatch(ctx, now, true, m.cleanup); err != nil {
		return err
	}
	return m.dispatch(ctx, now, false, m.work)
}

func (m *Manager) dispatch(ctx context.Context, now int64, terminating bool, slots chan struct{}) error {
	free := cap(slots) - len(slots)
	if free == 0 {
		return nil
	}
	rows, err := m.db.QueryContext(ctx, `SELECT id FROM boxes WHERE state<>'Terminated' AND due<=$1 AND claimed<=$1
	AND (state='Terminating')=$2 ORDER BY due LIMIT $3`, now, terminating, free)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, id := range ids {
		slots <- struct{}{}
		m.workers.Go(func() {
			err := m.step(ctx, id)
			<-slots
			if err != nil && ctx.Err() == nil {
				slog.Error("sandbox reconcile", "id", id, "error", err)
			} else if len(ids) == free {
				m.signal()
			}
		})
	}
	return nil
}

// An unhealthy application can still have a responsive Runner. Reinspect the
// runtime only while provisioning or when reconnecting to a missing Runner.
func (m *Manager) probe(ctx context.Context, b *record) (*wire.CheckResult, error) {
	inspect := b.State == Provisioning || b.State == Unavailable || b.State == Paused && b.Reason == "runner_unavailable"
	if !inspect || b.Reason == "service_starting" || b.Reason == serviceUnhealthy {
		result, err := m.check(ctx, b.instance)
		// A busy shared stream can delay a probe. Confirm a timeout before
		// closing it under active subscriptions or file transfers. Check is
		// versioned and idempotent, unlike a command or an input write.
		if status.Code(err) == codes.DeadlineExceeded && ctx.Err() == nil &&
			(b.State == Ready || b.State == Paused) && b.Expires > time.Now().Unix()+3 {
			return m.check(ctx, b.instance)
		}
		return result, err
	}
	i := &b.instance
	if i.Volume != "" && i.UID == "" {
		if err := m.db.QueryRowContext(ctx, "SELECT NOT initialized FROM workspaces WHERE volume=$1 AND owner=$2", i.Volume, b.ID).Scan(&i.CreateVolume); err != nil {
			return nil, err
		}
	}
	uid, err := m.rt.Ensure(ctx, *i)
	if uid != "" {
		i.UID = uid
	}
	if err != nil {
		return nil, err
	}
	return m.check(ctx, *i)
}

func (m *Manager) step(ctx context.Context, id string) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	now := time.Now().Unix()
	b, err := scan(m.db.QueryRowContext(ctx, `UPDATE boxes SET claimed=$1,claim_token=$2
	WHERE id=$3 AND claimed<=$4 AND due<=$4 AND state<>'Terminated' RETURNING `+fields, now+20, newID(), id, now))
	if errors.Is(err, ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	state, reason := b.State, b.Reason
	delay := int64(1)
	if state == Terminating {
		// The last probe may predate a command's exit. Bound the final read
		// so an unreachable Runner cannot hold up destruction.
		final, stop := context.WithTimeout(ctx, 2*time.Second)
		m.collect(final, b.instance)
		stop()
		m.disconnect(id)
		err = m.rt.Destroy(ctx, b.instance)
		if err == nil {
			state = Terminated
		}
	} else {
		const finalSeconds = 2
		var resp *wire.CheckResult
		resp, err = m.probe(ctx, &b)
		switch {
		case err == nil:
			last := b.Health.GetCheckedAt()
			state, reason, delay = b.observe(resp.Health)
			// Keep the normal ten-second cadence except just before the Runner exits.
			regular := state != b.State || resp.Health == nil || last/10 != b.Health.GetCheckedAt()/10
			if canManageRuns(state, reason) && (regular || b.Expires-time.Now().Unix() <= finalSeconds) {
				read, stop := context.WithDeadline(ctx, time.Unix(b.Expires, 0))
				m.collect(read, b.instance)
				stop()
			}
		case errors.Is(err, ErrGone):
			state, reason = Terminating, "instance_lost"
		case errors.Is(err, ErrWorkspaceMissing):
			state, reason = Terminating, "workspace_missing"
		case errors.Is(err, ErrIsolation):
			state, reason, delay = Terminating, "isolation_failed", 0
		case state == Provisioning && now-b.Created >= 120:
			state, reason = Terminating, "startup_timeout"
		case state == Provisioning && errors.Is(err, ErrPending):
			reason = ""
		default:
			if state != Provisioning && state != Paused {
				state = Unavailable
			}
			reason = "runner_unavailable"
			m.disconnect(id)
		}
		if left := b.Expires - time.Now().Unix(); left <= 0 {
			state, reason, delay = Terminating, "expired", 0
		} else if state == Ready || state == Paused {
			delay = min(delay, max(1, left-finalSeconds))
		}
	}
	if err != nil && !errors.Is(err, ErrPending) && !errors.Is(err, ErrGone) {
		slog.Warn("runtime operation pending", "id", id, "state", state, "error", err)
	}
	if err := m.finish(b, state, reason, delay); err != nil {
		return err
	}
	if delay == 0 {
		m.signal()
	}
	return nil
}

// Another replica may have deleted a sandbox for which we still hold a stream.
func (m *Manager) prune(ctx context.Context) {
	m.mu.Lock()
	stale := make(map[string]bool, len(m.conns))
	for id := range m.conns {
		stale[id] = true
	}
	m.mu.Unlock()
	if len(stale) == 0 {
		return
	}
	rows, err := m.db.QueryContext(ctx, "SELECT id FROM boxes WHERE state<>'Terminated'")
	if err != nil {
		return
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if rows.Scan(&id) != nil {
			return
		}
		delete(stale, id)
	}
	if rows.Err() == nil {
		for id := range stale {
			m.disconnect(id)
		}
	}
}

func (m *Manager) client(ctx context.Context, i Instance) (wire.RunnerClient, error) {
	m.mu.Lock()
	c := m.conns[i.ID]
	m.mu.Unlock()
	if c != nil {
		return wire.NewRunnerClient(c), nil
	}
	conn, err := m.rt.Connect(ctx, i)
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if existing := m.conns[i.ID]; existing != nil {
		conn.Close()
		return wire.NewRunnerClient(existing), nil
	}
	m.conns[i.ID] = conn
	return wire.NewRunnerClient(conn), nil
}

func (m *Manager) disconnect(id string) {
	m.mu.Lock()
	c := m.conns[id]
	delete(m.conns, id)
	m.mu.Unlock()
	if c != nil {
		c.Close()
	}
}
