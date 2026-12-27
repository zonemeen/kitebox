package kitebox

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc"
)

// A per-instance signing key keeps a local workload with access to the
// Runner socket from extending its own lease.
func (i Instance) signer() ed25519.PrivateKey {
	seed := sha256.Sum256([]byte(i.leaseKey))
	return ed25519.NewKeyFromSeed(seed[:])
}

func (m *Manager) check(ctx context.Context, i Instance) (*wire.CheckResult, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	c, err := m.client(ctx, i)
	if err != nil {
		return nil, err
	}
	req := &wire.Lease{}
	if i.leaseKey != "" {
		req.ExpiresAt = i.Expires
		req.Version, req.Paused = i.version, i.paused
		req.StateSignature = ed25519.Sign(i.signer(), wire.StateMessage(i.ID, i.version, i.Expires, i.paused))
		req.Signature = ed25519.Sign(i.signer(), wire.LeaseMessage(i.ID, i.Expires))
	}
	res, err := c.Check(ctx, req, grpc.WaitForReady(true))
	if err != nil {
		return nil, err
	}
	if res.Id != i.ID {
		return nil, ErrGone
	}
	if limit := i.Profile.ExecutionLimit; limit != 0 && int(res.Health.GetExecutionLimit()) != limit {
		return nil, ErrIsolation
	}
	if res.ExpiresAt < req.ExpiresAt || res.Health.GetPaused() != i.paused {
		return nil, ErrUnavailable
	}
	return res, nil
}

// SetPaused persists the desired state before sending its signed version. A
// delayed probe from another controller cannot undo a newer pause or resume.
func (m *Manager) SetPaused(ctx context.Context, tenant, id string, paused bool, version int64) (Sandbox, error) {
	if version < 1 {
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
	if b.Version != version || (b.State != Ready && b.State != Paused) || b.Expires <= time.Now().Unix() ||
		b.instance.leaseKey == "" || b.Health.GetExecutionLimit() == 0 || len(b.instance.Profile.Services) != 0 {
		return Sandbox{}, ErrConflict
	}
	if b.instance.paused != paused {
		b.State = Ready
		if paused {
			b.State = Paused
		}
		b.Version++
		b.instance.paused, b.instance.version = paused, b.Version
		if _, err = tx.ExecContext(ctx, "UPDATE boxes SET state=$1,version=$2,due=0 WHERE id=$3", b.State, b.Version, id); err != nil {
			return Sandbox{}, err
		}
		if err = audit(tx, tenant, id, b.State); err != nil {
			return Sandbox{}, err
		}
	}
	if err = tx.Commit(); err != nil {
		return Sandbox{}, err
	}
	m.signal()
	res, err := m.check(context.WithoutCancel(ctx), b.instance)
	if err != nil {
		return Sandbox{}, ErrUnavailable
	}
	b.observe(res.Health)
	return b.Sandbox, nil
}
