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
		req.Signature = ed25519.Sign(i.signer(), wire.LeaseMessage(i.ID, i.Expires))
	}
	res, err := c.Check(ctx, req, grpc.WaitForReady(true))
	if err != nil {
		return nil, err
	}
	if res.Id != i.ID {
		return nil, ErrGone
	}
	if res.ExpiresAt < req.ExpiresAt {
		return nil, ErrUnavailable
	}
	return res, nil
}
