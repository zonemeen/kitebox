package runner

import (
	"crypto/ed25519"
	"errors"
	"time"

	"github.com/zonemeen/kitebox/internal/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ConfigureLimit is applied before the server accepts any requests.
func (s *Server) ConfigureLimit(n int) error {
	if n < 0 || n > wire.MaxExecutionLimit {
		return errors.New("invalid execution limit")
	}
	if n != 0 {
		s.limit = n
	}
	return nil
}

// ArmLease runs before the first workload. Losing the controller never
// suspends the deadline. A callback already queued at renewal rechecks it.
func (s *Server) ArmLease(expires int64, key ed25519.PublicKey, stop func()) error {
	if len(key) != ed25519.PublicKeySize || expires <= time.Now().Unix() {
		return errors.New("invalid or expired lease")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.verifyKey = key
	s.expires = expires
	s.timer = time.AfterFunc(time.Until(time.Unix(expires, 0)), func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if left := time.Until(time.Unix(s.expires, 0)); left > 0 {
			s.timer.Reset(left)
			return
		}
		stop()
	})
	return nil
}

func (s *Server) confirm(req *wire.Lease) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.timer == nil {
		return 0, nil
	}
	if s.expires <= time.Now().Unix() {
		return 0, status.Error(codes.FailedPrecondition, "lease expired")
	}
	if req.Version > s.version {
		if !ed25519.Verify(s.verifyKey, wire.StateMessage(s.id, req.Version, req.ExpiresAt, req.Paused), req.StateSignature) {
			return 0, status.Error(codes.PermissionDenied, "invalid state")
		}
		if err := s.setPaused(req.Paused); err != nil {
			return 0, err
		}
		s.version = req.Version
	}
	if req.ExpiresAt > s.expires {
		if !ed25519.Verify(s.verifyKey, wire.LeaseMessage(s.id, req.ExpiresAt), req.Signature) {
			return 0, status.Error(codes.PermissionDenied, "invalid lease")
		}
		s.expires = req.ExpiresAt
		s.timer.Reset(time.Until(time.Unix(s.expires, 0)))
	}
	return s.expires, nil
}
