package kitebox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

func (m *Manager) maintain(ctx context.Context) error {
	// A failed history purge must not prevent already accepted deletions.
	var historyErr error
	if m.HistoryRetention > 0 {
		historyErr = m.purge(ctx, time.Now().Add(-m.HistoryRetention).Unix())
	}
	return errors.Join(historyErr, m.reclaimWorkspaces(ctx))
}

// Check ownership and idle time again on update in case another controller
// reattached the workspace. Explicit If-Match deletions use the same retry path.
func (m *Manager) reclaimWorkspaces(ctx context.Context) error {
	if m.WorkspaceRetention > 0 {
		cutoff := time.Now().Add(-m.WorkspaceRetention).Unix()
		const idle = "owner='' AND idle_since>0 AND idle_since<=$1"
		_, err := m.db.ExecContext(ctx, `UPDATE workspaces SET owner='deleting',retry_at=0
			WHERE `+idle+` AND volume IN (SELECT volume FROM workspaces WHERE `+idle+`
			ORDER BY idle_since LIMIT 16)`, cutoff)
		if err != nil {
			return err
		}
	}
	rows, err := m.db.QueryContext(ctx, `SELECT tenant,name,volume FROM workspaces
		WHERE owner='deleting' AND retry_at<=$1 ORDER BY retry_at LIMIT 16`, time.Now().Unix())
	if err != nil {
		return err
	}
	var pending [][3]string
	for rows.Next() {
		var key [3]string
		if err = rows.Scan(&key[0], &key[1], &key[2]); err != nil {
			rows.Close()
			return err
		}
		pending = append(pending, key)
	}
	rows.Close()
	if err = rows.Err(); err != nil {
		return err
	}
	for _, key := range pending {
		c, stop := context.WithTimeout(ctx, 5*time.Second)
		err = m.Release(c, key[0], key[1], key[2])
		stop()
		if err != nil && !errors.Is(err, ErrPending) && !errors.Is(err, ErrWorkspaceChanged) {
			slog.Warn("workspace release pending", "volume", key[2], "error", err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

// Keep the idempotency records, execution results and audit trail together
// until the retention window following confirmed destruction has elapsed.
func (m *Manager) purge(ctx context.Context, cutoff int64) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	q := `SELECT id FROM boxes WHERE state='Terminated' AND terminated_at>0 AND terminated_at<=$1 ORDER BY terminated_at LIMIT 100`
	if lock := m.forUpdate(); lock != "" {
		q += lock + " SKIP LOCKED"
	}
	rows, err := tx.QueryContext(ctx, q, cutoff)
	if err != nil {
		return err
	}
	var ids []any
	var keys []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
		keys = append(keys, fmt.Sprintf("$%d", len(ids)))
	}
	rows.Close()
	if err = rows.Err(); err != nil || len(ids) == 0 {
		return err
	}
	in := "(" + strings.Join(keys, ",") + ")"
	for _, stmt := range []string{
		"DELETE FROM audit WHERE object_id IN (SELECT id FROM runs WHERE box IN " + in + ")",
		"DELETE FROM audit WHERE object_id IN " + in,
		"DELETE FROM runs WHERE box IN " + in,
		"DELETE FROM boxes WHERE id IN " + in,
	} {
		if _, err = tx.ExecContext(ctx, stmt, ids...); err != nil {
			return err
		}
	}
	return tx.Commit()
}
