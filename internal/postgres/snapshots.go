package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"sentrybell/internal/daily"
)

const maxDailySnapshots = 65536

// Snapshots are replaceable provider data. They use the general pool so
// cache I/O stays independent of the alert writer's session and transaction.
func (s *Store) ReadSnapshot(ctx context.Context, key [32]byte, now time.Time) (daily.Snapshot, error) {
	var snapshot daily.Snapshot
	err := s.pool.QueryRow(ctx, `
		SELECT body, fetched_at, expires_at, status FROM daily_snapshots
		WHERE cache_key = $1 AND expires_at > $2`, key[:], now).
		Scan(&snapshot.Response.Body, &snapshot.Response.FetchedAt, &snapshot.ExpiresAt, &snapshot.Status)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	return snapshot, err
}

func (s *Store) WriteSnapshot(ctx context.Context, key [32]byte, snapshot daily.Snapshot) error {
	body := snapshot.Response.Body
	if body == nil {
		body = []byte{}
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO daily_snapshots (cache_key, body, fetched_at, expires_at, status)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (cache_key) DO UPDATE SET
		    body = EXCLUDED.body, fetched_at = EXCLUDED.fetched_at,
		    expires_at = EXCLUDED.expires_at, status = EXCLUDED.status
		WHERE daily_snapshots.fetched_at <= EXCLUDED.fetched_at`,
		key[:], body, snapshot.Response.FetchedAt, snapshot.ExpiresAt, snapshot.Status)
	return err
}

func (s *Store) PruneSnapshots(ctx context.Context, now time.Time) error {
	_, err := s.pool.Exec(ctx, `
		DELETE FROM daily_snapshots AS snapshot
		USING (
		    SELECT cache_key, expires_at FROM daily_snapshots WHERE expires_at <= $1
		    UNION
		    (SELECT cache_key, expires_at FROM daily_snapshots
		     ORDER BY expires_at DESC, cache_key DESC OFFSET $2)
		) AS expired
		WHERE snapshot.cache_key = expired.cache_key AND snapshot.expires_at = expired.expires_at`,
		now, maxDailySnapshots)
	return err
}
