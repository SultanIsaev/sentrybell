package postgres

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"sentrybell/internal/engine"
	"sentrybell/internal/rules"
)

const (
	maxHistoryRows = 10000
	poolSize       = 12 // One connection is reserved for the durable writer.
)

//go:embed schema.sql
var schema string

type Store struct {
	pool  *pgxpool.Pool
	owner *pgxpool.Conn
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid SENTRYBELL_DATABASE_URL")
	}
	cfg.MaxConns = poolSize
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	owner, err := pool.Acquire(ctx)
	if err != nil {
		pool.Close()
		return nil, err
	}
	store := &Store{pool: pool, owner: owner}
	var locked bool
	// An independent process must not commit evaluations against the same
	// checkpoints. Keep the session lock until shutdown.
	if err := owner.QueryRow(ctx, "SELECT pg_try_advisory_lock(76391728019554845)").Scan(&locked); err != nil {
		store.Close()
		return nil, err
	}
	if !locked {
		store.Close()
		return nil, errors.New("another SentryBell engine owns this database")
	}
	if _, err := owner.Exec(ctx, schema); err != nil {
		store.Close()
		return nil, fmt.Errorf("initialize schema: %w", err)
	}
	return store, nil
}

func (s *Store) Close() {
	s.owner.Release()
	s.pool.Close()
}

func (s *Store) Load(ctx context.Context) ([]rules.Rule, map[string]*engine.SymbolState, error) {
	ruleRows, err := s.owner.Query(ctx, "SELECT id, user_id, definition, created_at, crossing_start FROM rules ORDER BY id")
	if err != nil {
		return nil, nil, err
	}
	compiled, err := pgx.CollectRows(ruleRows, func(row pgx.CollectableRow) (rules.Rule, error) {
		var def rules.Definition
		var id, user string
		var createdAt time.Time
		var crossingStart map[string]int64
		if err := row.Scan(&id, &user, &def, &createdAt, &crossingStart); err != nil {
			return rules.Rule{}, err
		}
		rule, err := rules.Compile(def)
		rule.ID, rule.User, rule.CreatedAt, rule.CrossingStart = id, user, createdAt.UTC(), crossingStart
		return rule, err
	})
	if err != nil {
		return nil, nil, fmt.Errorf("restore rules: %w", err)
	}
	stateRows, err := s.owner.Query(ctx, "SELECT symbol, state FROM symbol_checkpoints")
	if err != nil {
		return nil, nil, err
	}
	defer stateRows.Close()
	states := make(map[string]*engine.SymbolState)
	for stateRows.Next() {
		var symbol string
		var state engine.SymbolState
		if err := stateRows.Scan(&symbol, &state); err != nil {
			return nil, nil, err
		}
		states[symbol] = &state
	}
	return compiled, states, stateRows.Err()
}

func (s *Store) Apply(ctx context.Context, change engine.Change) ([]engine.Alert, error) {
	// All writes use the connection holding the advisory lock. If that
	// connection dies, this process can no longer write.
	tx, err := s.owner.Begin(ctx)
	if err != nil {
		if s.owner.Conn().IsClosed() {
			return nil, errors.Join(engine.ErrCommitUnknown, err)
		}
		return nil, err
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	var batch pgx.Batch
	if rule := change.Create; rule != nil {
		batch.Queue("INSERT INTO rules (id, user_id, definition, created_at, crossing_start) VALUES ($1, $2, $3, $4, $5)", rule.ID, rule.User, rule.Definition, rule.CreatedAt, rule.CrossingStart)
	}
	if rule := change.Delete; rule != nil {
		batch.Queue("DELETE FROM rules WHERE user_id = $1 AND id = $2", rule.User, rule.ID)
	}
	for symbol, state := range change.States {
		if state == nil {
			batch.Queue("DELETE FROM symbol_checkpoints WHERE symbol = $1", symbol)
		} else {
			batch.Queue(`INSERT INTO symbol_checkpoints (symbol, state) VALUES ($1, $2)
				ON CONFLICT (symbol) DO UPDATE SET state = EXCLUDED.state`, symbol, state)
		}
	}
	if batch.Len() > 0 {
		if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
			return nil, fmt.Errorf("write rule and symbol checkpoints: %w", err)
		}
	}

	if len(change.Alerts) > 0 {
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"alerts"},
			[]string{"alert_id", "rule_id", "user_id", "symbol", "event_seq", "triggered_at", "detected_at", "values_at_firing"},
			pgx.CopyFromSlice(len(change.Alerts), func(i int) ([]any, error) {
				a := change.Alerts[i]
				return []any{a.ID, a.RuleID, a.User, a.Symbol, a.Sequence, a.TriggeredAt.Format(time.RFC3339Nano), a.DetectedAt, a.Values}, nil
			}))
		if err != nil {
			return nil, fmt.Errorf("write alerts: %w", err)
		}
	}

	alerts := change.Alerts
	if news := change.News; news != nil {
		// The alert is its own durable deduplication record. RETURNING
		// reports only fresh inserts, so a replay cannot publish a duplicate.
		rows, err := tx.Query(ctx, `INSERT INTO alerts
		    (alert_id, rule_id, user_id, symbol, triggered_at, detected_at, values_at_firing, news_item_id)
		    SELECT rule_id || '/news/' || length($1::text)::text || ':' || $1 || '/' || $2, rule_id, user_id, $1, $3, $4, $5, $2
		    FROM unnest($6::text[], $7::text[]) AS targets(rule_id, user_id)
		    ON CONFLICT (rule_id, symbol, news_item_id) WHERE news_item_id IS NOT NULL DO NOTHING
		    RETURNING alert_id, rule_id, user_id`,
			news.Symbol, news.ItemID, news.TriggeredAt.Format(time.RFC3339Nano), news.DetectedAt, news.Values, news.RuleIDs, news.UserIDs)
		if err != nil {
			return nil, fmt.Errorf("write news alerts: %w", err)
		}
		inserted, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (engine.Alert, error) {
			alert := engine.Alert{Symbol: news.Symbol, TriggeredAt: news.TriggeredAt, DetectedAt: news.DetectedAt, Values: news.Values}
			err := row.Scan(&alert.ID, &alert.RuleID, &alert.User)
			return alert, err
		})
		if err != nil {
			return nil, fmt.Errorf("read new news alerts: %w", err)
		}
		alerts = append(alerts, inserted...)
	}

	if err := tx.Commit(ctx); err != nil {
		if errors.Is(err, pgx.ErrTxCommitRollback) {
			return nil, err
		}
		return nil, errors.Join(engine.ErrCommitUnknown, err)
	}
	return alerts, nil
}

func (s *Store) ListAlerts(ctx context.Context, user string, since *time.Time) ([]engine.Alert, error) {
	if since != nil && since.Nanosecond()%1000 != 0 {
		// PostgreSQL stores microseconds. Round up to keep the fine-grained
		// API lower bound inclusive.
		cutoff := since.Truncate(time.Microsecond).Add(time.Microsecond)
		since = &cutoff
	}
	rows, err := s.pool.Query(ctx, `SELECT alert_id, rule_id, symbol, triggered_at, detected_at, values_at_firing
		FROM alerts WHERE user_id = $1 AND detected_at >= COALESCE($2::timestamptz, '-infinity'::timestamptz)
		ORDER BY detected_at, ord LIMIT $3`, user, since, maxHistoryRows+1)
	if err != nil {
		return nil, err
	}
	alerts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (engine.Alert, error) {
		var a engine.Alert
		var triggered string
		var values json.RawMessage
		if err := row.Scan(&a.ID, &a.RuleID, &a.Symbol, &triggered, &a.DetectedAt, &values); err != nil {
			return engine.Alert{}, err
		}
		a.Values, a.DetectedAt = values, a.DetectedAt.UTC()
		triggeredAt, err := time.Parse(time.RFC3339Nano, triggered)
		a.TriggeredAt = triggeredAt
		return a, err
	})
	if len(alerts) > maxHistoryRows {
		return nil, engine.ErrHistoryWindow
	}
	return alerts, err
}
