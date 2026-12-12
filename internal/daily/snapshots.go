package daily

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"golang.org/x/sync/singleflight"

	"sentrybell/internal/twelvedata"
)

type SnapshotStore interface {
	ReadSnapshot(ctx context.Context, key [32]byte, now time.Time) (Snapshot, error)
	WriteSnapshot(ctx context.Context, key [32]byte, snapshot Snapshot) error
	PruneSnapshots(ctx context.Context, now time.Time) error
}

type Snapshot struct {
	Response  twelvedata.Response
	ExpiresAt time.Time
	Status    int
}

// Snapshots shares daily data across rule refresh, backtests and restarts.
// The provider still owns request admission and the process-wide REST budget.
type Snapshots struct {
	rest  REST
	store SnapshotStore
	now   func() time.Time
	calls singleflight.Group
}

func NewSnapshots(rest REST, store SnapshotStore) *Snapshots {
	return &Snapshots{rest: rest, store: store, now: time.Now}
}

func (s *Snapshots) Get(ctx context.Context, endpoint string, params url.Values, ttl time.Duration) (twelvedata.Response, error) {
	// Exchange state changes during the day and is cheap to share in RAM.
	if ttl < time.Minute {
		return s.rest.Get(ctx, endpoint, params, ttl)
	}
	request := endpoint + "?" + params.Encode()
	key := sha256.Sum256([]byte(request))
	done := s.calls.DoChan(request, func() (any, error) {
		now := s.now()
		snapshot, err := s.store.ReadSnapshot(ctx, key, now)
		if err != nil {
			return nil, err
		}
		if !snapshot.ExpiresAt.IsZero() {
			return snapshot, nil
		}
		response, err := s.rest.Get(ctx, endpoint, params, 0)
		snapshot = Snapshot{Response: response}
		var unavailable twelvedata.ResponseError
		switch {
		case errors.As(err, &unavailable) && unavailable.Code == http.StatusNotFound:
			snapshot.Status = unavailable.Code
			snapshot.Response.FetchedAt = now
			ttl = 20 * time.Minute
		case err != nil:
			return nil, err
		case endpoint == "time_series" && params.Has("end_date") && !containsClose(response.Body, params.Get("end_date")):
			// A recently closed candle may arrive late. Keep the last
			// available candle, but check for the new row again soon.
			ttl = 20 * time.Minute
		}
		snapshot.ExpiresAt = snapshot.Response.FetchedAt.Add(ttl)
		if err := s.store.WriteSnapshot(ctx, key, snapshot); err != nil {
			return nil, err
		}
		return snapshot, nil
	})
	select {
	case <-ctx.Done():
		return twelvedata.Response{}, ctx.Err()
	case result := <-done:
		if result.Err != nil {
			return twelvedata.Response{}, result.Err
		}
		snapshot := result.Val.(Snapshot)
		if snapshot.Status != 0 {
			return twelvedata.Response{}, twelvedata.ResponseError{Code: snapshot.Status}
		}
		return snapshot.Response, nil
	}
}

func containsClose(body []byte, date string) bool {
	var data struct {
		Values []struct {
			Date  string          `json:"datetime"`
			Close json.RawMessage `json:"close"`
		} `json:"values"`
	}
	if json.Unmarshal(body, &data) != nil {
		return false
	}
	for _, row := range data.Values {
		if row.Date == date {
			_, ok := number(row.Close)
			return ok
		}
	}
	return false
}
