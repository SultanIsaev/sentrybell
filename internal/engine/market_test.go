package engine

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"sentrybell/internal/rules"
)

type blockedMarketStore struct {
	*memoryStore
	entered chan struct{}
	release chan struct{}
	blocked bool // owned by the persistence worker
}

func (s *blockedMarketStore) Apply(ctx context.Context, change Change) ([]Alert, error) {
	if change.market && !s.blocked {
		s.blocked = true
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.memoryStore.Apply(ctx, change)
}

func TestIndependentShardsMatchWhilePersistenceIsBlocked(t *testing.T) {
	store := &blockedMarketStore{
		memoryStore: &memoryStore{rules: make(map[string]rules.Rule), states: make(map[string]*SymbolState)},
		entered:     make(chan struct{}), release: make(chan struct{}),
	}
	e, err := New(t.Context(), store, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	var release sync.Once
	defer release.Do(func() { close(store.release) })

	first, second := "ABC", "DEF"
	for i := 0; marketShardIndex(first) == marketShardIndex(second); i++ {
		second = fmt.Sprintf("DEF%d", i)
	}
	for _, symbol := range []string{first, second} {
		addTestRule(t, e, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`, symbol)
	}
	matched := make(chan struct{}, 2)
	e.now = func() time.Time {
		matched <- struct{}{}
		return time.Now()
	}
	if err := e.EnqueueMarket(t.Context(), observe(first, 1, 100)); err != nil {
		t.Fatal(err)
	}
	await(t, store.entered)
	await(t, matched)
	if err := e.EnqueueMarket(t.Context(), observe(second, 1, 100)); err != nil {
		t.Fatal(err)
	}
	await(t, matched)
	release.Do(func() { close(store.release) })
	e.Close()
	if len(store.alerts) != 2 || store.states[first].Sequence != 1 || store.states[second].Sequence != 1 {
		t.Fatalf("drain lost a shard result: %v %v", store.alerts, store.states)
	}
}

func TestShardQueueBoundsAndDeleteBarrierDrainsEarlierMarketTicks(t *testing.T) {
	e, repo := newTestEngine(t)
	id := addTestRule(t, e, `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`, "ABC")
	resume, err := e.pauseMarket(t.Context(), []string{"ABC"})
	if err != nil {
		t.Fatal(err)
	}
	var release sync.Once
	defer release.Do(resume)
	for i := range marketQueueSize {
		if err := e.EnqueueMarket(t.Context(), observe("ABC", float64(10+i%2), i)); err != nil {
			t.Fatalf("tick %d: %v", i, err)
		}
	}
	if err := e.EnqueueMarket(t.Context(), observe("ABC", 11, marketQueueSize)); !errors.Is(err, ErrBusy) {
		t.Fatalf("overflow returned %v", err)
	}
	release.Do(resume)
	if err := e.Delete(t.Context(), "alice", id); err != nil {
		t.Fatal(err)
	}
	if got := len(repo.alerts); got != marketQueueSize/2 {
		t.Fatalf("earlier accepted crossings: %d", got)
	}
	if err := e.ApplyMarket(t.Context(), observe("ABC", 11, marketQueueSize)); err != nil || len(repo.alerts) != marketQueueSize/2 {
		t.Fatalf("tick after delete was evaluated: alerts=%d error=%v", len(repo.alerts), err)
	}
}

func await(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for an engine milestone")
	}
}

type publishedAlerts chan Alert

func (p publishedAlerts) Publish(alerts []Alert) {
	for _, alert := range alerts {
		p <- alert
	}
}

func TestDeliveryFollowsConfirmedCommit(t *testing.T) {
	repo := &memoryStore{rules: make(map[string]rules.Rule), states: make(map[string]*SymbolState)}
	publisher := make(publishedAlerts, 2)
	e, err := New(t.Context(), repo, publisher, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	addTestRule(t, e, `{"left":{"price":{}},"op":"gt","right":{"value":10}}`, "EVAL:X")
	firing := []Tick{observe("EVAL:X", 11, 100)}
	repo.fail = errors.New("rollback")
	if err := e.ApplyEval(t.Context(), firing); !errors.Is(err, repo.fail) || len(publisher) != 0 {
		t.Fatalf("rollback published a notification: %v", err)
	}
	repo.fail = nil
	if err := e.ApplyEval(t.Context(), firing); err != nil {
		t.Fatal(err)
	}
	if len(publisher) != 1 || len(repo.alerts) != 1 || (<-publisher).ID != repo.alerts[0].ID {
		t.Fatal("committed alert was not published")
	}
}
