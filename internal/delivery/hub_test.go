package delivery

import (
	"testing"

	"sentrybell/internal/engine"
)

func TestSlowClientDoesNotBlockAnotherUserOrDurablePublisher(t *testing.T) {
	hub := New()
	defer hub.close()
	slow := hub.subscribe("alice")
	fast := hub.subscribe("bob")
	if slow == nil || fast == nil {
		t.Fatal("could not register test clients")
	}
	for i := 0; i < clientCapacity+4; i++ {
		hub.dispatch(engine.Alert{User: "alice", ID: "alice-only"})
	}
	hub.dispatch(engine.Alert{User: "bob", ID: "bob-only"})
	if len(slow) != clientCapacity || hub.Stats().SlowDrops != 4 {
		t.Fatalf("slow client queue or counters incorrect: %+v", hub.Stats())
	}
	if len(fast) != 1 || (<-fast).ID != "bob-only" {
		t.Fatal("other user saw the wrong events")
	}

	// A paused dispatcher can hold one maximum-size commit. Publishing the
	// next alerts is still nonblocking when the queue is full.
	hub.Publish(make([]engine.Alert, engine.MaxAlertsPerCommit))
	if stats := hub.Stats(); stats.Queued != engine.MaxAlertsPerCommit || stats.DispatchDrops != 0 {
		t.Fatalf("dispatcher cannot hold one maximum-size commit: %+v", stats)
	}
	hub.Publish(make([]engine.Alert, 3))
	if stats := hub.Stats(); stats.Queued != dispatchCapacity || stats.DispatchDrops != 3 {
		t.Fatalf("dispatcher queue or counters incorrect: %+v", stats)
	}
}
