package tapsock

import (
	"testing"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// Check 11 at the queue: past 256 items the oldest are dropped and counted,
// so the writer sends one gap line before the items that remain.
func TestQueueDropsOldest(t *testing.T) {
	q := newQueue(QueueCap)
	const sent = QueueCap + 44
	for i := 1; i <= sent; i++ {
		q.push(item{ev: &event.Event{RunID: int64(i)}})
	}
	items, dropped := q.take()
	if len(items) != QueueCap || dropped != 44 {
		t.Fatalf("kept %d, dropped %d", len(items), dropped)
	}
	if items[0].ev.RunID != 45 || items[len(items)-1].ev.RunID != sent {
		t.Fatalf("kept runs %d..%d, want the newest", items[0].ev.RunID, items[len(items)-1].ev.RunID)
	}
	if items, dropped := q.take(); len(items) != 0 || dropped != 0 {
		t.Fatalf("take did not reset: %d, %d", len(items), dropped)
	}
	q.close()
	q.push(item{ev: &event.Event{}})
	if items, _ := q.take(); len(items) != 0 {
		t.Fatal("push after close kept an item")
	}
}

func TestQueuePushNeverBlocks(t *testing.T) {
	q := newQueue(2)
	for i := 0; i < 10000; i++ {
		q.push(item{expired: "s1"})
	}
	if _, dropped := q.take(); dropped != 9998 {
		t.Fatalf("dropped %d", dropped)
	}
}
