package tapsock

import (
	"sync"

	"github.com/bmcreations/gh-run-tap/internal/event"
)

// item is one queued unsolicited line: an event, or an expiry when ev is
// nil.
type item struct {
	ev      *event.Event
	expired string
}

// queue is a connection's bounded outbox. push never blocks: past the cap
// it drops the oldest item and counts it, and the writer sends one gap line
// with the count before the items that remain.
type queue struct {
	mu      sync.Mutex
	items   []item
	dropped int
	closed  bool
	ready   chan struct{} // holds one token while items or dropped are pending
	cap     int
}

func newQueue(n int) *queue {
	return &queue{cap: n, ready: make(chan struct{}, 1)}
}

func (q *queue) push(it item) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	if len(q.items) >= q.cap {
		q.items[0] = item{}
		q.items = q.items[1:]
		q.dropped++
	}
	q.items = append(q.items, it)
	q.mu.Unlock()
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

// take returns everything pending and how many items were dropped before
// them, and resets both.
func (q *queue) take() ([]item, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	items, dropped := q.items, q.dropped
	q.items, q.dropped = nil, 0
	return items, dropped
}

func (q *queue) close() {
	q.mu.Lock()
	q.closed = true
	q.items = nil
	q.mu.Unlock()
}
