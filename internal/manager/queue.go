package manager

import (
	"context"
	"sort"
	"strings"
	"time"
)

// Priority is the scheduling priority tier for a request.
type Priority int

const (
	PriorityBatch       Priority = 20
	PriorityAPI         Priority = 60
	PriorityInteractive Priority = 100
)

// ParsePriority maps X-GPU-Priority values to a Priority, defaulting invalid or
// empty values to PriorityAPI.
func ParsePriority(raw string) Priority {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "interactive":
		return PriorityInteractive
	case "batch":
		return PriorityBatch
	case "api", "":
		return PriorityAPI
	default:
		return PriorityAPI
	}
}

func (p Priority) String() string {
	switch p {
	case PriorityInteractive:
		return "interactive"
	case PriorityBatch:
		return "batch"
	default:
		return "api"
	}
}

type waitResult struct {
	endpoint string
	err      error
}

type waiter struct {
	ctx      context.Context
	priority Priority
	seq      uint64
	arrival  time.Time
	warm     bool
	result   chan waitResult
	granted  bool
	canceled bool
}

type waiterQueue struct {
	items []*waiter
}

func (q *waiterQueue) len() int { return len(q.items) }

func (q *waiterQueue) add(w *waiter) {
	q.items = append(q.items, w)
	q.sort()
}

// sort orders pending waiters by:
//  1. interactive human requests first,
//  2. requests targeting an already-Active model (warm affinity),
//  3. priority tier (higher first), then FIFO arrival/sequence.
func (q *waiterQueue) sort() {
	sort.SliceStable(q.items, func(i, j int) bool {
		return waiterLess(q.items[i], q.items[j])
	})
}

func waiterLess(a, b *waiter) bool {
	ai := a.priority == PriorityInteractive
	bi := b.priority == PriorityInteractive
	if ai != bi {
		return ai
	}
	if a.warm != b.warm {
		return a.warm
	}
	if a.priority != b.priority {
		return a.priority > b.priority
	}
	if !a.arrival.Equal(b.arrival) {
		return a.arrival.Before(b.arrival)
	}
	return a.seq < b.seq
}

func (q *waiterQueue) remove(target *waiter) {
	for i, w := range q.items {
		if w == target {
			q.items = append(q.items[:i], q.items[i+1:]...)
			return
		}
	}
}

func (q *waiterQueue) purgeCanceled() {
	if len(q.items) == 0 {
		return
	}
	kept := q.items[:0]
	for _, w := range q.items {
		if w.canceled || w.granted || w.ctx.Err() != nil {
			w.canceled = true
			continue
		}
		kept = append(kept, w)
	}
	q.items = kept
}
