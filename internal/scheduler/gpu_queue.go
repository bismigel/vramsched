package scheduler

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bismigel/vramsched/internal/manager"
)

// gpuAdmissionQueue serializes admission per GPU (or GPU group) key. Waiters
// are served in priority order: interactive first, then warm, then higher
// priority tier, then FIFO.
type gpuAdmissionQueue struct {
	mu   sync.Mutex
	keys map[string]*gpuKeyState
	seq  atomic.Uint64
}

type gpuKeyState struct {
	held    bool
	waiters []*gpuWaiter
}

type gpuWaiter struct {
	priority manager.Priority
	warm     bool
	seq      uint64
	arrival  time.Time
	ready    chan struct{}
	granted  bool
}

func newGPUAdmissionQueue() *gpuAdmissionQueue {
	return &gpuAdmissionQueue{keys: make(map[string]*gpuKeyState)}
}

func (q *gpuAdmissionQueue) acquire(ctx context.Context, keys []string, pri manager.Priority, warm bool) (func(), error) {
	if len(keys) == 0 {
		return func() {}, nil
	}
	// Deduplicate and sort keys so multi-GPU requests always acquire in a
	// consistent order (deadlock freedom).
	uniq := make([]string, 0, len(keys))
	seen := make(map[string]bool, len(keys))
	for _, k := range keys {
		if !seen[k] {
			seen[k] = true
			uniq = append(uniq, k)
		}
	}
	sort.Strings(uniq)

	releases := make([]func(), 0, len(uniq))
	for _, k := range uniq {
		rel, err := q.acquireKey(ctx, k, pri, warm)
		if err != nil {
			for i := len(releases) - 1; i >= 0; i-- {
				releases[i]()
			}
			return nil, err
		}
		releases = append(releases, rel)
	}
	return func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}, nil
}

func (q *gpuAdmissionQueue) acquireKey(ctx context.Context, key string, pri manager.Priority, warm bool) (func(), error) {
	q.mu.Lock()
	st := q.keys[key]
	if st == nil {
		st = &gpuKeyState{}
		q.keys[key] = st
	}
	if !st.held && len(st.waiters) == 0 {
		st.held = true
		q.mu.Unlock()
		return func() { q.releaseKey(key) }, nil
	}
	w := &gpuWaiter{
		priority: pri,
		warm:     warm,
		seq:      q.seq.Add(1),
		arrival:  time.Now(),
		ready:    make(chan struct{}),
	}
	st.waiters = append(st.waiters, w)
	st.sortWaiters()
	q.mu.Unlock()

	select {
	case <-w.ready:
		return func() { q.releaseKey(key) }, nil
	case <-ctx.Done():
		q.mu.Lock()
		if w.granted {
			// Ownership was transferred concurrently with cancellation.
			q.mu.Unlock()
			q.releaseKey(key)
			return nil, ctx.Err()
		}
		st.remove(w)
		q.mu.Unlock()
		return nil, ctx.Err()
	}
}

func (q *gpuAdmissionQueue) releaseKey(key string) {
	q.mu.Lock()
	st := q.keys[key]
	if st == nil {
		q.mu.Unlock()
		return
	}
	if len(st.waiters) > 0 {
		w := st.waiters[0]
		st.waiters = st.waiters[1:]
		w.granted = true
		close(w.ready)
		// st.held remains true; ownership transfers directly to w.
	} else {
		st.held = false
	}
	q.mu.Unlock()
}

func (s *gpuKeyState) sortWaiters() {
	sort.SliceStable(s.waiters, func(i, j int) bool {
		a, b := s.waiters[i], s.waiters[j]
		ai := a.priority == manager.PriorityInteractive
		bi := b.priority == manager.PriorityInteractive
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
	})
}

func (s *gpuKeyState) remove(target *gpuWaiter) {
	for i, w := range s.waiters {
		if w == target {
			s.waiters = append(s.waiters[:i], s.waiters[i+1:]...)
			return
		}
	}
}
