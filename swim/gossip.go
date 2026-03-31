package swim

import (
	"sort"
	"sync"
)

type queued struct {
	u     Update
	sent  int
	order uint64
}

type queue struct {
	mu    sync.Mutex
	items map[string]*queued
	count uint64
}

func newQueue() *queue {
	return &queue{items: map[string]*queued{}}
}

func (q *queue) push(u Update) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.count++
	q.items[u.ID] = &queued{u: u, order: q.count}
}

func (q *queue) ordered() []Update {
	q.mu.Lock()
	defer q.mu.Unlock()
	items := make([]*queued, 0, len(q.items))
	for _, it := range q.items {
		items = append(items, it)
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].sent != items[j].sent {
			return items[i].sent < items[j].sent
		}
		return items[i].order > items[j].order
	})
	out := make([]Update, len(items))
	for i, it := range items {
		out[i] = it.u
	}
	return out
}

func (q *queue) markSent(us []Update, limit int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, u := range us {
		it, ok := q.items[u.ID]
		if !ok || it.u != u {
			continue
		}
		it.sent++
		if it.sent >= limit {
			delete(q.items, u.ID)
		}
	}
}

func (q *queue) has(u Update) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	it, ok := q.items[u.ID]
	return ok && it.u == u
}

func (q *queue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}
