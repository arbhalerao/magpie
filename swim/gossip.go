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
	mu      sync.Mutex
	items   map[string]*queued
	buckets [][]*queued
	count   uint64
}

func newQueue() *queue {
	return &queue{items: map[string]*queued{}}
}

func (q *queue) insert(it *queued) {
	for len(q.buckets) <= it.sent {
		q.buckets = append(q.buckets, nil)
	}
	b := q.buckets[it.sent]
	i := sort.Search(len(b), func(i int) bool { return b[i].order < it.order })
	b = append(b, nil)
	copy(b[i+1:], b[i:])
	b[i] = it
	q.buckets[it.sent] = b
}

func (q *queue) remove(it *queued) {
	b := q.buckets[it.sent]
	i := sort.Search(len(b), func(i int) bool { return b[i].order <= it.order })
	if i < len(b) && b[i] == it {
		q.buckets[it.sent] = append(b[:i], b[i+1:]...)
	}
}

func (q *queue) push(u Update) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if old, ok := q.items[u.ID]; ok {
		q.remove(old)
	}
	q.count++
	it := &queued{u: u, order: q.count}
	q.items[u.ID] = it
	q.insert(it)
}

func (q *queue) ordered(max int) []Update {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := make([]Update, 0, min(max, len(q.items)))
	for _, b := range q.buckets {
		for _, it := range b {
			if len(out) == max {
				return out
			}
			out = append(out, it.u)
		}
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
		q.remove(it)
		it.sent++
		if it.sent >= limit {
			delete(q.items, u.ID)
			continue
		}
		q.insert(it)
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
