package swim

import (
	"fmt"
	"math/rand/v2"
	"reflect"
	"sort"
	"testing"
)

func ids(us []Update) []string {
	out := make([]string, len(us))
	for i, u := range us {
		out[i] = u.ID
	}
	return out
}

func TestQueueLeastSentFirstThenNewest(t *testing.T) {
	q := newQueue()
	q.push(Update{ID: "a"})
	q.push(Update{ID: "b"})
	q.push(Update{ID: "c"})
	q.markSent([]Update{{ID: "c"}}, 10)

	if got, want := ids(q.ordered(10)), []string{"b", "a", "c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestQueueDropsAfterLimit(t *testing.T) {
	q := newQueue()
	u := Update{ID: "a", State: Suspect, Incarnation: 2}
	q.push(u)
	for range 2 {
		q.markSent([]Update{u}, 3)
	}
	if !q.has(u) {
		t.Fatal("dropped before the limit")
	}
	q.markSent([]Update{u}, 3)
	if q.has(u) || q.len() != 0 {
		t.Fatal("still queued after the limit")
	}
}

func TestQueueNewerUpdateReplacesOlder(t *testing.T) {
	q := newQueue()
	old := Update{ID: "a", State: Suspect, Incarnation: 2}
	q.push(old)
	q.markSent([]Update{old}, 5)

	fresh := Update{ID: "a", State: Alive, Incarnation: 3}
	q.push(fresh)
	q.markSent([]Update{old}, 5)

	if q.len() != 1 || !q.has(fresh) {
		t.Fatalf("queue = %+v", q.ordered(10))
	}
	if got := q.items["a"].sent; got != 0 {
		t.Fatalf("stale markSent counted against the new update: sent = %d", got)
	}
}

func TestQueueOrderedStopsAtMax(t *testing.T) {
	q := newQueue()
	for _, id := range []string{"a", "b", "c", "d"} {
		q.push(Update{ID: id})
	}
	if got, want := ids(q.ordered(2)), []string{"d", "c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestQueueMatchesFullSort(t *testing.T) {
	q := newQueue()
	rng := rand.New(rand.NewPCG(7, 7))
	type ref struct {
		u     Update
		sent  int
		order int
	}
	model := map[string]*ref{}
	order := 0
	const limit = 5

	for range 5000 {
		id := fmt.Sprintf("m%d", rng.IntN(40))
		if rng.IntN(3) == 0 {
			u := Update{ID: id, Incarnation: uint64(rng.IntN(1000))}
			q.push(u)
			order++
			model[id] = &ref{u: u, order: order}
			continue
		}
		batch := q.ordered(1 + rng.IntN(8))
		q.markSent(batch, limit)
		for _, u := range batch {
			r := model[u.ID]
			r.sent++
			if r.sent >= limit {
				delete(model, u.ID)
			}
		}

		var want []*ref
		for _, r := range model {
			want = append(want, r)
		}
		sort.Slice(want, func(i, j int) bool {
			if want[i].sent != want[j].sent {
				return want[i].sent < want[j].sent
			}
			return want[i].order > want[j].order
		})
		got := q.ordered(1000)
		if len(got) != len(want) {
			t.Fatalf("queue has %d updates, model has %d", len(got), len(want))
		}
		for i := range got {
			if got[i] != want[i].u {
				t.Fatalf("position %d: got %+v, want %+v", i, got[i], want[i].u)
			}
		}
	}
}
