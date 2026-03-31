package swim

import (
	"reflect"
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

	if got, want := ids(q.ordered()), []string{"b", "a", "c"}; !reflect.DeepEqual(got, want) {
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
		t.Fatalf("queue = %+v", q.ordered())
	}
	if got := q.items["a"].sent; got != 0 {
		t.Fatalf("stale markSent counted against the new update: sent = %d", got)
	}
}
