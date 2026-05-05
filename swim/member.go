package swim

import "time"

type State uint8

const (
	Alive State = iota
	Suspect
	Dead
	Left
)

func (s State) String() string {
	switch s {
	case Alive:
		return "alive"
	case Suspect:
		return "suspect"
	case Dead:
		return "dead"
	case Left:
		return "left"
	}
	return "unknown"
}

type Member struct {
	ID          string
	Addr        string
	State       State
	Incarnation uint64
	ChangedAt   time.Time
}

type Update struct {
	ID          string
	Addr        string
	State       State
	Incarnation uint64
}

type Event uint8

const (
	EventNone Event = iota
	EventJoin
	EventUpdate
	EventSuspect
	EventRecover
	EventDead
	EventLeave
	EventRefute
	EventRemove
)

func (e Event) String() string {
	switch e {
	case EventNone:
		return "none"
	case EventJoin:
		return "join"
	case EventUpdate:
		return "update"
	case EventSuspect:
		return "suspect"
	case EventRecover:
		return "recover"
	case EventDead:
		return "dead"
	case EventLeave:
		return "leave"
	case EventRefute:
		return "refute"
	case EventRemove:
		return "remove"
	}
	return "unknown"
}

func accepts(m Member, u Update) bool {
	switch u.State {
	case Alive:
		return u.Incarnation > m.Incarnation
	case Suspect:
		switch m.State {
		case Alive:
			return u.Incarnation >= m.Incarnation
		case Suspect:
			return u.Incarnation > m.Incarnation
		}
	case Dead:
		return (m.State == Alive || m.State == Suspect) && u.Incarnation >= m.Incarnation
	case Left:
		return m.State != Left && u.Incarnation >= m.Incarnation
	}
	return false
}

func transition(from, to State) Event {
	switch to {
	case Alive:
		switch from {
		case Alive:
			return EventUpdate
		case Left:
			return EventJoin
		}
		return EventRecover
	case Suspect:
		return EventSuspect
	case Dead:
		return EventDead
	case Left:
		return EventLeave
	}
	return EventNone
}
