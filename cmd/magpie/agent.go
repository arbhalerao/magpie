package main

import (
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/arbhalerao/magpie/swim"
	"github.com/arbhalerao/magpie/transport"
)

const (
	statusUp      = "up"
	statusCrashed = "crashed"
	statusLeaving = "leaving"
	statusLeft    = "left"
)

var (
	errUp   = errors.New("node is already running")
	errDown = errors.New("node is down, start it first")
	errBusy = errors.New("node is still leaving, try again in a moment")
)

type agent struct {
	log    *slog.Logger
	cfg    swim.Config
	seeds  []string
	self   string
	chaos  bool
	listen func() (transport.Transport, error)
	events *eventLog

	mu     sync.Mutex
	node   *swim.Node
	faults *transport.Faulty
	done   chan struct{}
	status string
}

func (a *agent) start() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.node != nil {
		return errUp
	}
	if a.status == statusLeaving {
		return errBusy
	}

	tr, err := a.listen()
	if err != nil {
		return err
	}
	a.faults = nil
	if a.chaos {
		a.faults = transport.NewFaulty(tr)
		tr = a.faults
	}

	a.node = swim.New(a.cfg, tr)
	a.node.Start()
	a.done = make(chan struct{})
	a.status = statusUp
	a.events.note("start", a.cfg.ID, 0)
	a.log.Info("started", "addr", tr.LocalAddr())

	go a.pump(a.node, a.done)
	if len(a.seeds) > 0 {
		go joinLoop(a.log, a.node, a.seeds, a.self, a.done)
	}
	return nil
}

func (a *agent) pump(node *swim.Node, done chan struct{}) {
	for {
		select {
		case <-done:
			return
		case e := <-node.Events():
			a.events.add(e)
			a.log.Info(e.Event.String(), "member", e.Member.ID, "incarnation", e.Member.Incarnation, "addr", e.Member.Addr)
		}
	}
}

func (a *agent) take(status string) (*swim.Node, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.node == nil {
		return nil, errDown
	}
	node := a.node
	close(a.done)
	a.node, a.faults, a.status = nil, nil, status
	return node, nil
}

func (a *agent) crash() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.node == nil {
		return errDown
	}
	close(a.done)
	a.node.Stop()
	a.node, a.faults, a.status = nil, nil, statusCrashed
	a.events.note("crash", a.cfg.ID, 0)
	a.log.Info("crashed")
	return nil
}

func (a *agent) leave(timeout time.Duration) error {
	node, err := a.take(statusLeaving)
	if err != nil {
		return err
	}
	node.Leave(timeout)
	a.mu.Lock()
	a.status = statusLeft
	a.mu.Unlock()
	a.events.note("leave", a.cfg.ID, 0)
	a.log.Info("left")
	return nil
}

func (a *agent) current() (*swim.Node, *transport.Faulty, string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.node, a.faults, a.status
}
