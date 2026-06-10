package loop

import (
	"errors"
	"sync"
	"sync/atomic"
)

type RunMode int

const (
	Default RunMode = iota
	Once
	NoWait
)

type Phase int

const (
	PhaseTimers = iota
	PhasePending
	PhaseIdle
	PhasePoll
	PhaseCheck
	PhaseClose
)

type Handle interface {
	Start() error
	Stop() error
	Close() error
	Active() bool
}

type Loop struct {
	stopFlag   atomic.Bool
	mu         sync.Mutex
	handles    []Handle
	pendingCbs []func()
	phase      Phase
}

var errInvalidMode = errors.New("loop: invalid run mode")

func New() *Loop {
	return &Loop{}
}

func (l *Loop) QueueCb(fn func()) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.pendingCbs = append(l.pendingCbs, fn)
}

func (l *Loop) AddHandle(h Handle) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.handles = append(l.handles, h)
}

func (l *Loop) Stop() {
	l.stopFlag.Store(true)
}

func (l *Loop) Run(mode RunMode) error {
	l.stopFlag.Store(false)

	switch mode {
	case Default:
		for !l.stopFlag.Load() && l.hasActiveHandles() {
			l.tick()
		}
	case Once:
		l.tick()
	case NoWait:
		if l.hasActiveHandles() {
			l.tick()
		}
	default:
		return errInvalidMode
	}
	return nil
}

func (l *Loop) tick() {
	phases := []Phase{
		PhaseTimers,
		PhasePending,
		PhaseIdle,
		PhasePoll,
		PhaseCheck,
		PhaseClose,
	}

	for _, p := range phases {
		l.phase = p
		l.runPhase(p)
	}
}

func (l *Loop) runPhase(p Phase) {
	switch p {
	case PhasePending:
		l.mu.Lock()
		cbs := l.pendingCbs
		l.pendingCbs = nil
		l.mu.Unlock()

		for _, cb := range cbs {
			cb()
		}

	case PhaseClose:
		l.mu.Lock()
		active := make([]Handle, 0, len(l.handles))
		closing := make([]Handle, 0)

		for _, h := range l.handles {
			if h.Active() {
				active = append(active, h)
			} else {
				closing = append(closing, h)
			}
		}
		l.handles = active
		l.mu.Unlock()

		for _, h := range closing {
			h.Close()
		}

	// TODO: PhaseTimers, PhaseIdle, PhasePoll, PhaseCheck
	default:
	}
}

func (l *Loop) hasActiveHandles() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, h := range l.handles {
		if h.Active() {
			return true
		}
	}
	return false
}
