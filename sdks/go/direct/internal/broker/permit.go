package broker

import "sync"

// PushPermits is shared by every broker registered by one Runtime.
type PushPermits struct {
	mu       sync.Mutex
	capacity int
	used     int
	waiting  []*assignment
}

func NewPushPermits(workers int) *PushPermits {
	return &PushPermits{capacity: max(1, workers-1)}
}

func (p *PushPermits) forgetLocked(a *assignment) {
	for i, waiter := range p.waiting {
		if waiter == a {
			p.waiting = append(p.waiting[:i], p.waiting[i+1:]...)
			return
		}
	}
}

func (p *PushPermits) forget(a *assignment) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.forgetLocked(a)
}

func (p *PushPermits) try(a *assignment) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.forgetLocked(a)
	if p.used < p.capacity {
		p.used++
		return true
	}
	p.waiting = append(p.waiting, a)
	return false
}

func (p *PushPermits) release() {
	p.mu.Lock()
	p.used--
	var next *assignment
	if len(p.waiting) != 0 {
		next = p.waiting[0]
		p.waiting = p.waiting[1:]
	}
	p.mu.Unlock()
	if next != nil {
		next.b.signal(next.scope)
	}
}
