package policy

import (
	"sync"

	"golang.org/x/time/rate"
)

// Bandwidth holds the user limiters shared by all dispatch paths of one instance.
type Bandwidth struct {
	mu       sync.RWMutex
	limiters map[string]*rate.Limiter
}

func (m *Bandwidth) SetUserLimit(email string, bytesPerSec int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if bytesPerSec <= 0 {
		delete(m.limiters, email)
		return
	}
	if lim, ok := m.limiters[email]; ok {
		lim.SetLimit(rate.Limit(bytesPerSec))
		lim.SetBurst(int(bytesPerSec))
		return
	}
	if m.limiters == nil {
		m.limiters = make(map[string]*rate.Limiter)
	}
	m.limiters[email] = rate.NewLimiter(rate.Limit(bytesPerSec), int(bytesPerSec))
}

func (m *Bandwidth) SetUserLimiter(email string, limiter *rate.Limiter) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limiter == nil {
		delete(m.limiters, email)
		return
	}
	if m.limiters == nil {
		m.limiters = make(map[string]*rate.Limiter)
	}
	m.limiters[email] = limiter
}

func (m *Bandwidth) GetUserLimiter(email string) *rate.Limiter {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.limiters[email]
}

func (m *Bandwidth) Reset() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.limiters = make(map[string]*rate.Limiter)
}
