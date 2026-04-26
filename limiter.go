package rate_limiter

import (
	"sync"
	"time"
)

type Limit struct {
	Rate   int
	Window time.Duration
}
type Result struct {
	Allowed    bool
	Remaining  int
	ResetAfter time.Duration
	RetryAfter time.Duration
}

type windowState struct { //internal not exported
	PrevCount int64 //requests in prev window
	CurrCount int64 //request in curr window
	CurrStart int64 //when current window starts
}
type Clock interface {
	Now() time.Time
}
type Store interface {
	Get(key string) (windowState, bool)
	Set(key string, state windowState)
}
type memoryStore struct {
	mu   sync.RWMutex
	data map[string]windowState
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		data: make(map[string]windowState),
	}
}

func (m *memoryStore) Get(key string) (windowState, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	state, ok := m.data[key]
	return state, ok
}
func (m *memoryStore) Set(key string, state windowState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.data[key] = state
}

type Limiter struct {
	store Store
	clock Clock
}
type RealClock struct {
}
type FakeClock struct {
	current time.Time
}

func (r *RealClock) Now() time.Time {
	return time.Now()
}
func (f *FakeClock) Now() time.Time {
	return f.current
}
func (f *FakeClock) SetTime(t time.Time) {
	f.current = t
}
func allow(state windowState, now time.Time, limit Limit) (Result, windowState) {
	//match all times in nano seconds
	winndowNs := limit.Window.Nanoseconds()
	nowNs := now.UnixNano()
	// has the window roled ? and if yes multible windows rolled ?
	if nowNs >= state.CurrStart+2*winndowNs {
		state.PrevCount = 0
		state.CurrCount = 0
		state.CurrStart = nowNs - (nowNs % winndowNs)

	} else if nowNs >= state.CurrStart+winndowNs {
		//rolled //shift current request int PrevCount and resets it
		state.PrevCount = state.CurrCount
		state.CurrCount = 0
		state.CurrStart += winndowNs
	}
	// compute the elapsed time in th current window
	elapsed := nowNs - state.CurrStart
	ratio := float64(winndowNs-elapsed) / float64(winndowNs)
	//asuming evenly distribution of the prev window
	estimate := float64(state.PrevCount)*ratio + float64(state.CurrCount)
	// decision
	allowed := false
	remaining := 0
	retryAfter := time.Duration(-1) // no need to retry assume sucess always for this function

	if estimate+1 <= float64(limit.Rate) {
		//allow
		allowed = true
		remaining = limit.Rate - int(estimate+1)
		state.CurrCount++
	} else {
		//RAR ratio at retry
		if state.PrevCount != 0 {
			rAR := (float64(limit.Rate) - float64(state.CurrCount)) / float64(state.PrevCount)
			elapseNeeded := int64(float64(winndowNs) - (rAR * float64(winndowNs)))
			retryAfter = time.Duration(elapseNeeded - elapsed)
		} else {
			retryAfter = time.Duration(winndowNs - elapsed) //wait for the new window
		}

	}

	return Result{
		Allowed:    allowed,
		Remaining:  remaining,
		ResetAfter: time.Duration(winndowNs - elapsed),
		RetryAfter: retryAfter,
	}, state
}

func (l *Limiter) Allow(key string, limit Limit) (Result, error) {
	now := l.clock.Now()
	stat, ok := l.store.Get(key)
	if !ok {
		stat = windowState{}
	}
	res, newState := allow(stat, now, limit)
	l.store.Set(key, newState)
	return res, nil

}
func NewLimiter(store Store, clock Clock) *Limiter {
	return &Limiter{
		store: store,
		clock: clock,
	}
}
