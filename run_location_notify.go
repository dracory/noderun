package noderunner

import "sync"

// Run-location change listeners are the realtime invalidation seam: the
// engine invokes them after every committed processing slice, successful
// operator operation, and timer materialization — every in-process mutation
// of the durable location set. The lease model makes the lease-holding
// runner the only writer of in-flight mutations, so in-process notification
// covers the traffic; subscribers should still keep a slow periodic
// re-snapshot as a backstop for writes no engine can observe (external
// tools, other runners mid-failover).
//
// Listener contract: invocations may arrive concurrently from many slice
// goroutines and at high frequency during bursts. Listeners must be
// non-blocking (typically a channel send with drop-on-full); coalescing is
// the subscriber's job. Panics in a listener are recovered so a faulty
// subscriber cannot break traversal.

type runLocationListeners struct {
	mu        sync.RWMutex
	listeners []func(workflowID string)
}

// AddRunLocationChangeListener registers fn for durable-location mutation
// notifications. There is no removal: subscribers are composition wiring
// with the engine's own lifetime.
func (e *WorkflowEngine) AddRunLocationChangeListener(fn func(workflowID string)) {
	if fn == nil {
		return
	}
	e.runLocationNotify.mu.Lock()
	defer e.runLocationNotify.mu.Unlock()
	e.runLocationNotify.listeners = append(e.runLocationNotify.listeners, fn)
}

// notifyRunLocationChanged fans one mutation notification out to every
// listener synchronously but panic-safe. Called on hot paths; listeners
// must not block.
func (e *WorkflowEngine) notifyRunLocationChanged(workflowID string) {
	e.runLocationNotify.mu.RLock()
	listeners := append([]func(string){}, e.runLocationNotify.listeners...)
	e.runLocationNotify.mu.RUnlock()
	for _, fn := range listeners {
		func() {
			defer func() { _ = recover() }()
			fn(workflowID)
		}()
	}
}
