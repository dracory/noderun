package noderunner

import (
	"sync/atomic"
	"testing"
)

// TestRunLocationNotifyFanoutAndPanicSafety pins the listener contract:
// every registered listener is invoked and a panicking listener can
// neither break the engine nor starve the other listeners.
func TestRunLocationNotifyFanoutAndPanicSafety(t *testing.T) {
	engine := NewWorkflowEngine()
	calls := atomic.Int64{}
	engine.AddRunLocationChangeListener(func(string) { calls.Add(1) })
	engine.AddRunLocationChangeListener(func(string) { panic("broken subscriber") })
	engine.AddRunLocationChangeListener(func(string) { calls.Add(1) })
	engine.notifyRunLocationChanged("wf")
	if got := calls.Load(); got != 2 {
		t.Fatalf("non-panicking listeners invoked %d times, want 2", got)
	}
}
