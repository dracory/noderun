package noderunner_test

import (
	"context"
	"testing"
	"time"

	. "github.com/dracory/noderunner"
	nodestore "github.com/dracory/nodestore"
)

// Regression coverage for the catch-scope parity defect: an unscoped
// ("all") catch node must cover only nodes on the same flow — the same
// child flow for top-level nodes, the same component-instance interior
// for expanded subflow copies — not every node in the monolithic
// workflow. Before the fix scopeCovers defaulted to true globally, so
// each of the 8 unscoped Kuikie catch nodes fired on every failure.

// injectFrom injects a message into an arbitrary source node —
// injectInto hardcodes "inj", but the tab tests need per-flow
// junctions.
func injectFrom(t *testing.T, engine *Engine, workflowID, nodeID, data string) {
	t.Helper()
	msgID, _, err := engine.InjectMessage(workflowID, nodeID, nodestore.NewMessage().SetPayload(data))
	if err != nil {
		t.Fatalf("inject failed: %v", err)
	}
	engine.DiscardPending(msgID)
}

// debugCount returns how many debug-level events nodeID emitted.
func debugCount(engine *Engine, workflowID, nodeID string) int {
	_, _, events, _ := engine.GetWorkflowSnapshot(workflowID, 0)
	n := 0
	for _, ev := range events {
		if ev.NodeID == nodeID && ev.Level == "debug" {
			n++
		}
	}
	return n
}

// TestCatchScopeSameChildFlow verifies tab isolation: a failure on
// TabA is claimed only by the catch node on TabA. Child-flow
// references deliberately mix id and label forms ("flow-a" vs
// "TabA") to prove flowRefMatches resolution still applies.
func TestCatchScopeSameChildFlow(t *testing.T) {
	workflow := nodestore.NewWorkflow("Catch Scope Tabs").SetID("test-catch-scope-tabs").SetNodes([]nodestore.NodeInterface{
		nodestore.NewNode("injA", "junction").SetData(map[string]interface{}{"childFlow": "TabA"}),
		nodestore.NewNode("badA", "httpRequest").SetData(map[string]interface{}{"childFlow": "TabA", "url": "ftp://example.invalid/x"}),
		nodestore.NewNode("catchA", "catch").SetData(map[string]interface{}{"scope": "all", "childFlow": "flow-a"}),
		nodestore.NewNode("dbgA", "debug").SetData(map[string]interface{}{"childFlow": "TabA"}),
		nodestore.NewNode("injB", "junction").SetData(map[string]interface{}{"childFlow": "TabB"}),
		nodestore.NewNode("badB", "httpRequest").SetData(map[string]interface{}{"childFlow": "flow-b", "url": "ftp://example.invalid/x"}),
		nodestore.NewNode("catchB", "catch").SetData(map[string]interface{}{"scope": "all", "childFlow": "TabB"}),
		nodestore.NewNode("dbgB", "debug").SetData(map[string]interface{}{"childFlow": "TabB"}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "injA", "badA"),
		nodestore.NewEdge("e2", "catchA", "dbgA"),
		nodestore.NewEdge("e3", "injB", "badB"),
		nodestore.NewEdge("e4", "catchB", "dbgB"),
	}).SetView(map[string]interface{}{
		"childFlows": []interface{}{
			map[string]interface{}{"id": "flow-a", "label": "TabA"},
			map[string]interface{}{"id": "flow-b", "label": "TabB"},
		},
	})

	engine := NewEngine()
	engine.DurableInboxStore = NewFakeDurableStore()
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.GetID()) })

	injectFrom(t, engine, workflow.GetID(), "injA", "a")
	time.Sleep(400 * time.Millisecond)
	if n := debugCount(engine, workflow.GetID(), "dbgA"); n != 1 {
		t.Fatalf("TabA catch branch ran %d times, want 1", n)
	}
	if n := debugCount(engine, workflow.GetID(), "dbgB"); n != 0 {
		t.Fatalf("TabB catch must not claim a TabA failure, ran %d times", n)
	}

	injectFrom(t, engine, workflow.GetID(), "injB", "b")
	time.Sleep(400 * time.Millisecond)
	if n := debugCount(engine, workflow.GetID(), "dbgB"); n != 1 {
		t.Fatalf("TabB catch branch ran %d times, want 1", n)
	}
	if n := debugCount(engine, workflow.GetID(), "dbgA"); n != 1 {
		t.Fatalf("TabA catch must not claim a TabB failure, ran %d times total", n)
	}
}

// failingComponentDef builds a component definition whose interior is
// inj -> bad(template "{{") with an optional inner catch -> dbg branch.
func failingComponentDef(id string, withCatch bool) nodestore.NodeInterface {
	nodes := []interface{}{
		map[string]interface{}{"id": "jn", "type": "junction", "data": map[string]interface{}{}},
		map[string]interface{}{"id": "bad", "type": "httpRequest", "data": map[string]interface{}{"url": "ftp://example.invalid/x"}},
	}
	edges := []interface{}{
		map[string]interface{}{"id": "ie1", "source": "jn", "target": "bad"},
	}
	if withCatch {
		nodes = append(nodes,
			map[string]interface{}{"id": "catchn", "type": "catch", "data": map[string]interface{}{"scope": "all"}},
			map[string]interface{}{"id": "dbgn", "type": "debug", "data": map[string]interface{}{}},
		)
		edges = append(edges, map[string]interface{}{"id": "ie2", "source": "catchn", "target": "dbgn"})
	}
	return componentDefNode(id, "Fail", []interface{}{
		map[string]interface{}{"wires": []interface{}{map[string]interface{}{"id": "jn"}}},
	}, nil, nil, nodes, edges)
}

// TestCatchScopeComponentInterior verifies subflow semantics: a catch
// inside a component definition claims failures inside its own
// instance only — sibling instances and tab-level catches stay
// silent. Expanded inner nodes must carry the outermost instance's
// child flow for the tab-level fallback to resolve correctly.
func TestCatchScopeComponentInterior(t *testing.T) {
	workflow := nodestore.NewWorkflow("Catch Scope Component").SetID("test-catch-scope-component").SetNodes([]nodestore.NodeInterface{
		failingComponentDef("defErr", true),
		nodestore.NewNode("injA", "junction").SetData(map[string]interface{}{"childFlow": "TabA"}),
		nodestore.NewNode("instA", "component:defErr").SetData(map[string]interface{}{"childFlow": "TabA"}),
		nodestore.NewNode("injB", "junction").SetData(map[string]interface{}{"childFlow": "TabB"}),
		nodestore.NewNode("instB", "component:defErr").SetData(map[string]interface{}{"childFlow": "TabB"}),
		nodestore.NewNode("catchTA", "catch").SetData(map[string]interface{}{"scope": "all", "childFlow": "TabA"}),
		nodestore.NewNode("dbgTA", "debug").SetData(map[string]interface{}{}),
		nodestore.NewNode("catchTB", "catch").SetData(map[string]interface{}{"scope": "all", "childFlow": "TabB"}),
		nodestore.NewNode("dbgTB", "debug").SetData(map[string]interface{}{}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "injA", "instA").SetTargetKey("input_1"),
		nodestore.NewEdge("e2", "injB", "instB").SetTargetKey("input_1"),
		nodestore.NewEdge("e3", "catchTA", "dbgTA"),
		nodestore.NewEdge("e4", "catchTB", "dbgTB"),
	})

	engine := NewEngine()
	engine.DurableInboxStore = NewFakeDurableStore()
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.GetID()) })

	// Expanded inner nodes inherit the outermost instance's child flow.
	if n, ok := engine.LookupNode(workflow.GetID(), "instA/bad"); ok {
		if got := n.GetData()["childFlow"]; got != "TabA" {
			t.Fatalf("instA/bad childFlow = %v, want TabA", got)
		}
	} else {
		t.Fatal("expanded node instA/bad not found")
	}

	injectFrom(t, engine, workflow.GetID(), "injA", "a")
	time.Sleep(400 * time.Millisecond)
	if n := debugCount(engine, workflow.GetID(), "instA/dbgn"); n != 1 {
		t.Fatalf("instA inner catch ran %d times, want 1", n)
	}
	for _, silent := range []string{"instB/dbgn", "dbgTA", "dbgTB"} {
		if n := debugCount(engine, workflow.GetID(), silent); n != 0 {
			t.Fatalf("%s must not fire for an instA failure, ran %d times", silent, n)
		}
	}

	injectFrom(t, engine, workflow.GetID(), "injB", "b")
	time.Sleep(400 * time.Millisecond)
	if n := debugCount(engine, workflow.GetID(), "instB/dbgn"); n != 1 {
		t.Fatalf("instB inner catch ran %d times, want 1", n)
	}
	// instA/dbgn stays at 1 (its own earlier failure only); the tab
	// catches never fire — inner catches claim at their own level.
	if n := debugCount(engine, workflow.GetID(), "instA/dbgn"); n != 1 {
		t.Fatalf("instA/dbgn ran %d times, want 1", n)
	}
	for _, silent := range []string{"dbgTA", "dbgTB"} {
		if n := debugCount(engine, workflow.GetID(), silent); n != 0 {
			t.Fatalf("%s must not fire for component-interior failures, ran %d times", silent, n)
		}
	}
}

// TestCatchScopePropagatesToTab verifies Node-RED's subflow rule: when
// the subflow interior has no catch node, the failure propagates up
// to the tab the instance sits on — and only that tab's catches.
func TestCatchScopePropagatesToTab(t *testing.T) {
	workflow := nodestore.NewWorkflow("Catch Scope Propagate").SetID("test-catch-scope-propagate").SetNodes([]nodestore.NodeInterface{
		failingComponentDef("defPlain", false),
		nodestore.NewNode("injA", "junction").SetData(map[string]interface{}{"childFlow": "TabA"}),
		nodestore.NewNode("instA", "component:defPlain").SetData(map[string]interface{}{"childFlow": "TabA"}),
		nodestore.NewNode("injB", "junction").SetData(map[string]interface{}{"childFlow": "TabB"}),
		nodestore.NewNode("instB", "component:defPlain").SetData(map[string]interface{}{"childFlow": "TabB"}),
		nodestore.NewNode("catchTA", "catch").SetData(map[string]interface{}{"scope": "all", "childFlow": "TabA"}),
		nodestore.NewNode("dbgTA", "debug").SetData(map[string]interface{}{}),
		nodestore.NewNode("catchTB", "catch").SetData(map[string]interface{}{"scope": "all", "childFlow": "TabB"}),
		nodestore.NewNode("dbgTB", "debug").SetData(map[string]interface{}{}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "injA", "instA").SetTargetKey("input_1"),
		nodestore.NewEdge("e2", "injB", "instB").SetTargetKey("input_1"),
		nodestore.NewEdge("e3", "catchTA", "dbgTA"),
		nodestore.NewEdge("e4", "catchTB", "dbgTB"),
	})

	engine := NewEngine()
	engine.DurableInboxStore = NewFakeDurableStore()
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.GetID()) })

	injectFrom(t, engine, workflow.GetID(), "injA", "a")
	time.Sleep(400 * time.Millisecond)
	if n := debugCount(engine, workflow.GetID(), "dbgTA"); n != 1 {
		t.Fatalf("TabA catch must claim the propagated instA failure, ran %d times", n)
	}
	if n := debugCount(engine, workflow.GetID(), "dbgTB"); n != 0 {
		t.Fatalf("TabB catch must not claim an instA failure, ran %d times", n)
	}
}
