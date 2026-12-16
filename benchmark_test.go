package noderunner_test

import (
	"context"
	"testing"
	"time"

	. "github.com/dracory/noderunner"
	nodestore "github.com/dracory/nodestore"
)

func benchWorkflow() nodestore.WorkflowInterface {
	return nodestore.NewWorkflow("bench").SetID("bench-wf").SetNodes([]nodestore.NodeInterface{
		nodestore.NewNode("inj", "junction").SetData(map[string]interface{}{}),
		nodestore.NewNode("fn", "function").SetData(map[string]interface{}{
			"func": "msg.payload = {ok: true}; return msg;",
		}),
		nodestore.NewNode("resp", "httpResponse").SetData(map[string]interface{}{}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "inj", "fn"),
		nodestore.NewEdge("e2", "fn", "resp"),
	})
}

// BenchmarkInjectRoundTrip measures full inject -> httpResponse
// correlation latency through a function node.
func BenchmarkInjectRoundTrip(b *testing.B) {
	engine := NewEngine()
	engine.DurableInboxStore = NewFakeDurableStore()
	if _, err := engine.ExecuteWorkflow(context.Background(), benchWorkflow(), nil); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = engine.StopWorkflow("bench-wf") })
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, ch, err := engine.InjectMessage("bench-wf", "inj", nodestore.NewMessage().SetTimestamp(time.Now()))
		if err != nil {
			b.Fatal(err)
		}
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			b.Fatal("timeout")
		}
	}
}
