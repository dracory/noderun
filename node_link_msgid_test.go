package noderunner

import (
	"context"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	nodestore "github.com/dracory/nodestore"
)

// TestInjectBindsLinkCallStackMsgID covers the link-call correlation
// seam: when a message carrying a link call stack is injected, inject
// stamps the pending correlation id into the TOP stack entry (not just
// metadata["msgId"]) so a linkOut "return" resolves the right pending
// request even after a nested linkCall restamps metadata["msgId"].
// preserveMsgId pushes (linkOut "link", catch/error re-emissions)
// skip the binding: their pending channel is fire-and-forget.
func TestInjectBindsLinkCallStackMsgID(t *testing.T) {
	engine, workflow := linkMsgIDFlow(t)
	defer func() { _ = engine.StopWorkflow(workflow.ID) }()

	payload := linkMsgIDPayload()
	msgID, _, err := engine.InjectMessage(workflow.ID, "src", payload)
	if err != nil {
		t.Fatalf("inject failed: %v", err)
	}
	engine.DiscardPending(msgID)

	if msgID == "" {
		t.Fatal("inject returned an empty message id")
	}
	if got := payload.GetMetadata()["msgId"]; got != msgID {
		t.Fatalf("metadata msgId = %v, want pending id %q", got, msgID)
	}
	top := linkMsgIDStackTop(t, payload)
	if top["msgId"] != msgID {
		t.Fatalf("link call stack top msgId = %v, want pending id %q", top["msgId"], msgID)
	}
}

// TestInjectPreserveSkipsLinkCallStackMsgID pins the other half of the
// contract: a preserveMsgId injection keeps the caller's correlation id
// and must NOT overwrite the top link call stack entry — that entry
// belongs to the outer call whose pending channel is still live.
func TestInjectPreserveSkipsLinkCallStackMsgID(t *testing.T) {
	engine, workflow := linkMsgIDFlow(t)
	defer func() { _ = engine.StopWorkflow(workflow.ID) }()

	payload := linkMsgIDPayload()
	payload.GetMetadata()["msgId"] = "outer-correlation"
	payload.GetMetadata()["preserveMsgId"] = true
	msgID, _, err := engine.InjectMessage(workflow.ID, "src", payload)
	if err != nil {
		t.Fatalf("inject failed: %v", err)
	}
	engine.DiscardPending(msgID)

	if _, ok := payload.GetMetadata()["preserveMsgId"]; ok {
		t.Fatal("preserveMsgId flag was not consumed by inject")
	}
	if got := payload.GetMetadata()["msgId"]; got != "outer-correlation" {
		t.Fatalf("preserve inject overwrote metadata msgId: %v", got)
	}
	top := linkMsgIDStackTop(t, payload)
	if _, bound := top["msgId"]; bound {
		t.Fatalf("preserve inject bound stack msgId: %v", top["msgId"])
	}
}

// linkMsgIDFlow deploys a single junction node so inject has a live
// running flow to traverse into.
func linkMsgIDFlow(t *testing.T) (*Engine, *Workflow) {
	t.Helper()
	workflow := &Workflow{
		ID:   "test-link-msgid-flow",
		Name: "Link MsgID Flow",
		Nodes: []Node{
			{ID: "src", Type: "junction", Data: map[string]interface{}{}},
		},
	}
	engine := NewEngine()
	if _, err := engine.ExecuteWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	return engine, workflow
}

// linkMsgIDPayload builds a message mid-link-call: its metadata carries
// one link call stack entry (the caller frame) with no msgId yet — the
// shape LinkCallInto leaves behind before InjectMessage returns.
func linkMsgIDPayload() *Message {
	return &Message{
		Payload: "ping",
		Metadata: map[string]interface{}{
			nodebase.LinkCallStackKey: []interface{}{
				map[string]interface{}{"nodeId": "caller"},
			},
		},
		Timestamp: time.Now(),
	}
}

// linkMsgIDStackTop returns the top link call stack entry, failing the
// test when the shape is not what inject expects to bind.
func linkMsgIDStackTop(t *testing.T, m nodestore.MessageInterface) map[string]interface{} {
	t.Helper()
	stack, ok := m.GetMetadata()[nodebase.LinkCallStackKey].([]interface{})
	if !ok || len(stack) == 0 {
		t.Fatalf("link call stack missing or empty: %v", m.GetMetadata()[nodebase.LinkCallStackKey])
	}
	top, ok := stack[len(stack)-1].(map[string]interface{})
	if !ok {
		t.Fatalf("link call stack top is not a map: %T", stack[len(stack)-1])
	}
	return top
}
