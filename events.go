package noderunner

import (
	"strings"

	"github.com/dracory/nodebase"
	nodestore "github.com/dracory/nodestore"
	"time"
)

// This file implements the engine side of the Node-RED event nodes
// (catch / status / complete). The node executors themselves are
// pass-throughs (registered in executorForNode); all the work is
// routing engine events into the outgoing edges of in-scope nodes:
//
//   - catch:     a node executor error pushes an error message
//     {error: {message, source:{id,type,name}}, originalData} into
//     every catch node whose scope covers the faulting node.
//   - status:    every per-node status transition (running|ok|error)
//     pushes {status:{nodeId,status}, nodebase.NodeName} into status nodes
//     whose scope covers the reporting node.
//   - complete:  when an injected message's downstream traversal
//     drains, complete nodes whose scope covers the triggering node
//     receive {complete: true}.
//
// Recursion guards: emitted event messages carry a Metadata flag
// ("fromCatch"/"fromStatus"/"fromComplete") so an event node reacting
// to its own event cannot loop forever.

// NodesInScope returns the ids of nodes of nodeType in the running
// workflow whose scope covers sourceNodeID. Node-RED parity: an
// unscoped ("all") event node covers only nodes on the same flow —
// the same child flow (data.childFlow) for top-level nodes, or the
// same component-instance interior for expanded subflow copies.
// Enclosing scopes resolve innermost-first: an event node inside a
// subflow instance claims the event before tab-level event nodes see
// it, and the event propagates outward only when no inner scope has a
// covering node. A node's scope is configured via Data["scope"]
// ("all" — default/empty — or "selected") and Data["nodes"] (a
// []interface{} of ids or a comma-separated string). Disabled event
// nodes never claim. The source node itself is never returned.
func (e *WorkflowEngine) NodesInScope(workflowID, sourceNodeID, nodeType string) []string {
	e.runMu.Lock()
	workflow, ok := e.flows[workflowID]
	e.runMu.Unlock()
	if !ok {
		return nil
	}

	var source nodestore.NodeInterface
	var candidates []nodestore.NodeInterface
	for _, node := range workflow.GetNodes() {
		if node.GetID() == sourceNodeID {
			source = node
			continue
		}
		if node.GetType() == nodeType && !nodeDisabled(workflow, node) {
			candidates = append(candidates, node)
		}
	}
	if source == nil || len(candidates) == 0 {
		return nil
	}

	// Scope levels, innermost first: every "/"-separated prefix of a
	// namespaced (component-inner) id is an instance interior; "" is
	// the child-flow (tab) level every node ultimately rolls up to.
	levels := instanceScopes(sourceNodeID)
	levels = append(levels, "")

	for _, level := range levels {
		var ids []string
		for _, node := range candidates {
			if eventScope(node.GetID()) != level {
				continue
			}
			if scopeCovers(workflow, node, source, level) {
				ids = append(ids, node.GetID())
			}
		}
		if len(ids) > 0 {
			return ids
		}
	}
	return nil
}

// instanceScopes returns the instance-interior prefixes enclosing a
// namespaced node id, innermost first: "a/b/c" -> ["a/b", "a"].
// Top-level ids have no instance scopes.
func instanceScopes(nodeID string) []string {
	var scopes []string
	for i := len(nodeID) - 1; i > 0; i-- {
		if nodeID[i] == '/' {
			scopes = append(scopes, nodeID[:i])
		}
	}
	return scopes
}

// eventScope returns the instance-interior prefix an event node's id
// belongs to — everything before the last "/" for expanded
// component-inner copies ("inst/inner" -> "inst"), "" for top-level
// nodes.
func eventScope(nodeID string) string {
	if i := strings.LastIndex(nodeID, "/"); i >= 0 {
		return nodeID[:i]
	}
	return ""
}

// scopeCovers reports whether event node covers source within the
// given scope level. "selected" scope matches only the configured
// node ids; "all" (empty or unknown) covers every node inside the
// level — the instance interior for namespaced levels (level
// membership already proves enclosure), or the same child flow at the
// tab level.
func scopeCovers(workflow nodestore.WorkflowInterface, node, source nodestore.NodeInterface, level string) bool {
	scope, _ := node.GetData()["scope"].(string)
	if scope == "selected" {
		for _, id := range nodebase.ParseLinkList(node.GetData()["nodes"]) {
			if id == source.GetID() {
				return true
			}
		}
		return false
	}
	if level != "" {
		return true
	}
	return sameChildFlow(workflow, childFlowRef(node), childFlowRef(source))
}

// childFlowRef returns the child-flow reference a node carries in
// data.childFlow ("" when unset).
func childFlowRef(n nodestore.NodeInterface) string {
	return nodebase.StringOf(n.GetData()["childFlow"])
}

// sameChildFlow reports whether two child-flow references denote the
// same flow. References may be child-flow ids or labels (the importer
// stores labels, the editor ids); flowRefMatches resolves both forms
// through view.childFlows. Two empty references match — untyped
// single-flow workflows share the default scope — while empty never
// matches a named flow.
func sameChildFlow(w nodestore.WorkflowInterface, a, b string) bool {
	if a == "" || b == "" {
		return a == b
	}
	return flowRefMatches(w, a, b)
}

// metadataFlag reports whether the payload's metadata carries a true
// boolean under key (the recursion-guard markers).
func metadataFlag(p nodestore.MessageInterface, key string) bool {
	if p == nil || p.GetMetadata() == nil {
		return false
	}
	v, _ := p.GetMetadata()[key].(bool)
	return v
}

// dispatchCatch routes a node executor error to every catch node in
// scope. The error message inherits the original msgId (via the
// preserveMsgId flag honoured by inject) so a downstream httpResponse
// still answers the request that triggered the failed flow. Messages
// that already came from a catch node are not re-reported — that
// would loop on a failing catch branch. It reports whether at least
// one catch node claimed the failure; callers use that to fall back
// to the problem queue (RouteFailure).
func (e *WorkflowEngine) dispatchCatch(workflowID string, node nodestore.NodeInterface, in nodestore.MessageInterface, cause error) bool {
	if metadataFlag(in, "fromCatch") {
		return false
	}
	catchIDs := e.NodesInScope(workflowID, node.GetID(), "catch")
	if len(catchIDs) == 0 {
		return false
	}

	var originalData interface{}
	var msgID string
	if in != nil {
		originalData = in.GetPayload()
		msgID, _ = in.GetMetadata()["msgId"].(string)
	}

	for _, catchID := range catchIDs {
		payload := nodestore.NewMessage().SetPayload(map[string]interface{}{
			"error": map[string]interface{}{
				"message": cause.Error(),
				"source": map[string]interface{}{
					"id":   node.GetID(),
					"type": node.GetType(),
					"name": nodebase.NodeName(node),
				},
			},
			"originalData": originalData,
		}).SetMetadata(map[string]interface{}{"fromCatch": true}).SetTimestamp(time.Now())
		if msgID != "" {
			payload.GetMetadata()["msgId"] = msgID
			payload.GetMetadata()["preserveMsgId"] = true
		}
		// Best effort: a missing/dead catch branch must not mask the
		// original failure, and the failed branch still aborts.
		_ = e.Emit(workflowID, catchID, payload, nil)
	}
	return true
}

// notifyStatus routes a node status transition to every status node in
// scope. Status nodes never report their own transitions (they are
// event sources with no input), and messages produced by a status
// node carry "fromStatus" so their downstream transitions do not
// re-trigger the same status node.
func (e *WorkflowEngine) notifyStatus(workflowID string, node nodestore.NodeInterface, status string, in nodestore.MessageInterface) {
	if node.GetType() == "status" || metadataFlag(in, "fromStatus") {
		return
	}
	for _, statusID := range e.NodesInScope(workflowID, node.GetID(), "status") {
		payload := nodestore.NewMessage().SetPayload(map[string]interface{}{
			"status": map[string]interface{}{
				"nodeId": node.GetID(),
				"status": status,
			},
			"nodebase.NodeName": nodebase.NodeName(node),
		}).SetMetadata(map[string]interface{}{"fromStatus": true}).SetTimestamp(time.Now())
		_ = e.Emit(workflowID, statusID, payload, nil)
	}
}

// notifyComplete fires when an injected message's downstream traversal
// has drained: every complete node whose scope covers the triggering
// node receives {complete: true}. Messages produced by event-node
// traversals carry their recursion-guard flags and do not count as
// fresh flow completions — otherwise a scope-all complete node would
// re-fire once for every observer branch that drains.
func (e *WorkflowEngine) notifyComplete(workflowID, fromNodeID string, in nodestore.MessageInterface) {
	if metadataFlag(in, "fromCatch") || metadataFlag(in, "fromStatus") || metadataFlag(in, "fromComplete") {
		return
	}
	for _, completeID := range e.NodesInScope(workflowID, fromNodeID, "complete") {
		// Node-RED parity: the complete node receives a clone of the
		// completed message, flagged so its own drain cannot re-fire.
		metadata := map[string]interface{}{"fromComplete": true}
		for k, v := range in.GetMetadata() {
			metadata[k] = v
		}
		metadata["fromComplete"] = true
		payload := nodestore.NewMessage().SetPayload(in.GetPayload()).SetMetadata(metadata).SetTimestamp(time.Now())
		_ = e.Emit(workflowID, completeID, payload, nil)
	}
}
