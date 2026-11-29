package noderunner

import (
	"github.com/dracory/nodestore"
)

// Storage-ownership move (task 2026_11_29_store_ownership_move): the
// durable persistence implementations now live in nodestore on
// entitystore — EntityInboxStore, EntityLeaseStore,
// EntityCoordinationStore plus the journal entity types. noderunner
// keeps only the contracts it consumes; these aliases keep existing
// engine code and public consumers source-compatible while the
// canonical types live where the data lives.

// DurableInboxItem is one persisted inbox entity (UUIDv7 id, seq_ms
// ordering — see nodestore for the ordering contract).
type DurableInboxItem = nodestore.RunInboxItem

// JournalSlice and JournalEmitted carry the dispatch facts of one
// processed slice to the journal writer.
type JournalSlice = nodestore.JournalSlice
type journalEmitted = nodestore.JournalEmitted

// JournalOptions controls the observability journal.
type JournalOptions = nodestore.JournalOptions

// Journal event/payload tier constants (GOD rulings; see nodestore).
const (
	JournalEventMinimal   = nodestore.JournalEventMinimal
	JournalEventLifecycle = nodestore.JournalEventLifecycle
	JournalEventVerbose   = nodestore.JournalEventVerbose

	JournalPayloadHash     = nodestore.JournalPayloadHash
	JournalPayloadOnChange = nodestore.JournalPayloadOnChange
	JournalPayloadFull     = nodestore.JournalPayloadFull

	DefaultJournalRetention = nodestore.DefaultJournalRetention
)

// Lease is one persisted workflow lease; Runner one runner heartbeat.
type Lease = nodestore.WorkflowLease
type Runner = nodestore.Runner

// InboxWriteSet is the transaction-scoped write side of one processing
// slice — the nodestore interface the entitystore-backed store returns.
type InboxWriteSet = nodestore.RunInboxWriteSet

// parentMsgID is the lineage-metadata extraction shared with the
// nodestore journal writer.
var parentMsgID = nodestore.ParentMsgID

// Lineage edge-type constants emitted by deriveIdentityRule.
const (
	edgeCopy      = nodestore.EdgeCopy
	edgeTransform = nodestore.EdgeTransform
	edgeJoinInput = nodestore.EdgeJoinInput
)
