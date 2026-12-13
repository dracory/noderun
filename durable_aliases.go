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

// ErrInboxPayloadNotSerializable aliases the nodestore sentinel —
// see its documentation there.
var ErrInboxPayloadNotSerializable = nodestore.ErrInboxPayloadNotSerializable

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

// RunTimer is the durable timer representation consumed by the runner.
type RunTimer = nodestore.RunTimer

// RunTimerWriteSet is the optional transaction-scoped timer extension of
// an inbox write-set.
type RunTimerWriteSet = nodestore.RunTimerWriteSet

// Run-location operator types (Phase 3): the read projection and the
// mutation request the engine's operator seam consumes. Payload text is
// never carried by the view — hash/size only (GOD ruling).
type RunLocationView = nodestore.RunLocationView
type RunLocationOperationRequest = nodestore.RunLocationOperationRequest

const (
	RunLocationKindInbox     = nodestore.RunLocationKindInbox
	RunLocationKindTraveller = nodestore.RunLocationKindTraveller
	RunLocationKindTimer     = nodestore.RunLocationKindTimer

	RunLocationOperationHold    = nodestore.RunLocationOperationHold
	RunLocationOperationRelease = nodestore.RunLocationOperationRelease
	RunLocationOperationRetry   = nodestore.RunLocationOperationRetry
	RunLocationOperationDelete  = nodestore.RunLocationOperationDelete
	RunLocationOperationMove    = nodestore.RunLocationOperationMove
)

// parentMsgID is the lineage-metadata extraction shared with the
// nodestore journal writer.
var parentMsgID = nodestore.ParentMsgID

// Lineage edge-type constants emitted by deriveIdentityRule.
const (
	edgeCopy      = nodestore.EdgeCopy
	edgeTransform = nodestore.EdgeTransform
	edgeJoinInput = nodestore.EdgeJoinInput
)
