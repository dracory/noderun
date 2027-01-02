# Task 07 — Import/export CLI, backup command, and migration runbooks

Status: implemented 2027-01-02 (originally proposed 2026-01-01 after
nodeadmin source verification; re-verified 2027-01-01 at the current pins —
`nodered.go` import/export in nodestore v0.37.0, editor import/export
endpoints in nodeadmin v0.37.0; backup section updated post-f1409c4 for the
removal of file-based admin credentials)
Priority: P2 — onboarding + operability
Source: comparison with `kuikie.com/noderun` prototype (2026-01-01)

## Background — verified current state

Original version understated what already exists. Verified against
nodeadmin v0.30.0 (`api/api.go` lines 169–176,
`api/nodered_controller.go`):

- **The editor already ships Node-RED import/export**: `POST
  /api/workflow-import-nodered` / `workflow-export-nodered` plus fragment
  and child-flow variants, backed by `nodestore.ImportNodeRED` +
  `WorkflowCreate`. The interactive migration path exists in NodeRun
  TODAY — verify in the UI before writing any code.
- `ImportNodeRED(data []byte)` re-mints ids internally
  (`nodered.go:373 remapImportedWorkflowIDs`) — collisions are handled
  by default, no extra work needed.
- NodeRun uses `modernc.org/sqlite` (`database_open.go:15`) — a full
  SQLite transpile, so `VACUUM INTO` is available for online-safe
  backups without driver-specific backup APIs.

Remaining real gaps:
1. No **offline** CLI path: import/export requires the running server +
   browser + manual paste. Automation (CI seeding, batch migration,
   disaster recovery) is impossible.
2. No backup command — README documents manual data-dir copy only.
3. No `docs/` directory at all — zero migration/backup documentation.

## Goal

Scriptable operations for the Node-RED-migrant audience: offline
import/export CLI, a safe backup command, and written runbooks.

## Work items

1. `noderun import <file.json> [--name <name>] [--deploy]`:
   - Boots config + store only (no HTTP listener) — offline-capable
     against the configured data dir / DB.
   - `nodestore.ImportNodeRED` → `store.WorkflowCreate` (same path the
     editor API uses — same semantics, no divergence).
   - Import as draft by default; `--deploy` sets the deployed flag
     (verify how deployment is persisted — deployed flag on workflow,
     resume happens on next boot).
   - Report: node/edge/type counts, unknown node types (cross-check the
     registered type registry — builtin+contrib packs are registered
     since 2027-01-01, so unknown-type detection is now meaningful),
     scrubbed-secret warnings.
2. `noderun export <workflow-id-or-name> -o flows.json` —
   `nodestore.ExportNodeRED`. Pairs with import for verification and
   gives users a classic-Node-RED debugging surface.
3. `noderun backup [--out <dir>]`:
   - SQLite (default): use `VACUUM INTO '<target>'` on the live
     database handle — online-safe, no need to stop NodeRun when run
     in-process; as a CLI it boots its own DB handle. Verify VACUUM INTO
     works through `modernc.org/sqlite` with the neat database wrapper
     before committing to this design; fallback: document stop-then-copy
     and have the command perform a consistent file copy.
   - Copy `credentials.key` into the backup when it exists — without the
     key the backup cannot decrypt credentials; print that warning on
     completion. (Post-f1409c4 there is no `admin-password` or
     `setup-token` state to preserve — the admin credential lives in env
     config, and once task 08 lands the credential key does too, at
     which point backups become pure database snapshots plus a printed
     reminder that env config is the operator's own responsibility.)
   - Timestamped output dir, 0o700, no secret values in logs.
   - MySQL/Postgres/Turso: out of scope for v1 — document that
     operators use native dump tools; the command should detect
     non-SQLite drivers and refuse with a pointer to the docs.
4. Docs — create `docs/` in the noderun repo:
   - `docs/migrating-from-nodered.md` — export from Node-RED → editor
     paste import (exists today) or `noderun import` → known deltas:
     listener/auth model (flow endpoints are public by default since the
     task-01 implementation shipped 2027-01-01 — explain per-node auth),
     FileRoot confinement (link Task 04), contrib compatibility types
     (registered by default since 2027-01-01; mysql is legacy), globals
     handling. Mine `kuikie.com/noderun/docs/migration/` —
     `compatibility-matrix.md`, `globals.md`, `credentials.md` — for the
     checklist items, adapted to single-admin appliance reality.
   - `docs/backup-restore.md` — backup usage, what's inside, restore
     procedure, rotation interaction (link Task 05).
5. Tests: import → export round-trip stability on a sample Node-RED
   JSON; backup produces a restorable SQLite copy (open it, check
   tables); unknown-type warnings surface.

## Implementation plan (2027-01-02)

`VACUUM INTO` was verified through `modernc.org/sqlite` with a restored probe
table before implementation, so the SQLite backup design uses the live database
handle rather than file copying.

1. Add top-level offline commands using the existing flag-package conventions:
   - `noderun import <file.json> [--name NAME] [--deploy] [--data-dir DIR]`
   - `noderun export <workflow-id-or-name> -o FILE [--data-dir DIR]`
   - `noderun backup [--out DIR] [--data-dir DIR]`
2. Reuse `config.NewFromEnv` plus `app.OpenNodeStore` so imports and exports
   never start the HTTP listener, workflow engine, or deployed nodes. Resolve
   export workflows first by id and then by exact name, matching `flow export`.
3. Import with `nodestore.ImportNodeRED` and persist through
   `store.WorkflowCreate`, the same conversion/store seam used by the editor
   endpoint. Keep imports as drafts unless `--deploy` is passed; deployment is
   persisted on the workflow and resumes on the next server boot. Before
   persisting, scrub plaintext credential-shaped values from the imported
   in-memory document and report the affected keys without printing values.
   This keeps untrusted pasted backup material out of workflow rows while
   preserving the editor path's storage semantics.
4. Print a deterministic import report: workflow id/name, node count, edge
   count, per-type counts, unknown executable types, and scrubbed credential
   keys. Treat `component` definitions and `component:<id>` instances as
   structural engine types; check the remaining types against the nodebase
   registry after NodeRun's built-in/contrib blank imports.
5. Export with `nodestore.ExportNodeRED`; create or truncate the requested
   file with owner-only permissions because flow documents may contain
   operational details even though credential values are stripped by the
   exporter.
6. Implement backup in `internal/app` so database details stay out of the CLI:
   accept only the `sqlite` driver, reject in-memory databases and non-SQLite
   drivers with a native-dump-tool message, execute `VACUUM INTO` through the
   configured handle, and verify the copy by opening it and running a probe
   query. The backup directory is timestamped, mode `0700`, and contains
   `noderun.db` so it can be used directly as a restore `--data-dir` for the
   default SQLite layout. Copy a legacy `credentials.key` only when present;
   never print or log secret contents. Always remind operators that env-based
   credential keys and `.env` configuration are outside the database backup.
   Interpret `--out` as the parent directory for timestamped backups, defaulting
   to `<data-dir>/backups`.
7. Add focused command tests with temporary SQLite data dirs for import/export
   round-trip stability, draft/deploy flags, unknown-type and secret-scrubbing
   reports, backup contents/permissions/restorability, non-SQLite refusal, and
   usage validation.
8. Create `docs/migrating-from-nodered.md` and `docs/backup-restore.md` and
   link them from the README. Document offline usage (stop NodeRun first for
   SQLite imports/restores), export credential behavior, endpoint/auth and
   filesystem confinement deltas, contrib compatibility, globals, backup
   contents, restore, rotation, and native dump tools for non-SQLite drivers.

## Acceptance criteria

- `noderun import` on a real Node-RED export produces a stored workflow
  visible in the editor after restart, without starting the server.
- `noderun export` output re-imports into classic Node-RED (structure
  preserved — the prototype verified this interop lossless).
- `noderun backup` output restores by pointing `--data-dir` at it.
- `docs/` exists with migration + backup guides matching actual behavior.
- `go test ./...` clean.

## Risks / open questions

- `VACUUM INTO` through neat/modernc — must be verified first; it's the
  load-bearing assumption of the backup design.
- Importing while the server runs (same SQLite file, WAL mode?): the CLI
  is offline-by-design; document "stop NodeRun first" or verify
  concurrent-access safety — SQLite multi-process access to the same DB
  file is legal but busy-timeout behavior matters. Simplest v1: document
  offline usage.
- The editor import path and CLI must not diverge — share nodestore
  conversion only, not reimplementation.
