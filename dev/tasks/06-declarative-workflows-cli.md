# Task 06 — Declarative Go workflows: CLI surface (GitOps flow management)

Status: implemented 2027-01-02 for export + diff; materialize/run explicitly
deferred (originally revised 2026-01-01 after nodestore/nodeadmin source
verification; re-verified 2027-01-01 at the current pins: `golang.go` in
nodestore v0.37.0, `workflow-export-golang` endpoint in nodeadmin
v0.37.0 — analysis stands)
Priority: P2 — differentiating feature; much already shipped
Source: `kuikie.com/noderun/docs/migration/declarative-workflows.md`
(prototype evaluated viable 2026-12-19)

## Background — verified current state

Original version overstated what needs building. Verified against the
pinned v0.30.0 libraries (files confirmed present at the exact
`v0.30.0` git tags):

- `nodestore.ExportGolang(w, packageName) (*GoExport, error)` exists in
  v0.30.0 (`golang.go:59`) — gofmt-formatted `[]GoFile`, per-childFlow
  bucketing, secret scrubbing with a `Stripped` report.
- **nodeadmin v0.30.0 already ships the editor "Export as Go" endpoint**:
  `POST /api/workflow-export-golang` (`api/api.go:172`,
  `nodered_controller.go:178–197`) — zips the generated package for
  download. Since NodeRun mounts nodeadmin wholesale, **this feature is
  live in NodeRun today**. Verify in the UI before writing any code.
- `nodestore.ImportNodeRED`/`ExportNodeRED` exist in v0.30.0 (see Task 07).

Important caveat discovered: the kuikie prototype consumes the flow
libraries through `replace` directives pointing at local copies
(`./pkg/dracory/*`, go.mod lines 210–215). The core emitters are in
published v0.30.0, but any prototype behavior beyond them must be
cross-checked against the pinned release rather than assumed.

What does NOT exist yet: CLI access. The editor export is interactive,
online, one-workflow-at-a-time. There is no offline/automation path:
no `noderun flow export` for CI, no materialize/diff tooling, no
deploy-from-source.

## Goal

GitOps-style flow management from the `noderun` binary: export workflows
as Go source for version control, diff declarations against the store,
materialize declarations back — scriptable and offline-capable.

## Work items

1. `noderun flow export <workflow-id-or-name> --out <dir> [--package name]`
   — boots the app config/store (offline, no HTTP server), calls
   `nodestore.ExportGolang`, writes files. Port the prototype's
   `flow-declare-gen` semantics (cmd source in
   `kuikie.com/noderun/cmd/flow-declare-gen`): only delete stale files
   carrying the generated marker so hand-written files survive
   regeneration; deterministic output. Print the `Stripped` scrub report
   so users know what secret material was removed.
2. `noderun flow diff <workflow-id-or-name> --dir <pkg>` — id-keyed deep
   diff of a declaration against the stored workflow (node/edge id sets,
   type, canonical-JSON data, positions, groupID, view, flags), ported
   from the prototype's `declare-parity`. Exit non-zero on drift — makes
   it CI-friendly.
3. `noderun flow materialize --dir <pkg> [--replace]` — persist a
   declaration as a new workflow. The prototype used the Node-RED
   round-trip (`ExportNodeRED` → `ImportNodeRED`) because
   `ImportNodeRED` re-mints ids internally (`nodered.go:373`
   `remapImportedWorkflowIDs`) enabling coexistence; import as draft
   (`deployed=false`). Requires the declaration to be compiled in — see
   the build-story problem below.
4. The `run`/`materialize` build-story problem: a Go-source workflow
   must be compiled to be executed — a running binary cannot load it.
   Options:
   a. Document the dev-tooling approach: users write their own tiny main
      that imports the generated package and calls engine deploy
      (prototype's `flow-declare-run` pattern — it's a dev tool, not a
      runtime feature);
   b. `noderun flow materialize` shells out to `go run`/`go build` in a
      temp module that imports the declaration — heavy but automatable;
   c. Skip materialize/run in v1: ship export + diff only (the
      review/audit half of GitOps), defer the deploy half.
   Recommend (c) for v1 — decide explicitly before implementing.
5. Docs: README "Declarative workflows" — the export → git → diff loop;
   snapshot semantics (store→Go is one-directional; editor changes
   require re-export; drift is deliberate); pointer to editor's
   built-in Export-as-Go for the interactive path.

## Implementation plan (2027-01-02)

Explicit v1 decision: choose option (c). Ship `flow export` and `flow diff`;
do not implement `flow materialize` or `flow run` in this iteration because a
Go declaration cannot be loaded by an already-compiled runtime binary.

1. Add a `noderun flow` command group with existing flag-package conventions:
   - `flow export <workflow-id-or-name> --out <dir> [--package name] [--data-dir DIR]`
   - `flow diff <workflow-id-or-name> --dir <pkg> [--data-dir DIR]`
2. Open the normal app configuration and store offline (no HTTP listener) and
   resolve the workflow first by id, then by exact name when id lookup fails.
3. Export with `nodestore.ExportGolang`; write files in sorted name order,
   create a minimal `go.mod` only when the output directory does not already
   have one, run `go mod tidy` for that newly created module so the exported
   package builds standalone, and remove only stale `.go` files carrying the
   nodestore generated marker. Hand-written files and unrelated files survive
   regeneration. Print written/deleted counts and the sorted `Stripped` scrub report without
   printing secret values.
4. Require the Go toolchain for first-time export module finalization and
   for diffing. Diff by compiling the declaration in a temporary inspection
   module and running a tiny generated inspector that emits the declaration
   as JSON. This preserves Go-source declaration semantics without
   implementing deploy or materialize. Document that module resolution is
   offline only when dependencies are already in the module cache.
5. Compare id-keyed workflow state: workflow metadata, deployed/paused flags,
   canonicalized view, node ids/types/canonical data/positions/group ids, and
   edge ids/endpoints/keys. Scrub credential/sensitive keys from both sides
   using the same policy as the export so an unchanged exported workflow can
   round-trip cleanly. Print stable human-readable drift lines; exit 0 on
   parity and 1 on drift or operational failure.
6. Cover command behavior with focused tests using temporary SQLite data dirs:
   export output compilation inputs, deterministic regeneration, preservation
   of hand-written files, scrub output, diff parity, and diff drift.
7. Document the export → git → diff GitOps loop, one-way snapshot semantics,
   editor Export-as-Go alternative, Go toolchain requirement for diff, and the
   deferred materialize/build-story decision.

## Acceptance criteria

- `noderun flow export` produces a compilable Go package
  (`go build` in `--out` succeeds standalone with only nodestore as dep).
- Exported package contains no credential material (verify against
  `Stripped` report).
- Two exports of an unchanged workflow are byte-identical.
- `noderun flow diff` exits 0 on parity, non-zero with a readable diff
  on drift.
- Hand-written files without the generated marker survive re-export.
- `go test ./...` clean.

## Risks / open questions

- Generated-package scale: the Kuikie flow was ~17.4k lines — fine for
  review tooling, but document regeneration-diff workflow.
- `ExportGolang` in v0.30.0 vs the prototype's local copy may differ in
  scrub thoroughness — diff the emitted output once against the
  prototype's `flows/kuikie` if parity matters.
- Id collisions on materialize are handled by `ImportNodeRED`'s re-mint,
  but deploying both copies collides on HTTP routes — inherent A/B
  limitation, document it.
