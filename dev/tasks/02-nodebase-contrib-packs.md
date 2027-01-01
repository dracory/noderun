# Task 02 — Register `nodebase/contrib` node packs (and make packs configurable)

Status: proposed (re-verified 2027-01-01 at the bumped pin: `contrib`
exists in nodebase v0.32.1 — analysis stands)
Priority: P1 — quick win, real missing functionality
Source: comparison with `kuikie.com/noderun` prototype (2026-01-01)

## Background

Node packs self-register via `init()`. `nodeadmin` blank-imports only
`nodebase/builtin` (`nodeadmin/api/node_controller.go`). The kuikie.com
prototype additionally blank-imports `nodebase/contrib`, which provides
mysql, digest, feedparse, and sqlstring-format node types
(`kuikie.com/noderun/internal/controllers/admin/flows/nodeadmin.go` lines
27–28).

NodeRun's `internal/app/app_implementation.go` and `cmd/noderun/main.go`
import neither pack directly — builtin arrives transitively through
nodeadmin, but **contrib nodes are absent from the palette and cannot be
deployed**. Any imported Node-RED flow using e.g. the mysql node will fail
to deploy or show an unknown-type error.

Verified against `nodebase/contrib/contrib.go` (2026-01-01): the pack
registers exactly four node types — `digest`, `feedparse`,
`sqlstringformat`, and `mysql` (+`MySQLdatabase`). Note the package doc:
**mysql is LEGACY contrib compat only** — "the db node is the strategic
path for new flows. Do not extend it." So contrib import is justified
specifically for Node-RED migration compatibility, not as a general
feature. Also note: `go-sql-driver/mysql` is already a *direct* dependency
of noderun itself (go.mod v1.11.0), so the dependency-weight argument for
keeping contrib opt-in does not apply here — importing it costs nothing
extra in this binary.

## Goal

All node types needed for Node-RED compatibility are registered in the
NodeRun binary, with a supported way to opt packs in/out.

## Work items

1. Add blank imports in a single, obvious place — recommend a new file
   `internal/app/nodepacks.go` (package `app`) so registration is declared
   once next to wiring:

   ```go
   package app

   import (
       _ "github.com/dracory/nodebase/builtin"  // built-in node types
       _ "github.com/dracory/nodebase/contrib"  // mysql, digest, feedparse, sqlstring-format
   )
   ```

   (Keep or drop the redundant `builtin` import depending on whether
   nodeadmin's import is considered sufficient — explicit is better for a
   product binary.)

2. Check `nodebase` for other available packs beyond `builtin`/`contrib`
   (`ls D:\PROJECTs\_modules_dracory\nodebase`) and decide which belong in
   the default appliance. Community/experimental packs should NOT be
   default-on.
3. Consider a config escape hatch if pack bloat becomes a concern, e.g.
   `NODERUN_NODE_PACKS=builtin,contrib` — but only if `nodebase` supports
   selective registration; Go `init()` registration is all-or-nothing per
   imported package, so a runtime list would require build tags or a
   registry API that may not exist. Document the finding; do not build a
   fake configurability layer.
4. Update README "nodes" notes if any; verify the editor palette shows
   contrib types after restart.

## Acceptance criteria

- Fresh `noderun` start → editor palette lists contrib node types
  (mysql, digest, feedparse, sqlstring-format — verify exact names against
  `nodebase/contrib`).
- A test workflow using a contrib node type deploys successfully.
- `go build ./...` clean; no import cycles.

## Risks / open questions

- Contrib nodes may pull extra dependencies — check `go.mod` diff size.
- Some contrib nodes (mysql) need credentials + network egress; that's a
  documentation concern, not a blocker.
- If `nodebase` later adds a registration API, prefer it over blank imports.
