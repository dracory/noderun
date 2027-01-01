# NodeRun task backlog — lessons from the kuikie.com prototype

Source analysis: comparison of `kuikie.com/noderun` (first prototype, full
Blueprint app embedding the flow stack) against this standalone appliance,
performed 2026-01-01. Each file is a self-contained implementation task.

| # | Task | Priority | Theme |
|---|------|----------|-------|
| 01 | [Public flow endpoint surface](01-public-flow-endpoints.md) | ~~P0~~ ✅ done | **Implemented 2027-01-01** — nodeadmin v0.34.1 `PublicEndpoints()` seam + nodebase v0.34.0/noderunner v0.34.1 auth-challenge hardening; integration in noderun commit f8fb490 / PR #11 |
| 02 | [Register `nodebase/contrib` packs](02-nodebase-contrib-packs.md) | P1 | contrib nodes (digest, feedparse, sqlstringformat, legacy mysql) missing — verified member list; mysql driver already a direct dep (revised 2026-01-01) |
| 03 | [Set `global.base_url` from `APP_URL`](03-global-base-url.md) | P1 | API + ordering verified against v0.30.0 — must run after `nodeadmin.New` or the value lands in the replaced memory store |
| 04 | [Engine safety knobs](04-engine-safety-knobs.md) | P1 | revised: `AllowExec`/`AllowOSEnv`/`MaxSteps` already safe by default — the one real exposure is unrestricted `FileRoot` |
| 05 | [Credential keyring rotation](05-credential-keyring-audit.md) | P1 | revised: plaintext audit + rotation primitives already exist in nodestore — remaining work is keyring config + `rotate-credentials` CLI plumbing |
| 06 | [Declarative Go workflows CLI](06-declarative-workflows-cli.md) | P2 | revised: editor "Export as Go" already ships in nodeadmin v0.30.0 — remaining gap is offline CLI (export/diff; materialize deferred) |
| 07 | [Import/export CLI, backup, runbooks](07-import-backup-runbooks.md) | P2 | revised: editor Node-RED import/export already exists — remaining gaps are offline CLI, `noderun backup` (VACUUM INTO), and a `docs/` directory |
| 08 | [Secret management model](08-secret-management-model.md) | P0 | env-first, fail-closed, no hidden files — password side landed in f1409c4; remaining: credential-key fail-closed, lazy data dir, task 05 rebase |
| 09 | [Security policy decisions](09-security-policy-decisions.md) | P1 | decision-gated: plaintext HTTP, secure cookies, session-cookie redaction, body deadlines — migrated from retired `dev/remaining-work.md` |

## Implementation order

**File numbers are stable identifiers, not a sequence** — they reflect
discovery order. Implement in this order instead:

| Order | Task(s) | Why this position |
|---|---|---|
| 1 | **09** (decisions only) | Cheap — four product decisions, no code. Gates design choices in 01 (public endpoints change the plaintext/cookie/deadline calculus) and unblocks everything else security-shaped. |
| 2 | **02, 03** | Independent quick wins; can land any time, ideal warm-up or parallel work. |
| 3 | **08** (remainder) | P0 architectural foundation — credential-key fail-closed + lazy data dir. Reshapes 05 and interacts with 04's FileRoot default; must precede both. |
| ~~4~~ | **01** ✅ | Done 2027-01-01 ahead of order — landed without waiting on 09's decisions; decisions 1/3/4 in task 09 should now be re-read in post-01 reality (public endpoints already exist). |
| 5 | **04** | After 08 so the FileRoot/data-dir coupling question is already resolved. |
| 6 | **05** | Downstream of 08 per its rebase section — rotation command prints env config in the env-only model. |
| 7 | **07, 06** | Feature work, independent of the security line. 07 first (operator-facing backup/docs, migration audience), then 06; they share `nodestore` conversion code so keep them adjacent. |

Parallelizable: 02/03 with anything; 06/07 with the 04/05 line once 08
is done.

## Cross-cutting notes

- Tasks 01 and 05 may require upstream changes in `nodeadmin`/`nodestore`;
  those live in sibling repos under `D:\PROJECTs\_modules_dracory\` and
  should land there first, then bump NodeRun's `go.mod`.
- Every task lists prototype file references under
  `D:\PROJECTs\kuikie.com\noderun\` for direct comparison.
- `dev/remaining-work.md` was retired on 2027-01-01: its open items
  migrated into task 09 and its completed items are recorded in git
  history. This directory is now the single tracker.
