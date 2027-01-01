# NodeRun task backlog — lessons from the kuikie.com prototype

Source analysis: comparison of `kuikie.com/noderun` (first prototype, full
Blueprint app embedding the flow stack) against this standalone appliance,
performed 2026-01-01. Each file is a self-contained implementation task.

Completed tasks are removed from this directory once shipped — they remain
in git history. So far: **01** public flow endpoints (nodeadmin v0.34.1
`PublicEndpoints()` seam + auth-challenge hardening, PR #11), **02**
nodebase contrib packs (PR #12), **03** `global.base_url` seeding
(PR #13), and **04** engine safety knobs (upstream three-state
`FileAccessMode` in `nodebase`, deny-by-default file nodes, operator
knobs `NODERUN_FILE_ROOT`/`NODERUN_FILE_ROOT_UNRESTRICTED`/
`NODERUN_ALLOW_EXEC`/`NODERUN_MAX_STEPS`) — all 2027-01-01.

**Follow-up owed on task 04:** NodeRun's `go.mod` currently pins
nodebase/noderunner/nodeadmin to pseudo-versions (`v0.37.1-0.20270101…`)
because no upstream release contains the `FileAccessMode` change yet.
Once upstream releases are cut (v0.38.x or whatever the versions become),
bump the pins to release tags — this is a deliberate, owner-approved
deviation from the "release tags before merge" rule and should not
linger indefinitely. Also outstanding: the kuikie prototype consumes
these libraries and relied on empty-root-means-unrestricted; its
deployments must opt in explicitly when it next upgrades.

| # | Task | Priority | Theme |
|---|------|----------|-------|
| 05 | [Credential keyring rotation](05-credential-keyring-audit.md) | P1 | plaintext audit + rotation primitives already exist in nodestore — remaining work is keyring config + `rotate-credentials` CLI plumbing; downstream of 08 |
| 06 | [Declarative Go workflows CLI](06-declarative-workflows-cli.md) | P2 | editor "Export as Go" already ships in nodeadmin — remaining gap is offline CLI (export/diff; materialize deferred) |
| 07 | [Import/export CLI, backup, runbooks](07-import-backup-runbooks.md) | P2 | editor Node-RED import/export already exists — remaining gaps are offline CLI, `noderun backup` (VACUUM INTO), and a `docs/` directory |
| 08 | [Secret management model](08-secret-management-model.md) | P0 | env-first, fail-closed, no hidden files — password side landed in f1409c4; remaining: credential-key fail-closed, lazy data dir, task 05 rebase |
| 09 | [Security policy decisions](09-security-policy-decisions.md) | P1 | decision-gated: plaintext HTTP, secure cookies, session-cookie redaction, body deadlines — migrated from retired `dev/remaining-work.md`; interactions updated for post-task-01 reality |

## Implementation order

**File numbers are stable identifiers, not a sequence** — they reflect
discovery order. Implement in this order instead:

| Order | Task(s) | Why this position |
|---|---|---|
| 1 | **09** (decisions only) | Cheap — four product decisions, no code. Now more urgent, not less: task 01 shipped without waiting, so plaintext/cookie/deadline questions are live production behavior, not hypotheticals. |
| 2 | **08** (remainder) | P0 architectural foundation — credential-key fail-closed + lazy data dir. Reshapes 05; must precede it. |
| 3 | **05** | Downstream of 08 per its rebase section — rotation command prints env config in the env-only model. |
| 4 | **07, 06** | Feature work, independent of the security line. 07 first (operator-facing backup/docs, migration audience), then 06; they share `nodestore` conversion code so keep them adjacent. |

Parallelizable: 06/07 with 05 once 08 is done.

## Cross-cutting notes

- Tasks 04, 05 and parts of 09 require upstream changes in
  `nodebase`/`noderunner`/`nodestore`/`nodeadmin`; those live in sibling
  repos under `D:\PROJECTs\_modules_dracory\` and should land there
  first, then bump NodeRun's `go.mod`. (Task 01 showed the path:
  upstream seam first, release, then integrate.) Note the kuikie
  prototype is a downstream consumer affected by task 04's breaking
  `FileRoot` semantic change — coordinate.
- Current dependency pins (2027-01-01): nodeadmin v0.37.0, noderunner
  v0.37.0, nodestore v0.37.0, nodebase v0.37.0, entitystore v1.29.2,
  neat v0.71.0. Task files cite verification versions in their status
  lines.
- `dev/remaining-work.md` was retired on 2027-01-01: its open items
  migrated into task 09 and its completed items are recorded in git
  history. This directory is now the single tracker.
