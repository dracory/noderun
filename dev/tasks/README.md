# NodeRun task backlog — lessons from the kuikie.com prototype

Source analysis: comparison of `kuikie.com/noderun` (first prototype, full
Blueprint app embedding the flow stack) against this standalone appliance,
performed 2026-01-01. Each file is a self-contained implementation task.

Completed tasks are removed from this directory once shipped — they remain
in git history. So far, all on 2027-01-01: **01** public flow endpoints
(nodeadmin v0.34.1 `PublicEndpoints()` seam + auth-challenge hardening,
PR #11), **02** nodebase contrib packs (PR #12), **03** `global.base_url`
seeding (PR #13), **04** engine safety knobs (upstream three-state
`FileAccessMode` in `nodebase`, deny-by-default file nodes, operator
knobs `NODERUN_FILE_ROOT`/`NODERUN_FILE_ROOT_UNRESTRICTED`/
`NODERUN_ALLOW_EXEC`/`NODERUN_MAX_STEPS`), **05** credential keyring
rotation (`NODERUN_CREDENTIALS_KEYRING` plus the offline
`rotate-credentials` command, using tagged raw-key keyring parsing added
upstream in nodestore PR #8), and **09** security policy decisions (all
four decided and implemented: split plaintext transport policy with
`NODERUN_ALLOW_INSECURE_HTTP`, tri-state `NODERUN_SECURE_COOKIES`,
admin-session-cookie redaction in flow metadata via upstream
`nodebase`/`noderunner` seam with `NODERUN_EXPOSE_ADMIN_SESSION_COOKIE`
escape hatch, and configurable `NODERUN_HTTP_WRITE_TIMEOUT_SECONDS`,
PR #16).

**Follow-up owed on tasks 04 and 09:** NodeRun's `go.mod` currently pins
nodebase/noderunner/nodeadmin to pseudo-versions (`v0.37.1-0.20270101…`)
because no upstream release contains the `FileAccessMode` and
cookie-redaction changes yet. Once upstream releases are cut (v0.38.x or
whatever the versions become), bump the pins to release tags — this is a
deliberate, owner-approved deviation from the "release tags before merge"
rule and should not linger indefinitely. Also outstanding: the kuikie
prototype consumes these libraries and relied on
empty-root-means-unrestricted; its deployments must opt in explicitly when
it next upgrades.

| # | Task | Priority | Theme |
|---|------|----------|-------|
| 06 | [Declarative Go workflows CLI](06-declarative-workflows-cli.md) | P2 | editor "Export as Go" already ships in nodeadmin — remaining gap is offline CLI (export/diff; materialize deferred) |
| 07 | [Import/export CLI, backup, runbooks](07-import-backup-runbooks.md) | P2 | editor Node-RED import/export already exists — remaining gaps are offline CLI, `noderun backup` (VACUUM INTO), and a `docs/` directory |
| 08 | [Secret management model](08-secret-management-model.md) | P0 | env-first, fail-closed, no hidden files — password side landed in f1409c4; remaining: credential-key fail-closed and lazy data dir |

## Implementation order

**File numbers are stable identifiers, not a sequence** — they reflect
discovery order. Implement in this order instead:

| Order | Task(s) | Why this position |
|---|---|---|
| 1 | **08** (remainder) | P0 architectural foundation — credential-key fail-closed + lazy data dir. |
| 2 | **07, 06** | Feature work, independent of the security line. 07 first (operator-facing backup/docs, migration audience), then 06; they share `nodestore` conversion code so keep them adjacent. |

Parallelizable: 06 and 07.

## Cross-cutting notes

- Upstream-dependent work lands in
  `nodebase`/`noderunner`/`nodestore`/`nodeadmin` first, then NodeRun's
  `go.mod` is bumped. (Task 01 showed the path: upstream seam first,
  release, then integrate.)
- Current dependency pins (2027-01-01): nodeadmin, noderunner, and
  nodebase are post-v0.37.0 pseudo-versions pending upstream releases;
  nodestore v0.38.0, entitystore v1.29.2, and neat v0.71.0 are release
  tags. Task files cite verification versions in their status lines.
- `dev/remaining-work.md` was retired on 2027-01-01: its open items
  migrated into task 09 and its completed items are recorded in git
  history. This directory is now the single tracker.
