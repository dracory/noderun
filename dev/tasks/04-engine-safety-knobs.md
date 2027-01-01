# Task 04 — Engine safety knobs: `FileRoot` exposure + operator-configurable limits

Status: proposed — **product decision recorded 2027-01-01: unset `FileRoot`
must mean NO filesystem access at all, not unrestricted** (see Decision
section). Revised 2026-01-01 after noderunner source verification.
Priority: P1 — one real exposure (FileRoot); the rest is configurability
Source: comparison with `kuikie.com/noderun` prototype (2026-01-01)

## Decision (recorded 2027-01-01)

Owner decision: **if `FileRoot` is not set, file nodes have no access by
default.** The current upstream behavior — empty root passes paths through
unchanged (`nodebase/filex.go` `ResolveFilePath`, shared by file, fileIn,
fsIn, fsOut, watch, tail) — is unacceptable for an appliance running
imported flows. Consequences:

1. This **cannot be closed in NodeRun config alone**: there is no
   `FileRoot` value meaning "deny all" — any set path still permits
   operations inside it. The deny-by-default semantic is an **upstream
   change in `nodebase`/`noderunner`** and must land there first (same
   shape as task 01: upstream seam, release, integrate, bump go.mod).
2. Upstream must keep an explicit escape hatch for unrestricted access
   (Node-RED parity / trusted-flows deployments) — but as a deliberate
   opt-in, never the default. Suggested shape (implementer may refine):
   empty root = nodes fail with a clear "filesystem access is disabled"
   error; a configured root = confined; a separate explicit engine/host
   flag = unrestricted. Note `ResolveFilePath` today cannot distinguish
   "disabled" from "unrestricted" — both are empty — so the host seam or
   node-level check needs a real third state; do not implement it as a
   magic sentinel path.
3. Breaking-change review: kuikie prototype, nodeadmin e2e, and any
   existing consumers relying on empty=unrestricted must be audited and
   migrated deliberately; document in the upstream release notes.

## Background — verified engine defaults

Original version of this task overstated the risk. Verified against
`noderunner/engine.go` (v0.30.0):

| Knob | Engine default when unwired | Exposure in NodeRun today |
|---|---|---|
| `AllowExec` | **off** — "Default off; enabled by the consuming application" | None — exec nodes already fail closed. ✅ |
| `AllowOSEnv` | **off** — flows cannot read process env vars (protects `DB_PASSWORD`, `NODERUN_ADMIN_PASSWORD` etc. from `env.get` exfiltration) | None — already safe. ✅ |
| `MaxSteps` | `0` → `DefaultMaxSteps = 10000` per message lineage | Bounded already. ✅ |
| `MaxInflightTraversals` | `0` → `DefaultMaxInflightTraversals` | Bounded already. ✅ |
| `FileRoot` | **empty = UNRESTRICTED** — file/fileIn nodes can read/write anywhere the process can | **Real exposure.** A deployed/imported flow can read `/etc/passwd`, the data directory (including `credentials.key`!), or write arbitrary files. ❌ |

The prototype wires all of these from config
(`kuikie.com/noderun/internal/app/datastores.go` lines 247–252) with env
names in the same prefix family NodeRun already uses:
`NODERUN_ALLOW_EXEC`, `NODERUN_FILE_ROOT`, `NODERUN_MAX_STEPS`,
`NODERUN_RUNNER_ID` (`kuikie.com/noderun/internal/config/constants.go`
lines 272–283). Prototype semantics: maxSteps `0` = engine default.

## Goal

1. **Close the FileRoot exposure** — the only actual default-offender.
2. Expose the knobs as documented config so operators can deliberately
   relax them (exec nodes are legitimately needed by many Node-RED
   flows) — but never silently.
3. Log effective values at startup so the security posture is visible.

## Work items

1. **Upstream first** (`nodebase`/`noderunner`, then release + bump):
   implement the three-state filesystem access semantic per the Decision
   section — disabled by default, confined when a root is set,
   unrestricted only behind an explicit opt-in. Clear node error message
   for the disabled state (it surfaces in flow debug and deploy logs —
   this is what migrating users will hit first). Audit and migrate
   upstream tests/consumers relying on empty=unrestricted.
2. Config keys in `internal/config/` (adopt prototype names where they
   exist — cross-ecosystem consistency):
   - `NODERUN_FILE_ROOT` — **no default**. Unset = file nodes disabled
     (the decision). Set to an absolute path = confined access; create
     the directory with 0o700 if missing (lazily — see the task-08
     interaction note, now much simpler since nothing is created by
     default).
   - `NODERUN_FILE_ROOT_UNRESTRICTED` (or whatever the upstream opt-in
     is named) — explicit dangerous escape hatch; log a warning at
     startup when enabled.
   - `NODERUN_ALLOW_EXEC` — `"1"`/`true` enables exec nodes; default off
     (matches engine default — no behavior change).
   - `NODERUN_MAX_STEPS` — int; `0`/unset = engine default (10000);
     negative disables quota (document as dangerous).
   - Consider `NODERUN_MAX_INFLIGHT` for `MaxInflightTraversals` —
     include only if trivial; otherwise note as future work.
   - Consider `NODERUN_RUNNER_ID` — override the derived instance hash
     for operators who want stable identity across host changes; verify
     interaction with `instanceRunnerID` lease semantics first.
   - Do NOT expose `AllowOSEnv` as an enable knob without a deliberate
     product decision — NodeRun itself passes secrets via env vars, so
     enabling it hands them to flows. If exposed at all, document loudly.
3. Wire in `app.New` where `RunnerID`/`RunnerVersion` are set.
4. Validation: reject non-absolute `FileRoot`; reject negative
   `MaxSteps` unless explicitly documented as the disable mechanism.
5. Startup log: `logger.Info("engine limits", "exec", ...,
   "file_root", ..., "max_steps", ...)` — including the literal string
   `disabled` when no root is set so operators see the posture.
6. Docs: README config table + `.env.example`; a "Flow security posture"
   paragraph stating file nodes are disabled until a root is configured,
   with migration notes for Node-RED users (link task 07 docs).
7. Tests: config parsing; `app.New` wiring; disabled-state node failure;
   confined access inside the root; escape rejection.

## Acceptance criteria

- Default install (no `NODERUN_FILE_ROOT`): file/fileIn/fsIn/fsOut/
  watch/tail nodes fail with a clear "filesystem access disabled" error —
  regardless of target path.
- `NODERUN_FILE_ROOT=/some/dir`: file operations inside the dir succeed;
  paths escaping it (`..`, symlink escapes — `ResolveFilePath` already
  handles CWE-59) are rejected.
- Unrestricted access works only behind the explicit opt-in, which logs
  a startup warning.
- `NODERUN_ALLOW_EXEC=1` makes exec nodes work; unset they fail closed.
- Startup log shows effective values, including `file_root=disabled`.
- README + `.env.example` document all new vars and the disabled default.
- `go test ./...`, `go vet ./...` clean in both repos.

## Risks / open questions

- Disabled-by-default is a **behavior change vs. Node-RED** (which is
  unrestricted) — migration friction for any flow touching files.
  Mitigate: the disabled-state error message must say exactly how to
  enable access (`NODERUN_FILE_ROOT`); document in migration notes
  (task 07 docs).
- ~~Interaction with task 08 (lazy data directory)~~ — largely dissolved
  by the decision: nothing is created by default anymore. Only when an
  operator sets `NODERUN_FILE_ROOT` inside the data dir does the
  coupling exist, and then it is their explicit choice.
- Breaking change upstream for other consumers (kuikie prototype!) —
  the prototype currently relies on empty=unrestricted via
  `NODERUN_FILE_ROOT` config; coordinate the upstream release so its
  deployments opt in deliberately.
- Multi-instance: FileRoot is per-process local config, fine.
