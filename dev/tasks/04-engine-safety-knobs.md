# Task 04 — Engine safety knobs: `FileRoot` exposure + operator-configurable limits

Status: proposed (revised 2026-01-01 after noderunner source verification)
Priority: P1 — one real exposure (FileRoot); the rest is configurability
Source: comparison with `kuikie.com/noderun` prototype (2026-01-01)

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

1. Config keys in `internal/config/` (adopt prototype names exactly —
   cross-ecosystem consistency, and they're already in the `NODERUN_`
   prefix):
   - `NODERUN_FILE_ROOT` — default: `<data-dir>/files` (created with
     0o700 if missing). This is the behavior change: file nodes confined
     to a subdirectory of the data dir instead of the whole filesystem.
     Operators needing broader access set it explicitly.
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
2. Wire in `app.New` where `RunnerID`/`RunnerVersion` are set.
3. Validation: reject non-absolute `FileRoot`; create the default
   directory with owner-only permissions; reject negative `MaxSteps`
   unless explicitly documented as the disable mechanism.
4. Startup log: `logger.Info("engine limits", "exec", ...,
   "file_root", ..., "max_steps", ...)`.
5. Docs: README config table + `.env.example`; a short "Flow security
   posture" paragraph explaining the defaults.
6. Tests: config parsing; `app.New` wiring; FileRoot default creation.

## Acceptance criteria

- Default install: a file-read node pointed at the data directory or
  `/etc/passwd` fails; one pointed inside `<data-dir>/files` works.
- `NODERUN_ALLOW_EXEC=1` makes exec nodes work; unset they fail closed.
- Startup log shows effective values.
- README + `.env.example` document all new vars.
- `go test ./...`, `go vet ./...` clean.

## Risks / open questions

- Confining FileRoot by default is a **behavior change vs. Node-RED**
  (which is unrestricted) — migration friction for flows that read files
  elsewhere. Mitigate: clear error message from the engine already
  exists? verify; document in migration notes (Task 07 docs).
- `<data-dir>/files` inside the data dir means flow-written files land in
  the backup scope — arguably correct, but note it in backup docs.
- **Interaction with task 08 (lazy data directory)**: defaulting FileRoot
  into the data dir re-couples the filesystem dependency task 08 item 2
  is trying to remove. Options: make the FileRoot default lazy too
  (create only when a file node first needs it), or accept the file root
  as the single sanctioned use of the data dir. Resolve when
  implementing; do not silently reintroduce unconditional creation.
- Multi-instance: FileRoot is per-process local config, fine.
