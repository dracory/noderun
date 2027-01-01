# Task 03 — Set `global.base_url` engine context from `APP_URL`

Status: implemented 2027-01-01 in <https://github.com/dracory/noderun/pull/13>
(pending merge); re-verified at the current pin (`ResolvedContextStore` present
in noderunner v0.37.0 — analysis stands)
Priority: P1 — small change, unblocks imported flows that build absolute URLs
Source: comparison with `kuikie.com/noderun` prototype (2026-01-01)

## Background

Ported/imported Node-RED flows commonly read `global.get("base_url")` to
build absolute links (auth emails, redirects, canonical URLs, OAuth
callbacks). The kuikie.com prototype writes the deployment's `APP_URL`
into the engine's global context on every boot
(`kuikie.com/noderun/internal/controllers/admin/flows/nodeadmin.go` lines
118–131):

```go
engine.ResolvedContextStore().SetContext(
    nodebase.ContextScopeGlobal, "", "base_url",
    application.GetConfig().GetAppUrl(),
)
```

NodeRun's `app.New` (`internal/app/app_implementation.go`) does not set
this. Flows that read `base_url` get an empty/unset value, producing
relative-or-broken URLs — a silent failure that's hard to debug.

## Goal

On startup, NodeRun seeds the workflow engine's global context with the
canonical external base URL so flows can rely on `base_url`.

## Implementation plan

1. Configure the engine's persistent entity context store before
   `nodeadmin.New`, then seed `global.base_url` before nodeadmin starts
   `ResumeDeployed`; nodeadmin preserves an already configured store.
2. Log and continue if store configuration or the context write fails so
   context persistence cannot prevent the otherwise healthy application from
   starting.
3. Add a regression test that constructs the app with the standard SQLite
   test config and reads `base_url` through `engine.ResolvedContextStore()`.
4. Add a restart integration test proving a deployed function node's On Start
   script observes the changed `APP_URL`.
5. Confirm the derived `APP_URL` rewrite for listener port `0` still happens
   before `app.New`, documenting the ordering and multi-instance overwrite
   semantics near the seeding code.
6. Run focused app tests, then the repository's formatting, vet, test, lint,
   and build checks before opening the PR.

## Work items

1. In `internal/app/app_implementation.go` `New()`, after the engine is
   constructed but before `nodeadmin.New` can resume deployed workflows,
   configure the persistent context store and seed the value:

   ```go
   if err := engine.ConfigureEntityContextStore(nodeStore); err != nil {
       logger.Warn("failed to configure persistent context store", "error", err)
   }
   if err := engine.ResolvedContextStore().SetContext(
       nodebase.ContextScopeGlobal, "", "base_url",
       cfg.GetAppUrl(),
   ); err != nil {
       logger.Warn("failed to set global.base_url", "error", err)
   }
   ```

   Verified against the pinned v0.30.0 APIs (2026-01-01):
   - `engine.ResolvedContextStore()` returns `nodebase.ContextStore`
     (`noderunner/host.go` line 59); `SetContext(scope, scopeID, key
     string, value interface{}) error` — prototype call signature is exact.
   - `nodebase.ContextScopeGlobal = "global"` (`context_store.go` line 16).
   - **Ordering is load-bearing, not incidental**: nodeadmin.New
     configures the persistent entity context store on the engine only
     when `engine.ContextStore == nil`. Calling `SetContext` before
     `nodeadmin.New` without configuring the store first writes into the
     lazily-created *memory* fallback store, which nodeadmin then replaces —
     the value is silently lost. Conversely, waiting until after
     `nodeadmin.New` races its `ResumeDeployed` goroutine, whose On Start
     scripts can read context before seeding. The implementation therefore
     calls `ConfigureEntityContextStore` explicitly before `nodeadmin.New`;
     nodeadmin preserves the configured store and resume starts only after
     the seed write.
   - The entity store persists context to the DB
     (`EntityContextStore.SetContext` → `ContextValueSet`), so the value
     survives restarts and is shared by all runners on the same database —
     the last-writer-wins caveat is real for multi-instance deployments.

2. Handle the derived-URL timing problem: `main.go` fixes up `APP_URL`
   for port `0` (`useBoundPortInDerivedURL`) **after** config load but
   **before** `app.New` — verify ordering is already correct
   (`runServer`: `config.NewFromEnv` → `net.Listen` →
   `useBoundPortInDerivedURL` → `app.New`). It is; just confirm and add a
   comment if non-obvious.
3. Decide precedence semantics for multi-writer safety: the prototype
   notes "with multiple runners on one DB, all instances must agree on the
   same canonical APP_URL (last-writer-wins otherwise)". NodeRun is
   effectively single-instance per data dir, but document the caveat in
   code comment or README.
4. Add regression tests: boot `app.New` with a test config, read
   `engine.ResolvedContextStore()` global `base_url`, assert it equals
   `cfg.GetAppUrl()`; then restart with a deployed function node whose On
   Start script records the URL and assert it observes the changed
   `APP_URL`. Check existing `internal/app/*_test.go` patterns for how
   config/db are faked.

## Acceptance criteria

- After startup, a flow calling `global.get("base_url")` receives the
  configured `APP_URL` (e.g. `https://noderun.example.com`).
- Changing `APP_URL` + restart updates the value (documented
  last-writer-wins).
- Failure to set the context logs a warning but does not abort startup
  (match prototype behavior — flows may not need it).
- Unit test passes; `go vet`/`gofmt` clean.

## Risks / open questions

- Persistence confirmed: the value lands in the DB and every boot
  rewrites it — fine and intended (converges to current APP_URL), but
  document that flows editing `global.base_url` themselves will be
  overwritten on restart.
- Should NodeRun also seed other globals (`NODE_RUN_*` env-style vars)?
  Out of scope unless a concrete flow need appears.
