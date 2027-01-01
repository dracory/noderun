# Task 01 — Public flow endpoint surface for `listener:"main"` nodes

Status: implemented 2027-01-01. Nodeadmin's public endpoint seam is merged
and released as `v0.34.1`; the remaining auth-challenge hardening is split
across nodebase, noderunner, and NodeRun PRs pending merge/release:
<https://github.com/dracory/nodebase/pull/1>,
<https://github.com/dracory/noderunner/pull/6>, and
<https://github.com/dracory/noderun/pull/11>. Revised 2026-01-01 after
source re-verification; re-verified 2027-01-01 against the bumped pins.
Priority: P0 — blocks real webhook/API use cases
Source: comparison with `kuikie.com/noderun` prototype (2026-01-01);
revised after re-reading `nodeadmin`/`noderunner` internals.

## Background

NodeRun mounts the entire nodeadmin handler at `/*`, and nodeadmin's
`admin.ServeHTTP` checks `IsAccessAllowed` **before** trying
`endpoints.serve` — its own comment: "checked first — after auth, so a
mounted verbatim path wins over the admin catch-all while staying behind
the same credentials" (`nodeadmin/nodeadmin.go` lines 340–356).

Consequence: every flow HTTP endpoint in NodeRun requires the admin
session cookie. That makes NodeRun unusable as an anonymous webhook
receiver, public API host, or Node-RED migration target — Node-RED's core
model is that `http-in` nodes serve anonymously and implement their own
auth inside the flow.

The current state is also internally inconsistent: NodeRun's `app.New`
already passes `EndpointBasePath: "/"`, so the editor preview shows users
root-path URLs that actually require admin login. Arguably a bug, not a
policy choice.

## The libraries already implement the correct model — inside the engine

Verification of the engine layer (2026-01-01) shows the auth problem is
**only in nodeadmin's dispatch**, not the design:

- `noderunner.WorkflowEngine.HTTPAuthenticator` authenticates requests at
  node-served listeners per-node (`submitIn auth "admin"`); nil means no
  credentials (`noderunner/engine.go` lines 118–123).
- nodeadmin wires that seam to the host auth (`nodeadmin.go` lines
  272–283) — so per-node auth already works correctly when required.
- The Node-RED model is therefore: endpoints public by default, optional
  per-node auth. nodeadmin's blanket `IsAccessAllowed` gate in
  `ServeHTTP` contradicts the engine architecture it wires itself. This
  is an **upstream design inconsistency in nodeadmin**, not merely a
  missing feature — the fix belongs upstream.

## Rejected approach: the prototype's router-swap hack

The kuikie.com prototype worked around this by building its own
`flowhttp.Router` and overwriting `engine.HTTPRouter` after `nodeadmin.New`
(`kuikie.com/noderun/internal/controllers/admin/flows/nodeadmin.go` lines
91–116). **Do not copy this**, because:

1. `nodeadmin.New` unconditionally assigns `engine.HTTPRouter =
   a.endpoints` (nodeadmin.go line 271). The swap works only because
   activation *happens* to read the field afterwards — undocumented,
   incidental ordering any upstream change can break silently.
2. Two competing routers: reserved-prefix protection (`/api`, `/editor`,
   `/dashboard`, `/css`, `/js`, `/favicon.ico` — `endpoints.go` lines
   63–70) must be duplicated or is lost, and nodeadmin's internal router
   becomes dead-but-still-mounted code that can race flows during resume.
3. It duplicates ~170 lines of matching logic that nodeadmin's
   `endpointRouter` already implements better (specificity scoring, 405
   handling, ambiguity errors instead of ServeMux panics).

## Goal — precise upstream shape

**nodeadmin change (small):** expose the existing `endpointRouter` as a
mountable public handler:

- Add to `Interface` (or as a type assertion seam): `PublicEndpoints()
  http.Handler` returning the endpoint router, plus a fallthrough
  predicate — the router must expose whether it *would* claim a request
  before serving (`Matches(r) bool` or a `ServeHTTP`-returning-bool
  variant), because **fallthrough composition is the crux**: unmatched
  paths must fall through to the admin catch-all, and a router that 404s
  internally cannot precede `/*` without this API.
- `engine.HTTPRouter = a.endpoints` wiring stays untouched — single
  registration point, no swap. Reserved-prefix enforcement, specificity
  matching, 405 semantics, and per-node auth via `HTTPAuthenticator` all
  keep working.
- Non-breaking: `admin.ServeHTTP` keeps dispatching endpoints after auth
  for existing consumers; the public mount is purely additive (hosts that
  mount it publicly must then NOT also let requests fall through into
  admin's post-auth endpoint dispatch — document that mounting publicly
  makes the in-admin dispatch unreachable-by-construction or shadowed).

**NodeRun change:** mount `admin.PublicEndpoints()` in
`internal/routes/router.go` outside/before the authenticated admin
catch-all, using the fallthrough predicate to delegate unmatched paths to
`admin.ServeHTTP`. The auth routes (`/api/auth/*`) are already registered
before `/*` in the rtr router and the endpoint router already rejects
`/api` prefixes, so flow routes cannot shadow auth.

## Implementation plan

1. Land the upstream seam in `nodeadmin` first: export a public endpoint
   handler interface with `ServeHTTP` plus `Matches(*http.Request) bool`,
   implement it on the existing `endpointRouter`, and expose it as
   `PublicEndpoints()` from the admin instance. `Matches` means "would
   claim this request", including a path match with the wrong method, so
   public mounting preserves the router's existing 405 behavior.
2. Keep all endpoint registration exactly where it is
   (`engine.HTTPRouter = a.endpoints`). Add nodeadmin tests for anonymous
   public serving, unmatched fallthrough detection, method-mismatch 405,
   wildcard path values, reserved prefixes, and unregister behavior.
3. In NodeRun, replace the direct admin catch-all handler with a small
   composition handler: matching public endpoint requests serve without
   admin authentication; every other request delegates unchanged to
   `admin.ServeHTTP`, which still applies login/auth first.
4. Add NodeRun router tests proving an unauthenticated request reaches a
   mounted public endpoint, unmatched paths still require authentication,
   and authenticated admin behavior is unchanged.
5. Document the security model in the README, including the warning that
   deployed flow endpoints are public by default, `submitIn auth "admin"`
   still uses NodeRun credentials, custom auth belongs in the flow, and
   internet-facing installations should use a reverse proxy/TLS and their
   own rate limiting.
6. Verify both repositories with gofmt, tests, vet, and lint. Until a new
   nodeadmin release exists, NodeRun integration pins the upstream PR
   commit as a Go pseudo-version so CI is reproducible; replace that pin
   with the tagged release once nodeadmin is released.

## Work items

1. In `nodeadmin` (`D:\PROJECTs\_modules_dracory\nodeadmin`):
   - Export the public endpoint handler seam (`PublicEndpoints()` +
     match/fallthrough API) on `Interface`.
   - Decide and document the double-mount semantics: when the host mounts
     endpoints publicly, in-admin post-auth dispatch still exists but is
     shadowed — confirm no behavior regression for existing consumers.
   - Verify websocket upgrades to node endpoints still work through the
     public mount (hijacking must pass through the outer middleware —
     NodeRun's `websocketSessionTracking` and gzip already special-case
     `Upgrade: websocket`).
   - Tests: public serve without auth, fallthrough delegation, reserved
     prefixes still rejected, 405 behavior, param capture.
2. In NodeRun (`internal/routes/router.go`):
   - Compose: auth routes → public endpoint handler (with fallthrough) →
     admin catch-all.
   - Confirm middleware ordering: gzip/logger/recovery apply to public
     endpoints too; websocket tracking only engages for authenticated
     sessions (already conditional).
3. Docs: README "Flow HTTP endpoints" section — endpoints are public by
   default; per-node auth (`submitIn auth "admin"`) uses NodeRun admin
   credentials; flows needing custom auth implement it in-flow. Note the
   rate-limiting gap (public endpoints currently have none — future work,
   reverse-proxy guidance for now).
4. Use the released `nodeadmin v0.34.1` dependency.
5. In `nodebase`, add the optional structural
   `HTTPAuthChallengeAllowed(*http.Request) bool` host seam. Absent means
   preserve the historical always-challenge behavior.
6. In `noderunner`, expose `WorkflowEngine.HTTPAuthChallengePolicy` and
   implement the nodebase seam, defaulting to allowed when unset.
7. In NodeRun, wire the challenge policy to the same transport policy that
   governs Basic credential acceptance, so plaintext remote or untrusted
   proxied requests fail closed without a Basic credential prompt.

## Acceptance criteria

- A deployed workflow with an `httpTrigger` node (`listener:"main"`,
  path `/hello`) serves `GET /hello` **without** a session cookie.
- A `submitIn` node with `auth "admin"` still requires valid NodeRun
  admin credentials and stamps `msg.submit.submittedBy`.
- Failed node authentication emits a Basic challenge only on transports
  where NodeRun would accept Basic credentials (TLS, direct loopback, or
  a trusted HTTPS proxy hop); plaintext remote/proxied plaintext requests
  receive 401 without the credential prompt.
- No flow route can claim `/api/*`, `/editor`, `/dashboard`, `/css`,
  `/js`, `/favicon.ico` (registration-time error).
- Unmatched paths fall through to the admin/editor correctly; admin UI
  unchanged for authenticated users.
- Undeploy/redeploy cycles register/unregister cleanly across restarts
  (resume path uses the same single router).
- `go test ./...`, `go vet ./...`, `gofmt -l .` clean in both repos.

## Risks / open questions

- Security posture change: previously everything was behind auth by
  accident; after this change a carelessly deployed flow exposes public
  endpoints. Mitigate with: README warning, editor endpoint list already
  visible in nodeadmin, and consider a startup log line listing public
  mounted routes.
- Public endpoints get no login-rate-limiting or CSRF protection — they
  are flow territory by design (Node-RED parity), but document it.
- Verify nothing else (dashboard hub, realtime bridge) depends on
  endpoint dispatch happening inside the admin handler — initial read
  suggests they use their own paths, but confirm before upstream merge.
