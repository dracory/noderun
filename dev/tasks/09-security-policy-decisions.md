# Task 09 — Security policy decisions: plaintext HTTP, secure cookies, session-cookie redaction, body deadlines

Status: in progress — decisions recorded on 2027-01-01; implementation underway
Priority: P1 — security posture; interacts with tasks 01 and 08
Source: migrated from `dev/remaining-work.md` (Devin Review audit,
2026-12-31) on 2027-01-01; that file was retired into the tasks
directory — review-thread links preserved below.

## How to use this task

Each section is a **decision**, not yet an implementation. Pick an
option per section (they are mostly independent), record the choice in
this file, and only then schedule the implementation work items listed
under the chosen option. Do not silently change behavior before
deciding — the current tradeoffs were deliberate.

---

## Decision 1 — Direct remote plaintext HTTP

Review findings:
[remote login allows cleartext credentials](https://github.com/dracory/noderun/pull/4#discussion_r5110556623),
[direct remote login lacks transport encryption](https://github.com/dracory/noderun/pull/4#discussion_r5111289743)

NodeRun permits admin password authentication over direct non-loopback
HTTP once the hash is configured. Unsafe on untrusted networks, but a
common legitimate shape for containers and TLS-terminating proxies.

Options:
- **a. Keep warning-only** (current behavior; documented in README).
- **b. Refuse remote plaintext login** unless TLS is configured or an
  explicit insecure override (e.g. `NODERUN_ALLOW_INSECURE_HTTP=true`)
  is set.
- **c. Split policies**: trusted reverse-proxy mode
  (`NODERUN_TRUST_PROXY=true` already exists) vs direct-remote mode,
  each with its own rule.

Interaction with completed task 01: flow endpoints now serve publicly
(shipped 2027-01-01), so plaintext exposure already covers flow traffic,
not just the admin login — option (b) is disruptive to deployed flows
and option (c) is the more realistic shape.

**Decision (2027-01-01): c — split policies.** Trusted reverse-proxy mode
(`NODERUN_TRUST_PROXY=true`) remains supported for TLS-terminated plaintext
backends. Direct remote plaintext admin password login is refused unless the
explicit dangerous override `NODERUN_ALLOW_INSECURE_HTTP=true` is set; TLS and
direct loopback remain allowed. Public flow endpoints are not startup-blocked:
a container cannot know whether its published host port is loopback-only, so
enforcement belongs at the credential-use boundary rather than in a startup
bind-address check.

Implementation: reuse the secure-transport classifier already used for Basic
auth for login POSTs, add the explicit insecure override, improve startup
warnings and the README reverse-proxy contract, and test refused/allowed direct,
loopback, TLS, proxy, and override combinations.

## Decision 2 — Secure cookies behind TLS termination

Review finding:
[admin cookies lack Secure behind TLS termination](https://github.com/dracory/noderun/pull/4#discussion_r5110675821)

When a TLS-terminating proxy forwards plain HTTP and forwarding headers
are not trusted (or `APP_URL` is still `http://`), NodeRun cannot know
the browser-facing URL is HTTPS. `Secure` unconditionally breaks
legitimate plain-HTTP local installs; omitting it can expose cookies if
the host is later visited over HTTP.

Options:
- **a. Require operators to set `APP_URL=https://...`** and/or trusted
  proxy settings (documentation-only fix).
- **b. Add explicit `NODERUN_SECURE_COOKIES` override** (tri-state:
  unset = derive from APP_URL as today, `true`, `false`).
- **c. Change the default** after defining the reverse-proxy contract
  from Decision 1.

Note: cookie `Secure` is currently derived from `APP_URL` scheme in
`app.New` (`SecureCookies` option). Option (b) is cheap, orthogonal to
Decision 1, and covers the common misconfiguration — recommend (b) plus
the documentation part of (a).

**Decision (2027-01-01): b plus the documentation part of a.** Add tri-state
`NODERUN_SECURE_COOKIES`: unset keeps automatic secure-cookie derivation,
`true` forces `Secure`, and `false` forces it off for controlled development
or legacy plain-HTTP deployments. Operators should still prefer correct
`APP_URL=https://...` and trusted-proxy configuration over the override.

Implementation: config parsing/validation, auth-manager override plumbing,
README operator guidance, and tests for unset/true/false behavior.

## Decision 3 — Workflow access to the administrator session cookie

Review finding:
[workflow messages expose admin sessions](https://github.com/dracory/noderun/pull/4#discussion_r5110215675)

HTTP-trigger messages copy request headers and cookies into workflow
data. Downstream nodes can accidentally forward the reusable admin
session cookie.

Interaction with completed task 01 (important): endpoints are now public
(shipped 2027-01-01), so most flow traffic is anonymous and the exposure
has already shrunk from its maximal pre-01 state (when every endpoint
request was admin-authenticated). What remains: a logged-in admin
opening their own flow endpoint in the browser still leaks the session
cookie into workflow data, because the browser attaches it automatically.
The redaction decision below is exactly about that residual case.

Options:
- **a. Treat workflows as fully trusted**; document the behavior
  (status-quo formalization).
- **b. Redact NodeRun's own session cookie** from workflow messages —
  upstream work in `nodebase`/`nodeadmin` where HTTP requests become
  workflow messages; the cookie name is derivable via
  `auth.SessionCookieName(appURL)` so redaction is precise.
- **c. Opt-in compatibility switch** for flows that intentionally
  inspect cookies (can combine with b).

**Decision (2027-01-01): b plus c.** Redact NodeRun's own authenticated
session cookie from workflow messages by default, because the cookie name is
precisely derivable and no legitimate flow needs a reusable admin credential.
Add `NODERUN_EXPOSE_ADMIN_SESSION_COOKIE=true` as an explicit compatibility
escape hatch for flows that intentionally inspect that cookie.

Implementation: upstream `nodebase` redacts configured cookie names from
`httpTrigger` request metadata (both flattened `req.headers`, raw header
metadata, and `req.cookies`) while preserving other cookies. Upstream
`noderunner` exposes an engine-level redacted-cookie-name seam through the
optional host method consumed by `nodebase`. NodeRun wires the derived
`auth.SessionCookieName(APP_URL)` unless the compatibility escape hatch is
enabled. No `nodeadmin` change is needed because the conversion point is in
`nodebase`.

## Decision 4 — HTTP body read deadlines

Review findings:
[missing HTTP body read deadline](https://github.com/dracory/noderun/pull/1#discussion_r5110451365),
[shared webhook bodies lack read deadlines](https://github.com/dracory/noderun/pull/2#discussion_r5110461029)

A fixed server-wide body deadline protects against slowloris-style
exposure but can break long-running workflow endpoints and websocket
traffic — the reason v1 omitted one (see the comment in
`internal/routes/router.go`).

Options:
- **a. Configurable server read/write timeouts** with workflow-safe
  defaults (long or disabled), operator-tightenable.
- **b. Per-endpoint timeout controls** in `nodeadmin`/HTTP trigger
  nodes — upstream work, finer-grained, larger effort.
- **c. Keep the tradeoff**; document required reverse-proxy protection
  (nginx/caddy/Cloudflare timeouts) as the supported answer.

Note: Decision 4 is no longer hypothetical — public endpoints shipped
with task 01 (2027-01-01) and are internet-facing without admin auth as
a filter, so *something* should answer slowloris even if the answer is
"document the proxy requirement" (option c).

**Decision (2027-01-01): a — configurable server timeouts with workflow-safe
defaults.** Keep the existing 30-second whole-request read deadline (operator
configurable, including disabled) and add a disabled-by-default write deadline.
A finite write deadline can cancel legitimate long-polling flow responses, so
operators must opt into it deliberately; reverse proxies remain recommended for
internet-facing throttling and additional timeout layers.

Implementation: `NODERUN_HTTP_WRITE_TIMEOUT_SECONDS`, validation, server
plumbing, README documentation, and tests. The read-timeout half is already
implemented as `NODERUN_HTTP_READ_TIMEOUT_SECONDS`.

---

## Also migrated: operational note (no decision needed)

[Replacement servers lose workflow credentials](https://github.com/dracory/noderun/pull/2#discussion_r5110215842)
— expected behavior when the credential key doesn't travel with a
replacement server. Already handled by: task 07 (backup command +
`docs/backup-restore.md` must carry the warning), task 08 (env-key model
makes key custody explicit). Optional small improvement retained:
surface the same warning in the admin settings page — fold into task 07
docs work or drop; do not weaken encryption-at-rest.

## Implementation plan

1. Record the four decisions in this file (done above, 2027-01-01).
2. Land the upstream redaction seam:
   - `nodebase`: optional host cookie-redaction seam plus `httpTrigger`
     metadata filtering and regression tests.
   - `noderunner`: engine configuration field and host method exposing the
     redacted cookie names.
3. Implement NodeRun policy in this repository:
   - plaintext admin-login refusal with `NODERUN_ALLOW_INSECURE_HTTP`;
   - tri-state `NODERUN_SECURE_COOKIES`;
   - `NODERUN_EXPOSE_ADMIN_SESSION_COOKIE` compatibility escape hatch;
   - `NODERUN_HTTP_WRITE_TIMEOUT_SECONDS` beside the existing read timeout;
   - README/`.env.example` operator documentation.
4. Bump NodeRun's upstream pseudo-version pins to commits containing the two
   upstream seams, then run `go test ./...`, `go test -race ./...`, `go vet
   ./...`, `golangci-lint run ./...`, and the release-shaped build.
5. Open upstream PRs first and one NodeRun integration PR; leave all merges
   and upstream release tagging to the owner.

## Acceptance criteria

- Each of the four decisions has a recorded choice in this file with a
  one-line rationale and date.
- Implementation work items for chosen options are either done or
  spawned into their own task files.
- README/docs updated wherever the chosen policy changes operator
  behavior.
- `dev/remaining-work.md` stays retired — no parallel tracker.
