# Task 09 — Security policy decisions: plaintext HTTP, secure cookies, session-cookie redaction, body deadlines

Status: blocked on product decisions — decision matrix below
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

Interaction with task 01: once flow endpoints serve publicly, plaintext
exposure covers flow traffic too, not just the admin login — option (b)
becomes more disruptive and option (c) more attractive.

Implementation if (b) or (c): startup validation comparing listen host,
TLS config, and override flags; README reverse-proxy contract section;
tests for each refused/allowed combination.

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

## Decision 3 — Workflow access to the administrator session cookie

Review finding:
[workflow messages expose admin sessions](https://github.com/dracory/noderun/pull/4#discussion_r5110215675)

HTTP-trigger messages copy request headers and cookies into workflow
data. Downstream nodes can accidentally forward the reusable admin
session cookie.

Interaction with task 01 (important): today endpoints sit behind admin
auth, so **every** flow-endpoint request carries the admin session —
exposure is maximal. After task 01, most flow traffic is anonymous and
exposure shrinks, but a logged-in admin opening their own flow endpoint
in the browser still leaks the cookie into workflow data. Task 01
reduces but does not eliminate this finding.

Options:
- **a. Treat workflows as fully trusted**; document the behavior
  (status-quo formalization).
- **b. Redact NodeRun's own session cookie** from workflow messages —
  upstream work in `nodebase`/`nodeadmin` where HTTP requests become
  workflow messages; the cookie name is derivable via
  `auth.SessionCookieName(appURL)` so redaction is precise.
- **c. Opt-in compatibility switch** for flows that intentionally
  inspect cookies (can combine with b).

Implementation if (b)/(c): upstream PR in `nodebase`/`nodeadmin` at the
request→message conversion point; a `noderun`-side config to pass the
cookie name; test that `msg` headers no longer carry the session cookie
while other cookies pass through.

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

Note: Decision 4 becomes more important after task 01 — public endpoints
are internet-facing without admin auth as a filter, so *something*
should answer slowloris even if the answer is "document the proxy
requirement" (option c).

---

## Also migrated: operational note (no decision needed)

[Replacement servers lose workflow credentials](https://github.com/dracory/noderun/pull/2#discussion_r5110215842)
— expected behavior when the credential key doesn't travel with a
replacement server. Already handled by: task 07 (backup command +
`docs/backup-restore.md` must carry the warning), task 08 (env-key model
makes key custody explicit). Optional small improvement retained:
surface the same warning in the admin settings page — fold into task 07
docs work or drop; do not weaken encryption-at-rest.

## Acceptance criteria

- Each of the four decisions has a recorded choice in this file with a
  one-line rationale and date.
- Implementation work items for chosen options are either done or
  spawned into their own task files.
- README/docs updated wherever the chosen policy changes operator
  behavior.
- `dev/remaining-work.md` stays retired — no parallel tracker.
