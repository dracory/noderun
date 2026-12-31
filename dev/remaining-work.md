# NodeRun remaining work

Audit date: 2026-12-31

This file consolidates the unresolved Devin Review threads left after the initial
NodeRun v1 stack merged. An unresolved thread does not always mean NodeRun has a
bug: some findings require changes in the upstream Dracory libraries, and some are
security or design tradeoffs that need an explicit product decision.

The NodeRun-owned password initialization, multi-instance reconciliation,
offline recovery, scoped IPv6 URL, and hard-link-free publication findings have
been addressed. The MySQL TLS upstream finding is fixed in `neat` v0.69.0, and
terminal multi-segment wildcard HTTP trigger paths are rejected clearly at deploy
time by `nodeadmin`'s endpoint router. Those completed entries are no longer
tracked here.

## 1. Decide policy before changing code

These findings are real risks, but the correct behavior depends on the intended
deployment model. Do not silently change behavior before choosing a policy.

### 1.1 Direct remote plaintext HTTP

Findings:

- [Remote login allows cleartext credentials](https://github.com/dracory/noderun/pull/4#discussion_r5110556623)
- [Direct remote login lacks transport encryption](https://github.com/dracory/noderun/pull/4#discussion_r5111289743)

NodeRun currently permits password authentication over direct non-loopback HTTP
after a password is configured. That is unsafe on an untrusted network, but it is
also a common container or reverse-proxy deployment shape where plaintext HTTP is
intentionally confined to a trusted local network.

Decision needed:

- Keep the current documented warning-only behavior;
- Refuse remote plaintext login unless TLS is configured or an explicit insecure
  override is set; or
- Add separate trusted reverse-proxy and direct-remote policies.

### 1.2 Secure cookies behind TLS termination

Finding: [Admin cookies lack Secure behind TLS termination](https://github.com/dracory/noderun/pull/4#discussion_r5110675821)

When a TLS-terminating proxy forwards HTTP but forwarding headers are not trusted
and `APP_URL` remains HTTP, NodeRun cannot know that the browser-facing URL is
HTTPS. Setting `Secure` unconditionally would break legitimate plain-HTTP local
installations; not setting it can expose cookies if the same host is later visited
over HTTP.

Decision needed:

- Require operators to set `APP_URL=https://...` or trusted proxy settings; or
- Add an explicit `NODERUN_SECURE_COOKIES` override; or
- Change the default after defining the supported reverse-proxy contract.

### 1.3 Workflow access to the administrator session cookie

Finding: [Workflow messages expose admin sessions](https://github.com/dracory/noderun/pull/4#discussion_r5110215675)

HTTP trigger messages copy request headers and cookies into workflow data. In v1,
workflows are trusted administrator-authored code, but downstream nodes can still
forward the reusable admin session accidentally.

Decision needed:

- Treat workflows as fully trusted and document the behavior;
- Redact NodeRun's own session cookie from workflow messages in `nodebase` or
  `nodeadmin`; or
- Add an opt-in compatibility switch for flows that intentionally inspect
  cookies.

### 1.4 HTTP body read deadlines

Findings:

- [Missing HTTP body read deadline](https://github.com/dracory/noderun/pull/1#discussion_r5110451365)
- [Shared webhook bodies lack read deadlines](https://github.com/dracory/noderun/pull/2#discussion_r5110461029)

A fixed server-wide body deadline protects slowloris-style exposure but can break
long-running workflow endpoints and WebSocket-like traffic. The initial version
therefore omitted one fixed global deadline.

Decision needed:

- Add configurable server read/write timeouts with workflow-safe defaults;
- Expose per-endpoint timeout controls in `nodeadmin`/HTTP trigger nodes; or
- Keep the current tradeoff and document the required reverse-proxy protection.

## 2. Upstream Dracory library work

These should not be fixed by copying or forking library code in NodeRun. They need
changes in the owning repositories, followed by dependency updates here.

| Repository | Required work | Review finding |
| --- | --- | --- |
| `nodeadmin` | Release endpoint-router locks before invoking handlers so open WebSockets and slow requests cannot block route replacement or shutdown. | [Open WebSockets block graceful shutdown](https://github.com/dracory/noderun/pull/2#discussion_r5110338661) |
| `nodeadmin` / `noderunner` | Honor deployment cancellation or roll back activation when a webhook deploy request times out. | [Timed-out webhook deploys still start](https://github.com/dracory/noderun/pull/2#discussion_r5110284846) |
| `nodeadmin` / `noderunner` | Do not acknowledge inactive or failed restored webhooks as successfully delivered. | [Inactive webhooks falsely acknowledge delivery](https://github.com/dracory/noderun/pull/2#discussion_r5110338809) |
| `nodeadmin` / `noderunner` | Reconcile persisted deployed workflows with lease ownership after runner replacement. | [Workflows stay offline after runner replacement](https://github.com/dracory/noderun/pull/2#discussion_r5110560842) |
| `neat` / `entitystore` | Keep PostgreSQL schema metadata consistent across restart when custom schemas are used. | [PostgreSQL restart fails with custom schemas](https://github.com/dracory/noderun/pull/2#discussion_r5110460709) |
| `entitystore` / `nodestore` | Store large workflow templates within MySQL limits or reject oversized imports atomically with a clear error. | [MySQL rejects large workflow templates](https://github.com/dracory/noderun/pull/2#discussion_r5110460778) |
| `nodebase` / `nodeadmin` | If policy 1.3 chooses redaction, implement cookie/header redaction where HTTP requests are converted to workflow messages. | [Workflow messages expose admin sessions](https://github.com/dracory/noderun/pull/4#discussion_r5110215675) |

## 3. Operational behavior already documented

Finding: [Replacement servers lose workflow credentials](https://github.com/dracory/noderun/pull/2#discussion_r5110215842)

This is expected when the credential encryption key is not carried to a
replacement server. It is not a code defect by itself. Operators must either back
up the complete data directory, including `credentials.key`, or provide a stable
`NODERUN_CREDENTIALS_KEY`. The README already documents the data-directory backup
requirement.

Possible small improvement: surface the same warning during first-run setup or in
the admin settings page, but do not weaken encryption-at-rest to make migration
easier.

## Suggested implementation order

1. Decide the plaintext/TLS/cookie/session-redaction policy (1.1-1.4).
2. Open upstream PRs in the owning Dracory repositories, release them, and update
   NodeRun's dependencies.
