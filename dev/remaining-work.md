# NodeRun remaining work

Audit date: 2026-12-31

This file consolidates the unresolved Devin Review threads left after the initial
NodeRun v1 stack merged. An unresolved thread does not always mean NodeRun has a
bug: some findings require changes in the upstream Dracory libraries, and some are
security or design tradeoffs that need an explicit product decision.

## 1. Fix in NodeRun first

These are NodeRun-owned correctness issues. They are small enough to fix directly
in this repository.

### 1.1 Make first-password initialization no-clobber

Finding: [Startup overwrites a newly saved password](https://github.com/dracory/noderun/pull/4#discussion_r5111289527)

Two NodeRun processes can share one empty data directory, both observe that no
password file exists, and then write different initial passwords. The later write
can replace the first password even though this is initialization rather than an
explicit password reset.

Required outcome:

- Initial password publication is no-clobber across processes.
- If another process wins the race, the losing process loads, validates, and uses
  the winning bcrypt hash instead of replacing it.
- Explicit `reset-password` remains allowed to replace an existing password.
- Add a regression test with two managers sharing one data directory.

### 1.2 Reconcile setup state with a password created by another instance

Finding: [Setup leaves other instances locked out](https://github.com/dracory/noderun/pull/4#discussion_r5111289605)

A second process that started before the first password existed can remain in
setup state even after another process completes setup. Its login handler then
redirects back to setup because its in-memory hash was never adopted.

Required outcome:

- Before serving setup or login, an unconfigured manager reconciles with the
  persisted password file.
- After a no-clobber conflict, validate and adopt the persisted bcrypt hash.
- Send the operator to login rather than looping back to setup.
- Add a regression test covering two instances sharing one data directory.

### 1.3 Make `reset-password` validate the data directory exactly like server startup

Finding: [Password reset overwrites the default installation](https://github.com/dracory/noderun/pull/5#discussion_r5110743249)

A nonempty `NODERUN_DATA_DIR` value can decode or trim to empty. Server startup
rejects that configuration, but `reset-password` currently falls back to the
default data directory and can overwrite the wrong installation's password file.

Required outcome:

- Server startup and offline password reset resolve and validate the data
  directory through the same rules.
- Invalid empty-after-decoding values fail closed with a clear error.
- Add regression tests for whitespace and encoded-empty `NODERUN_DATA_DIR` values.

### 1.4 Prevent root-run password reset from locking out the service account

Finding: [Root password reset prevents service restart](https://github.com/dracory/noderun/pull/5#discussion_r5111291425)

`reset-password` writes a new owner-only password file using the account that ran
the command. If an administrator runs it as root for a service that runs as a
non-root user, the replacement file can become unreadable to NodeRun.

Required outcome:

- Preserve the existing password file owner on the temporary replacement before
  publication, where the platform supports ownership changes; or
- Refuse the reset before writing when the command is being run by an account
  that would leave the existing service unable to read the file.
- Keep the owner-only file mode.
- Add a regression test or documented platform-specific test for the ownership
  behavior.

### 1.5 Build scoped IPv6 URLs safely

Finding: [Scoped IPv6 startup fails on port zero](https://github.com/dracory/noderun/pull/5#discussion_r5110743360)

A scoped IPv6 listen host such as `fe80::1%eth0` can bind successfully, but the
hand-built default application URL contains an unescaped `%` and fails URL parsing
when the bound ephemeral port is applied.

Required outcome:

- Build default URLs with `net.JoinHostPort` and `url.URL.String()` rather than
  string concatenation and reparsing.
- Percent-encode IPv6 zone identifiers correctly.
- Keep explicit `APP_URL` authoritative.
- Add a scoped IPv6 regression test.

### 1.6 Support first-run setup on filesystems without hard links

Finding: [Browser setup fails without hard links](https://github.com/dracory/noderun/pull/4#discussion_r5110675657)

Password initialization publishes through a temporary file plus hard-link-based
no-clobber operation. Some supported deployment filesystems, notably exFAT, do
not support hard links, so browser setup cannot save the first password even when
the directory is writable.

Required outcome:

- Provide a no-replace publication mechanism that works without hard links on
  supported platforms.
- Preserve both guarantees: another setup cannot overwrite an established
  password, and readers cannot observe a partially written password file.
- Keep explicit reset behavior separate from first initialization.
- Add a filesystem-abstraction test that simulates hard-link failure.

## 2. Decide policy before changing code

These findings are real risks, but the correct behavior depends on the intended
deployment model. Do not silently change behavior before choosing a policy.

### 2.1 Direct remote plaintext HTTP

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

### 2.2 Secure cookies behind TLS termination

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

### 2.3 Workflow access to the administrator session cookie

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

### 2.4 HTTP body read deadlines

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

## 3. Upstream Dracory library work

These should not be fixed by copying or forking library code in NodeRun. They need
changes in the owning repositories, followed by dependency updates here.

| Repository | Required work | Review finding |
| --- | --- | --- |
| `nodeadmin` | Release endpoint-router locks before invoking handlers so open WebSockets and slow requests cannot block route replacement or shutdown. | [Open WebSockets block graceful shutdown](https://github.com/dracory/noderun/pull/2#discussion_r5110338661) |
| `nodeadmin` / `noderunner` | Honor deployment cancellation or roll back activation when a webhook deploy request times out. | [Timed-out webhook deploys still start](https://github.com/dracory/noderun/pull/2#discussion_r5110284846) |
| `nodeadmin` / `noderunner` | Do not acknowledge inactive or failed restored webhooks as successfully delivered. | [Inactive webhooks falsely acknowledge delivery](https://github.com/dracory/noderun/pull/2#discussion_r5110338809) |
| `nodeadmin` / `noderunner` | Reconcile persisted deployed workflows with lease ownership after runner replacement. | [Workflows stay offline after runner replacement](https://github.com/dracory/noderun/pull/2#discussion_r5110560842) |
| `nodeadmin` endpoint router | Support terminal multi-segment wildcard HTTP trigger paths or reject them clearly at deploy time. | [Wildcard HTTP triggers fail to deploy](https://github.com/dracory/noderun/pull/2#discussion_r5110560972) |
| `neat` | Preserve and apply the configured MySQL TLS mode when constructing component DSNs. | [MySQL connections default to plaintext](https://github.com/dracory/noderun/pull/1#discussion_r5110542548) |
| `neat` / `entitystore` | Keep PostgreSQL schema metadata consistent across restart when custom schemas are used. | [PostgreSQL restart fails with custom schemas](https://github.com/dracory/noderun/pull/2#discussion_r5110460709) |
| `entitystore` / `nodestore` | Store large workflow templates within MySQL limits or reject oversized imports atomically with a clear error. | [MySQL rejects large workflow templates](https://github.com/dracory/noderun/pull/2#discussion_r5110460778) |
| `nodebase` / `nodeadmin` | If policy 2.3 chooses redaction, implement cookie/header redaction where HTTP requests are converted to workflow messages. | [Workflow messages expose admin sessions](https://github.com/dracory/noderun/pull/4#discussion_r5110215675) |

## 4. Operational behavior already documented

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

1. Fix the NodeRun-owned password initialization and reconciliation races
   (1.1-1.2) together because they share the same multi-instance behavior.
2. Fix offline recovery safety (1.3-1.4) together because both affect
   `reset-password`.
3. Fix scoped IPv6 URL construction (1.5).
4. Fix hard-link-free setup publication (1.6).
5. Decide the plaintext/TLS/cookie/session-redaction policy (2.1-2.4).
6. Open upstream PRs in the owning Dracory repositories, release them, and update
   NodeRun's dependencies.
