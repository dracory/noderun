# Task 08 — Secret management model: env-first, fail-closed, no hidden files

Status: implemented, pending PR review (revised 2027-01-01; password side
originally landed in commit f1409c4 "feat: require provisioned admin password
hashes")
Priority: P0 — architectural decision; blocks/reshapes task 05
Source: first-run UX review + comparison with `kuikie.com/noderun` prototype

## Decisions (resolved)

The following decisions, open in the original draft, are now **made and
landed** (commit f1409c4 and related):

1. **Password storage: option (c), env-only.** `NODERUN_ADMIN_PASSWORD_HASH`
   is required; `auth.NewManager` errors at startup without it
   (`internal/auth/manager.go`). There is no `admin-password` file, no
   browser setup flow, no setup token — the entire setup ceremony is
   eliminated, not redesigned.
2. **Onboarding UX is the provisioning flow itself**: `noderun
   hash-password` (interactive prompt or stdin) → operator places hash in
   env/`.env` → start → log in. The startup error message when the hash
   is missing is part of the UX and must stay actionable.
3. **`NODERUN_ADMIN_PASSWORD` (plaintext bootstrap) is dropped** — setting
   it now fails startup with a migration message
   (`app_implementation.go` lines 100–102).
4. **`reset-password` is dead** — kept only as a shim that errors with
   instructions pointing at `hash-password` (`cmd/noderun/main.go`).
   Decide a release when the shim is removed entirely.
5. **Original item 2 (console setup-URL token) is rejected** — moot,
   because there is no browser setup. Additional reason not in the
   original draft: console output lands persistently in
   `journalctl`/`docker logs`, making a URL token arguably *worse* than
   the owner-only file it replaced.

Bonus outcome, not in the original draft: this model **deletes most of
`dev/remaining-work.md` section 1**. Items 1.1–1.4 and 1.6 are all
password-file/setup-token races (no-clobber publication, ownership
preservation, hard-link-free filesystems, data-dir validation for
recovery). With no password file there is nothing to race. Item 1.5
(scoped IPv6 URLs) is unrelated and survives.

## What is already done

- Auth manager: provisioned-hash-only, in-memory sessions, no filesystem
  dependency (`internal/auth/manager.go`).
- `noderun hash-password` CLI; `reset-password` deprecation shim.
- README rewritten: first-run, Docker flow (hash generated inside the
  container), config table, migration instructions for legacy
  `admin-password`/`setup-token`/`admin-password.init-*` artifacts.
- Non-loopback "password not set" startup gate removed — vacuous once
  the hash is mandatory.

## Problem statement (remaining)

The original problem survives for the **second** secret system only:

- `credentials.key` still silently auto-generates in the data directory
  (`internal/secrets/credentials.go` line 35: "loads … generating").
  An operator cannot tell from configuration whether an instance runs on
  an intentionally provisioned key or an auto-generated one nobody can
  rotate. Losing it bricks all stored credentials.
- The data directory is still created unconditionally at startup
  (`app_implementation.go` line 112 `os.MkdirAll`) even when a remote
  database means nothing needs local disk.

## Implementation plan (2027-01-01)

1. **Split key loading from key creation.** Delete `credentials.key`
   auto-generation and the publish-to-disk path. `internal/secrets` will only
   decode an explicitly configured key or read an existing legacy
   `credentials.key`; it must never create the data directory or a key file.
   Return source metadata so callers can log the legacy deprecation warning
   without guessing or rereading the file.
2. **Centralize startup policy.** Resolve credentials in one place before the
   database is opened: configured env key first, existing legacy file second,
   otherwise fail closed in staging/production/testing and enter
   configuration-required mode only in local/development. Rotation uses the
   same loader so the deprecation behavior stays mirrored.
3. **Configuration-required mode.** In local/development with no usable key,
   start the HTTP listener without opening the database or creating the data
   directory. Generate a fresh random key in memory per boot, print a console
   banner, and serve one static page on every route with copy-pasteable
   `NODERUN_CREDENTIALS_KEY` provisioning instructions. The generated value is
   never written and the mode never initializes the workflow app, so it cannot
   encrypt anything with an ephemeral key.
4. **Lazy filesystem writes.** Remove the unconditional data-directory
   `MkdirAll` from `app.New`. Create directories only when a file-backed
   SQLite database (or another explicitly configured filesystem feature such
   as `NODERUN_FILE_ROOT`) requires them. Remote databases with env-provided
   keys must perform no data-directory writes. Legacy key reads must not
   create anything.
5. **Provisioning CLI.** Add `noderun generate-key`, printing one hex-encoded
   32-byte key to stdout, matching the explicit provisioning loop used by
   `hash-password` and `rotate-credentials`.
6. **Docs, migration notes, and tests.** Update README, `.env.example`, and
   this task with operator instructions and legacy migration behavior. Add
   regression tests for fail-closed startup, configuration-required serving,
   legacy fallback, key generation, and lazy data-directory behavior; run
   formatting, unit tests, race tests, vet/lint, and build before PR review.

## Implementation status (2027-01-01)

The remainder is implemented in the pending PR:

- `internal/secrets` no longer auto-generates or publishes `credentials.key`;
  it decodes explicit configuration or reads the legacy file without creating
  directories, while `noderun generate-key` provides the provisioning loop.
- Startup policy is centralized in `app.ResolveCredentialKey`. Env
  configuration wins, an existing legacy file boots with deprecation
  instructions, production/staging/testing fail closed with generation
  instructions, and local/development enter configuration-required mode.
- Configuration-required mode starts only the already-bound HTTP listener,
  emits the console banner, and serves the static provisioning page on every
  path. It does not construct the workflow app, open the database, create the
  data directory, or persist the per-boot generated key.
- The unconditional data-directory creation in `app.New` is gone. Database
  opening lazily creates only the parent directory required for file-backed
  SQLite-like databases; server and in-memory databases perform no data-dir
  writes. Explicit `NODERUN_FILE_ROOT` creation remains unchanged because that
  filesystem use is operator-configured.
- Credential rotation now loads through the same env-first/legacy-file path
  and refuses to run when no key exists, keeping the task 05 migration mirror
  intact.
- The optional plaintext-credential development escape hatch was not added:
  the task marks it optional, and the implemented fail-closed model does not
  need a second insecure mode.

## Original remaining work items (implemented)

### 1. Credential encryption key — env-only, fail-closed

- Remove auto-generation of `credentials.key`. When
  `NODERUN_CREDENTIALS_KEY` is unset:
  - `APP_ENV=production`/`staging`: **refuse to start** with a clear
    error including generation instructions.
  - `local`/`development`: start in a **configuration-required mode**
    serving a single page (plus console banner): "NodeRun is not
    configured. Set `NODERUN_CREDENTIALS_KEY` to this generated value:
    `<key>`" — freshly generated per boot, never written anywhere.
    The operator takes custody explicitly. Ensure the instructions tell
    operators to keep or regenerate keys deliberately — a per-boot
    ephemeral key must never encrypt anything, so the mode must not
    serve the app.
  - Optionally keep a dev-only plaintext opt-in mirroring kuikie's
    `AllowPlaintext` (`NODERUN_ALLOW_PLAINTEXT_CREDENTIALS` in the
    prototype) — explicit, Error-level logged at every boot.
- Migration path for existing installs: if a `credentials.key` file
  exists and no env key is set, log a deprecation warning with exact
  copy-to-config instructions; honor the file for one or two releases,
  then remove. Never silently copy the file into `.env` — custody
  transfer must be a conscious operator act.
- Provide key generation in the CLI (e.g. `noderun generate-key` or a
  flag on an existing command) so the provisioning loop for the
  credential key matches the password-hash loop.

### 2. Lazy data directory

- Create the data directory only when something genuinely needs it
  (default SQLite file, or the legacy `credentials.key` fallback during
  the deprecation window). Remote DB + env-provided key ⇒ no filesystem
  writes at all.
- Audit `app.New` (line 112), `secrets.CredentialKey`, and
  `database_open` for unconditional `MkdirAll` and make them lazy.
- Interaction note: task 04 proposes `<data-dir>/files` as the default
  `FileRoot` — that would re-couple the data dir. Resolve ordering:
  either FileRoot defaults lazily too, or the file root becomes the only
  sanctioned use of the data dir. Decide when implementing task 04.

### 3. Config cleanup

- `KEY_ADMIN_PASSWORD` / `adminPassword` are still read in
  `internal/config/app_config.go` (lines 37, 70) purely so app.New can
  reject them. Keep the rejection (it is a helpful migration error) but
  add a comment pinning it as deliberate legacy detection, or schedule
  removal with the `reset-password` shim.
- ~~`dev/remaining-work.md`: mark items 1.1–1.4 and 1.6 as
  resolved-by-redesign~~ — already done in f1409c4: the audit file now
  states the file-based credential findings are eliminated, and also
  records upstream fixes landing in the bumped pins (neat v0.71.0,
  entitystore v1.29.1, nodestore v0.33.1, nodeadmin v0.32.1,
  noderunner v0.32.2). No action needed; kept here as a crossed-out
  record so the task history stays accurate.

### 4. Task 05 interaction (resolved)

Task 05 (keyring rotation) was implemented on 2027-01-01 before this
task's remainder. The shipped `rotate-credentials` command already
matches the env-only direction: it performs the reseal and prints the
exact operator configuration instead of writing `credentials.key`.
When the credential-key fail-closed work here lands, verify the legacy
file fallback remains mirrored by rotation loading and update the
rotation runbook if the deprecation window changes.

## Acceptance criteria

- Fresh install, no config, `APP_ENV=local`: process starts in
  configuration-required mode; the served page and console banner give
  copy-pasteable provisioning instructions; no data directory and no
  secret files are created.
- `APP_ENV=production` without `NODERUN_CREDENTIALS_KEY`: exit non-zero
  with actionable error.
- Fully configured instance on remote Postgres: no data directory is
  created at all.
- Legacy install with `credentials.key` and no env key: boots with
  deprecation warning, credentials decrypt, migration instructions
  printed.
- Setting `NODERUN_ADMIN_PASSWORD` fails fast with the migration
  message (already true — keep the test).
- No secret material in logs beyond intentional one-time display;
  counts-only logging preserved.
- `go test ./...` clean; new tests for fail-closed startup,
  configuration-required mode, lazy data dir.

## Risks / open questions

- **First-run friction tradeoff** (unchanged from original): users must
  copy one line into env config before credentials work. Accepted as
  visible-instructed friction over hidden-magical convenience.
- **Windows service / GUI launches**: without a console, the
  configuration-required page is the only discovery channel — verify it
  actually renders usefully (it is the onboarding UX for that class of
  user).
- **`.env` hygiene**: concentrating secrets in env/`.env` raises the
  cost of accidental commits. `.env` is already git-ignored; consider a
  startup warning if `.env` permissions are world-readable on
  non-Windows platforms.
- Timeline for removing the `reset-password` shim, the
  `NODERUN_ADMIN_PASSWORD` rejection path, and the `credentials.key`
  legacy fallback — pick release numbers explicitly rather than
  "eventually".
