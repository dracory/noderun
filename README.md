# NodeRun

NodeRun is a self-contained, low-code workflow automation tool written in Go. Download one binary, run it, and open a browser to build, deploy, and manage visual Node-RED-style flows.

The workflow engine, editor, node types, and persistence are provided by the Dracory libraries `noderunner`, `nodeadmin`, `nodebase`, `nodestore`, and `entitystore`.

## Install

### Prebuilt binary

Download the `noderun` archive for your platform from the GitHub release page (`.zip` on Windows, `.tar.gz` on Linux and macOS), verify it against `SHA256SUMS` if desired, extract it, and place the contained executable on your `PATH`. The Unix archives preserve the executable bit; if copying through another mechanism strips it, restore it with `chmod +x noderun`.

Release binaries are built with `CGO_ENABLED=0` for:

- Linux amd64 and arm64
- macOS amd64 and arm64
- Windows amd64

Release tags start at `v0.31.0` because the Go module path was used by earlier engine versions.

### Build from source

Requires Go 1.27 or newer.

```bash
git clone https://github.com/dracory/noderun
cd noderun
go build -o noderun ./cmd/noderun
```

### Docker

```bash
docker build -t noderun .
read -r -s -p 'New NodeRun admin password: ' ADMIN_PASSWORD; echo
NODERUN_ADMIN_PASSWORD_HASH=$(printf '%s\n' "$ADMIN_PASSWORD" | docker run --rm -i noderun hash-password)
unset ADMIN_PASSWORD
NODERUN_CREDENTIALS_KEY=$(docker run --rm noderun generate-key)
export NODERUN_ADMIN_PASSWORD_HASH NODERUN_CREDENTIALS_KEY
docker run --rm -p 127.0.0.1:8080:8080 \
  -e NODERUN_ADMIN_PASSWORD_HASH \
  -e NODERUN_CREDENTIALS_KEY \
  -v noderun-data:/home/nonroot/noderun \
  noderun
unset NODERUN_ADMIN_PASSWORD_HASH NODERUN_CREDENTIALS_KEY
```

The container listens on all container interfaces so Docker can forward the loopback-only host port. `NODERUN_ADMIN_PASSWORD_HASH` and `NODERUN_CREDENTIALS_KEY` are required before the application will start. Store both in your secret manager; in a real deployment, inject them through the container orchestrator rather than shell variables. Do not publish the plaintext HTTP port beyond loopback unless a TLS-terminating reverse proxy or NodeRun TLS configuration protects remote login and session cookies.

## First run

```bash
noderun hash-password
noderun generate-key
# Copy both outputs into .env or your service environment as
# NODERUN_ADMIN_PASSWORD_HASH and NODERUN_CREDENTIALS_KEY, then:
noderun
```

Use single quotes around the hash so the shell and `.env` preserve its `$` characters. Keep the generated credential key backed up with your service secrets; losing it makes previously stored node credentials unrecoverable. With otherwise default configuration, NodeRun:

- listens on `127.0.0.1:8080`
- stores SQLite data in the operating system's per-user data directory
- never writes secret key material into the data directory

If `NODERUN_CREDENTIALS_KEY` is unset in `local` or `development`, NodeRun instead starts in configuration-required mode: the console and every browser page show a freshly generated, copy-pasteable key, while no database or data directory is created. That value is in memory only for that boot and is never written. Copy it deliberately into the environment or `.env` and restart. In `staging`, `production`, or `testing`, a missing key fails startup with provisioning instructions.

Open <http://127.0.0.1:8080> and log in with the password used to generate the hash. NodeRun does not store the admin password or hash in the data directory; the hash is provisioned configuration. Sessions use an HttpOnly cookie, login forms use CSRF tokens, and failed logins are rate-limited.

The editor loads Vue, Bootstrap, and the flow editor from public CDNs. The browser therefore needs internet access even though NodeRun itself is self-contained.

## Node packs

NodeRun enables the nodebase `builtin` pack and the Node-RED migration-oriented `contrib` pack by default. The contrib compatibility types are `digest`, `feedparse`, `mysql` plus its `MySQLdatabase` configuration node, and `sqlstring-format`. The `mysql` node is legacy compatibility for imported Node-RED flows; prefer the builtin `db` node for new flows.

Node packs are compile-time Go package imports, not runtime-selectable configuration. Specialized nodebase packs such as document extraction and PDF processing are not enabled by default.

## Flow HTTP endpoints

`httpTrigger` and `submitIn` nodes configured with `listener: "main"` serve on NodeRun's root HTTP surface. They are public by default, matching Node-RED's `http-in` model: deploying a flow at `/hello` makes `GET /hello` callable without an admin session. Treat deployment as a security-sensitive operation and do not expose NodeRun directly to an untrusted network unless every deployed flow is intended to be reachable. Upgrading also changes already-deployed `listener: "main"` endpoints from their previous accidental admin-only behavior to public access, so audit existing flows before upgrading.

A `submitIn` node configured with `auth: "admin"` still requires NodeRun admin credentials inside the node handler and stamps the authenticated identity in `msg.submit.submittedBy`. Clients may use either the admin session cookie or HTTP Basic authentication with username `admin` and the provisioned admin password; Basic attempts share the login rate limiter. Basic is intended for non-browser API clients because browsers cache those credentials and may resend them with cross-site requests; browser administration should use the strict-SameSite admin session instead. NodeRun accepts Basic only over TLS, direct loopback, a trusted HTTPS proxy hop (`NODERUN_TRUST_PROXY=true` when applicable), or plaintext HTTP with the dangerous `NODERUN_ALLOW_INSECURE_HTTP=true` override; requests carrying forwarding headers are not treated as direct loopback. Failed authentication only emits a `WWW-Authenticate: Basic` challenge on those same secure transports; unsafe transports receive `403 Forbidden` without the prompt, so plaintext clients are not prompted to expose reusable admin credentials. Dedicated node listeners are plaintext HTTP, so do not expose Basic-protected endpoints on them to untrusted networks. Flows that need API keys, signatures, IP allowlists, or another custom policy should implement that validation in the flow.

Flow endpoints cannot claim NodeRun's reserved `/api/*`, `/editor`, `/dashboard`, `/css`, `/js`, or `/favicon.ico` paths. NodeRun currently applies no login-rate limiting or CSRF protection to public flow endpoints because they are flow-defined application traffic. For internet-facing deployments, terminate TLS in a reverse proxy and use the proxy or the flow itself for request size limits, throttling, and additional authentication.

## Reverse proxy and plaintext HTTP

Loopback plaintext HTTP remains supported for local use. Direct non-loopback plaintext admin login is refused: NodeRun will not render or process the password form on that transport, and Basic credentials are rejected without an authentication challenge. Use NodeRun's TLS settings for direct remote access or terminate TLS in a trusted reverse proxy. The refusal protects the admin credential; public flow endpoints remain reachable according to each flow's deployment, so internet-facing flows still need TLS and proxy/application-level throttling.

For a TLS-terminating reverse proxy, set `NODERUN_TRUST_PROXY=true` only when the proxy strips or overwrites `X-Forwarded-For` and `X-Forwarded-Proto` on every inbound request. The proxy should send `X-Forwarded-Proto: https` for its TLS traffic. Without that contract NodeRun cannot distinguish a loopback proxy from a direct loopback client. When those headers are trusted, admin password and Basic authentication are accepted only for forwarded HTTPS requests; forwarded plaintext receives no credential prompt.

`NODERUN_ALLOW_INSECURE_HTTP=true` is a dangerous compatibility override for trusted container/service networks: it permits password and Basic authentication over plaintext non-loopback HTTP. Do not use it on untrusted networks. `NODERUN_SECURE_COOKIES` is a separate tri-state cookie override: unset derives `Secure` automatically from TLS, trusted forwarded HTTPS, or an HTTPS `APP_URL`; `true` forces it on and `false` forces it off. Prefer correct `APP_URL=https://...` and proxy settings over either override.

NodeRun redacts its own authenticated admin session cookie from `httpTrigger` workflow message metadata by default, so a browser visiting one of the operator's own public flows cannot turn that reusable credential into flow data. Other cookies still pass through. `NODERUN_EXPOSE_ADMIN_SESSION_COOKIE=true` restores the legacy behavior only for compatibility with flows deliberately designed to inspect that cookie.

## CLI

```text
noderun [--host HOST] [--port PORT] [--data-dir DIR]
noderun version
noderun hash-password
noderun generate-key
noderun migrate-database [--data-dir DIR]
noderun rotate-credentials [--data-dir DIR] [--dry-run] [--new-key-env NAME | --new-key-file PATH | --new-key-stdin]
noderun import <file.json> [--name NAME] [--deploy] [--data-dir DIR]
noderun export <workflow-id-or-name> -o FILE [--data-dir DIR]
noderun backup [--out DIR] [--data-dir DIR]
noderun flow export <workflow-id-or-name> --out DIR [--package NAME] [--data-dir DIR]
noderun flow diff <workflow-id-or-name> --dir PKG [--data-dir DIR]
```

Examples:

```bash
noderun --port 9090
noderun --data-dir /var/lib/noderun
noderun hash-password
```

`hash-password` prints a bcrypt hash for a password read interactively or from the first stdin line. Prefer the interactive prompt so the plaintext password does not enter shell history. Put the output in `NODERUN_ADMIN_PASSWORD_HASH` and restart NodeRun. Do not pass passwords as command-line arguments.

`generate-key` prints one random 32-byte credential key as hex. Put the output in `NODERUN_CREDENTIALS_KEY` and restart NodeRun. Protect the output as secret material.

`rotate-credentials` is an offline maintenance command: stop NodeRun before running it. The new credential key is read from `NODERUN_CREDENTIALS_NEW_KEY`, a named environment variable, an owner-only file, stdin, or a hidden interactive prompt — never from a positional command-line argument. `--dry-run` counts rows without rewriting them. A successful run prints replacement secret configuration for the operator; protect that output because it contains key material.

`import` and `export` are offline Node-RED flow-format commands. `import` stores a flow without starting the HTTP server and remains a draft unless `--deploy` is passed; stop NodeRun first when using SQLite. `export` writes the stored workflow as Node-RED JSON with credential fields stripped. See [Migrating from Node-RED](docs/migrating-from-nodered.md).

`backup` creates a verified SQLite backup directory with `VACUUM INTO`; non-SQLite drivers are refused with guidance to use native database backup tools. See [Backup and restore](docs/backup-restore.md).

## Declarative workflows

NodeRun can export a stored workflow as a compilable Go package for GitOps-style review and drift detection:

```bash
noderun flow export "Daily Report" --out flows/daily-report --package dailyreport
git add flows/daily-report
git commit -m "Declare daily report workflow"

# Later, in CI or on another copy of the database:
noderun flow diff "Daily Report" --dir flows/daily-report
```

`flow export` opens the configured store directly and does not start the HTTP server or resume deployed workflows. The generated package is deterministic for an unchanged workflow. Regeneration deletes only stale `.go` files carrying the nodestore generated marker; hand-written files without that marker are left in place. Credential fields, sentinel values, common secret keys, and derived environment overlays are omitted from generated source, and the command prints a count-only scrub report.

`flow export` uses the Go toolchain to finalize a newly created module with `go mod tidy`; `flow diff` also needs the Go toolchain because the declaration is Go source. It copies the package into a temporary inspection module, compiles a small inspector, and compares workflow metadata, view, node ids/types/data/positions/groups, and edge ids/endpoints against the store. It exits zero on parity and non-zero with stable diff lines on drift. Dependency resolution is offline only when the required modules are already in the local Go module cache. Because a declaration is executable Go code, only diff packages from trusted repositories; hand-written package initializers can run during inspection.

The snapshot direction is one-way: store → Go. Editor changes are not written back to the package, so re-export after intentional editor changes and review the regeneration diff in git. Drift reported by `flow diff` is therefore deliberate input for audit/review, not automatic proof that either side is wrong. `flow materialize` and deploy-from-source are intentionally not part of this version because an already-compiled `noderun` binary cannot load new Go source; use the editor or API for deployment. For interactive one-off use, the editor's built-in **Export as Go** action downloads the same style of package through the browser.

## Configuration

Configuration precedence is:

1. CLI flags
2. environment variables
3. `.env`
4. defaults

`.env` is optional. Copy `.env.example` to `.env` only when you need overrides. Invalid configuration fails startup with a validation error. Never commit `.env`; it may contain database credentials or password material.

| Variable | Default | Purpose |
| --- | --- | --- |
| `APP_HOST` | `127.0.0.1` | Listen host (`--host` overrides) |
| `APP_PORT` | `8080` | Listen port (`--port` overrides) |
| `APP_URL` | derived from host/port | External base URL |
| `APP_ENV` | `local` | `local`, `development`, `staging`, `production`, or `testing` |
| `APP_DEBUG` | `false` | Verbose application/database debugging |
| `NODERUN_DATA_DIR` | OS user data directory | Data directory (`--data-dir` overrides) |
| `NODERUN_CREDENTIALS_KEY` | none — required outside local/dev | 32-byte credential key as hex, base64, or raw bytes |
| `NODERUN_CREDENTIALS_KEYRING` | empty | JSON object of retired credential keys for rotation; invalid entries fail startup |
| `NODERUN_ADMIN_PASSWORD_HASH` | required | Bcrypt admin password hash; use single quotes in `.env` |
| `NODERUN_TRUST_PROXY` | `false` | Trust sanitized `X-Forwarded-For`/`X-Forwarded-Proto` from a reverse proxy |
|| `NODERUN_ALLOW_INSECURE_HTTP` | `false` | Dangerous opt-in to plaintext remote credential authentication |
|| `NODERUN_SECURE_COOKIES` | unset | Tri-state session-cookie `Secure` override: `true`, `false`, or unset for automatic |
|| `NODERUN_EXPOSE_ADMIN_SESSION_COOKIE` | `false` | Legacy compatibility switch exposing NodeRun's admin session cookie to workflows |
| `NODERUN_FILE_ROOT` | unset | Absolute directory confining file nodes; unset disables local filesystem nodes |
| `NODERUN_FILE_ROOT_UNRESTRICTED` | `false` | Dangerous explicit opt-in to unrestricted local filesystem access |
| `NODERUN_ALLOW_EXEC` | `false` | Enable exec nodes (`1` or `true`) |
| `NODERUN_MAX_STEPS` | `0` | Per-message step quota; `0` uses the engine default, negative disables it |
| `NODERUN_HTTP_READ_TIMEOUT_SECONDS` | `30` | Whole-request read deadline (`0` disables it) |
|| `NODERUN_HTTP_WRITE_TIMEOUT_SECONDS` | `0` | Response write deadline; disabled by default because flow responses may be long-running |
| `NODERUN_TLS_CERT_FILE` | unset | TLS certificate chain file; requires key file |
| `NODERUN_TLS_KEY_FILE` | unset | TLS private key file; requires certificate file |
| `DB_DRIVER` | `sqlite` | `sqlite`, `turso`, `postgres`, or `mysql` (`mariadb` aliases to `mysql`) |
| `DB_DATABASE` | `$DATA_DIR/noderun.db` | SQLite path or server database name |
| `DB_HOST` | unset | PostgreSQL/MySQL host |
| `DB_PORT` | driver default | PostgreSQL/MySQL port |
| `DB_USERNAME` | unset | PostgreSQL/MySQL username |
| `DB_PASSWORD` | unset | PostgreSQL/MySQL password |
| `DB_DSN` | unset | Driver-specific DSN override |
| `DB_SSL_MODE` | `verify-full` for MySQL, `require` for PostgreSQL | SSL mode for component connections |
| `DB_CHARSET` | `utf8mb4` | MySQL charset |
| `DB_MAX_OPEN_CONNS` | `25` (`1` for SQLite) | Maximum open connections |
| `DB_MAX_IDLE_CONNS` | `5` (`1` for SQLite) | Maximum idle connections |

NodeRun requires `NODERUN_ADMIN_PASSWORD_HASH` at startup. Generate one with `noderun hash-password`; to rotate the admin password, generate a replacement hash, update the environment, and restart NodeRun. Installations upgrading from file-based credentials can copy the existing bcrypt contents of `admin-password` into this variable, restart once, and then remove `admin-password`, `setup-token`, and any `admin-password.init-*` artifacts. `NODERUN_ADMIN_PASSWORD` is no longer supported. For direct remote access, configure both TLS files or terminate TLS in a trusted reverse proxy; plaintext HTTP is suitable for loopback without the insecure override. Set `APP_URL` to the external HTTPS URL so cookies are marked `Secure` automatically. When using a reverse proxy, set `NODERUN_TRUST_PROXY=true` only if that proxy strips or overwrites `X-Forwarded-For` and `X-Forwarded-Proto`; otherwise clients can spoof login rate-limit identity.

NodeRun also requires an explicitly provisioned `NODERUN_CREDENTIALS_KEY` before the workflow application starts. Generate one with `noderun generate-key`. During a deprecation window, an existing legacy `<data-dir>/credentials.key` is still honored when the environment key is unset; NodeRun logs migration instructions in that case. To migrate, copy the file contents exactly into `NODERUN_CREDENTIALS_KEY` in your secret configuration, restart, verify existing credentials decrypt, then delete `credentials.key`. New installations never create that file.

## Rotating the credential key

Back up the database and current secret configuration first. Rotation is offline in this version: stop NodeRun before resealing credentials. Generate a new 32-byte key with `noderun generate-key` and keep it out of shell history and command-line arguments. One convenient input path is stdin:

```bash
read -r -s -p 'New credential key (hex): ' NEW_CREDENTIAL_KEY; echo
printf '%s\n' "$NEW_CREDENTIAL_KEY" | noderun rotate-credentials --new-key-stdin
unset NEW_CREDENTIAL_KEY
```

Use `--dry-run` first when you want counts without writes. The applied command rewrites every stored credential under the new key and prints the replacement configuration. The output intentionally contains secret key material; copy it through a secure channel and clear terminal scrollback or command transcripts when appropriate:

```text
NODERUN_CREDENTIALS_KEY='<new-hex-key>'
NODERUN_CREDENTIALS_KEYRING='{"<retired-keyid>":"hex:<retired-hex-key>"}'
```

Set those values, start NodeRun, and verify existing credentials decrypt. If rotation loaded the previous key from a legacy `credentials.key` file, the command also prints the exact file to delete after verification. Remove the retired key by clearing or omitting `NODERUN_CREDENTIALS_KEYRING` and restart again. Keeping the retired entry only during transition preserves decryption if rows are resealed in stages or a rotation must be resumed.

`NODERUN_CREDENTIALS_KEYRING` is a JSON object mapping each non-secret key fingerprint (`keyid`) to its retired secret. Values may be passphrases, but NodeRun-generated and documented keys are raw key material and should use explicit tagged forms: `hex:<64 hex chars>`, `base64:<base64>`, or `raw:<exactly 32 bytes>`. `passphrase:<text>` is also explicit; unprefixed values are treated as passphrases for nodestore compatibility. Startup fails fast when the JSON is malformed, a tagged key is invalid, or a keyid does not match its key.

Losing every key that can open existing credentials makes those stored secrets unrecoverable. Keep the current key and any needed retired keys in the same backup/protection domain as the database until rotation cleanup is complete.

## Flow security posture

Local filesystem nodes (`file`, `fileIn`, local `fsIn`/`fsOut`, `watch`, and `tail`) are disabled by default. Unlike Node-RED, an unset file root does not mean unrestricted access: affected nodes fail with a filesystem-access-disabled error until the operator sets `NODERUN_FILE_ROOT` to an absolute directory. Operations are then confined inside that directory, including symlink and `..` escape checks. Flows imported from Node-RED that read or write files need this migration step. `NODERUN_FILE_ROOT_UNRESTRICTED=true` restores Node-RED's unrestricted behavior only as an explicit dangerous opt-in and logs a startup warning. Exec nodes also remain disabled unless `NODERUN_ALLOW_EXEC` is enabled.

## Databases

SQLite is the default and needs no server:

```bash
noderun
```

PostgreSQL:

```bash
DB_DRIVER=postgres \
DB_HOST=127.0.0.1 \
DB_PORT=5432 \
DB_DATABASE=noderun \
DB_USERNAME=noderun \
DB_PASSWORD=secret \
noderun
```

MySQL or MariaDB:

```bash
DB_DRIVER=mysql \
DB_HOST=127.0.0.1 \
DB_PORT=3306 \
DB_DATABASE=noderun \
DB_USERNAME=noderun \
DB_PASSWORD=secret \
noderun
```

When `DB_DSN` is unset for MySQL or MariaDB, `DB_SSL_MODE` is translated to the driver's TLS setting. The MySQL/MariaDB default `verify-full` requires verified TLS. Use `require` for encryption without certificate verification, or `disable` only on trusted networks. PostgreSQL keeps its historical `require` default unless `DB_SSL_MODE` is set explicitly.

Schema migrations normally run at startup. If the runtime MySQL/MariaDB or PostgreSQL account is intentionally restricted and cannot execute DDL, run the one-off migration command with an owner account before starting or upgrading NodeRun:

```bash
DB_DRIVER=mysql \
DB_HOST=127.0.0.1 \
DB_PORT=3306 \
DB_DATABASE=noderun \
DB_USERNAME=noderun_owner \
DB_PASSWORD=owner-secret \
noderun migrate-database
```

Use the same `DB_DSN`, connection settings, and `DB_PREFIX` as the runtime service. After the command completes, restart NodeRun with the restricted runtime account.

## Data directory and backup

The data directory contains the SQLite database (when SQLite is used). Unmigrated legacy installations may also contain `credentials.key`; current installations keep the credential key only in `NODERUN_CREDENTIALS_KEY` secret configuration.

For a file-backed SQLite installation, use:

```bash
noderun backup --data-dir /var/lib/noderun --out /var/backups/noderun
```

The command uses SQLite `VACUUM INTO`, verifies the copied database, creates a timestamped mode-`0700` backup directory, and copies a legacy `credentials.key` only when one exists. Environment configuration and credential keys remain the operator's separate secret-backup responsibility. MySQL/MariaDB, PostgreSQL, and Turso/libsql are intentionally refused; use their native consistent dump or snapshot tooling. Restore procedures and rotation interaction are documented in [Backup and restore](docs/backup-restore.md).

Default locations:

- Linux: `~/.local/share/noderun` (or `$XDG_DATA_HOME/noderun`)
- macOS: `~/Library/Application Support/NodeRun`
- Windows: `%LocalAppData%\NodeRun`

## Development

```bash
go test ./...
go test -race ./...
go vet ./...
gofmt -l .
```

Or use the Taskfile shortcuts:

```bash
task dev    # hot reload with air
task build  # build bin/noderun
task test
```

## License

MIT
