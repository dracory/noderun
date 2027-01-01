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
export ADMIN_PASSWORD
docker run --rm -p 127.0.0.1:8080:8080 \
  -e NODERUN_ADMIN_PASSWORD \
  -v noderun-data:/home/nonroot/noderun \
  noderun
unset ADMIN_PASSWORD
```

The container listens on all container interfaces so Docker can forward the loopback-only host port. An admin password (or an existing password file in the volume) is required before it will start. Do not publish the plaintext HTTP port beyond loopback unless a TLS-terminating reverse proxy or NodeRun TLS configuration protects remote login and session cookies.

## First run

```bash
noderun
```

With no configuration, NodeRun:

- listens on `127.0.0.1:8080`
- stores SQLite data in the operating system's per-user data directory
- generates an owner-only credential encryption key on first run

Open <http://127.0.0.1:8080>. On first run you are redirected to create the single admin password. The setup form requires the one-time setup token from the owner-only `setup-token` file in the data directory; startup logs the file path but never the token. The token file is deleted after setup. The password is stored only as a bcrypt hash with owner-only file permissions. Sessions use an HttpOnly cookie; login forms use CSRF tokens and failed logins are rate-limited.

The editor loads Vue, Bootstrap, and the flow editor from public CDNs. The browser therefore needs internet access even though NodeRun itself is self-contained.

## CLI

```text
noderun [--host HOST] [--port PORT] [--data-dir DIR]
noderun version
noderun reset-password [--data-dir DIR]
```

Examples:

```bash
noderun --port 9090
noderun --data-dir /var/lib/noderun
printf 'new-secret-password\n' | noderun reset-password --data-dir /var/lib/noderun
```

`reset-password` is an offline recovery command: stop NodeRun first, run it, then start NodeRun again. It refuses to write the file when `NODERUN_ADMIN_PASSWORD_HASH` is set because that environment value would continue to override the recovered password; remove or update the environment value instead. It prompts securely when run interactively. When stdin is not a terminal it reads the new password from the first stdin line, which is useful for automation. Do not pass passwords as command-line arguments.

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
| `NODERUN_CREDENTIALS_KEY` | generated locally | 32-byte credential key as hex, base64, or raw bytes |
| `NODERUN_ADMIN_PASSWORD` | unset | Initial password only when no password file exists |
| `NODERUN_ADMIN_PASSWORD_HASH` | unset | Bcrypt password hash override; use single quotes in `.env` |
| `NODERUN_TRUST_PROXY` | `false` | Trust sanitized `X-Forwarded-For`/`X-Forwarded-Proto` from a reverse proxy |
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

For safety, NodeRun refuses to listen on a non-loopback address until an admin password is configured. Supply `NODERUN_ADMIN_PASSWORD` for the first unattended start, supply `NODERUN_ADMIN_PASSWORD_HASH`, or run `noderun reset-password` first. For direct remote access, configure both TLS files or terminate TLS in a trusted reverse proxy; plaintext HTTP is suitable for loopback and trusted container/service-network hops. Set `APP_URL` to the external HTTPS URL so cookies are marked `Secure`. When using a reverse proxy, set `NODERUN_TRUST_PROXY=true` only if that proxy strips or overwrites `X-Forwarded-For` and `X-Forwarded-Proto`; otherwise clients can spoof login rate-limit identity.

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

The data directory contains the SQLite database (when SQLite is used), the generated credential encryption key, and the admin password hash. Stop NodeRun before copying a live SQLite database, or use SQLite-aware backup tooling.

To back up a default SQLite installation, back up the entire data directory. The credential key is required to decrypt stored node credentials; losing it makes those secrets unusable. Keep backups private because they contain workflow definitions and encrypted credentials.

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
