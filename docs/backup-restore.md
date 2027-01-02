# Backup and restore

NodeRun's `backup` command creates a consistent SQLite database copy using SQLite `VACUUM INTO`. It is intended for the default file-backed SQLite installation. MySQL/MariaDB, PostgreSQL, and Turso/libsql require the database vendor's native dump or snapshot tooling; `noderun backup` refuses those drivers rather than producing an inconsistent copy.

## Create a backup

```bash
noderun backup --data-dir /var/lib/noderun --out /var/backups/noderun
```

`--out` is the parent directory. Each run creates one timestamped child such as:

```text
/var/backups/noderun/noderun-backup-20270102-153000/
├── noderun.db
└── credentials.key   # only for unmigrated legacy installations
```

If `--out` is omitted, backups go under `<data-dir>/backups`. The timestamped backup directory is mode `0700`; the database copy and any legacy key copy are mode `0600`.

`VACUUM INTO` produces a consistent copy while using SQLite's online backup semantics. If a very busy installation reports lock contention, retry later or stop NodeRun and repeat the backup. Do not manually copy a live SQLite database as a substitute.

The command verifies the copy by opening it and running SQLite's integrity check before reporting success.

## What is not inside the backup

Environment configuration is not embedded in the database. Preserve these separately through your secret-management backup process:

- `NODERUN_CREDENTIALS_KEY`
- `NODERUN_CREDENTIALS_KEYRING`, when rotation is in progress or retired-key access is still needed
- `NODERUN_ADMIN_PASSWORD_HASH`
- `.env`, database connection settings, TLS files, and reverse-proxy configuration

The credential key is required to decrypt stored node credentials. Losing every key that can open existing credential rows makes those stored secrets unrecoverable even when the database itself is restored.

A legacy `<data-dir>/credentials.key` is copied when present because older installations may still depend on it. Current installations should migrate that value into `NODERUN_CREDENTIALS_KEY` and delete the file; new installations never create it.

Backups contain workflow definitions and encrypted credentials. Treat them as private operational data even though plaintext credential values are not stored in workflow rows.

## Restore a default SQLite installation

The backup directory has the layout of a default NodeRun data directory. For a controlled restore, stop NodeRun first:

```bash
systemctl stop noderun   # or stop the container/process
```

Restore into a fresh directory rather than modifying the backup in place:

```bash
install -d -m 700 /var/lib/noderun-restored
cp -a /var/backups/noderun/noderun-backup-20270102-153000/. /var/lib/noderun-restored/
chmod 700 /var/lib/noderun-restored
chmod 600 /var/lib/noderun-restored/noderun.db
```

Ensure the service environment still has the credential key that was active when the backup was taken. If credentials were rotated after the backup, either restore the old key as the current key for a full rollback or configure `NODERUN_CREDENTIALS_KEYRING` so the older rows remain decryptable according to your recovery objective.

Start NodeRun against the restored directory:

```bash
noderun --data-dir /var/lib/noderun-restored
```

Verify the editor opens, workflows are present, credentials decrypt, and deployed flows behave as expected. Then update the service configuration or replace the original data directory as appropriate.

For a test restore, it is also valid to point `--data-dir` directly at the timestamped backup directory. Treat that as validation only; normal operation may write new state into it.

## Rotation interaction

Create a backup immediately before running `noderun rotate-credentials`. Rotation is offline maintenance: stop NodeRun, run the rotation, update the secret configuration, restart, and verify credential decryption.

Keep the retired key in `NODERUN_CREDENTIALS_KEYRING` until both conditions are true:

1. the running database no longer needs it, and
2. backups from before rotation no longer need to be restorable with current configuration.

If an old backup must be restored after the retired key has been removed, encrypted credentials in that backup cannot be opened. Restore the retired key value from your secret backup or accept credential re-entry as part of recovery.

## Non-SQLite databases

Use native consistent backup tooling instead:

- MySQL/MariaDB: `mysqldump`, `mariadb-dump`, or physical/snapshot backups managed by the database platform
- PostgreSQL: `pg_dump`/`pg_dumpall` or platform snapshots
- Turso/libsql: the service or embedded-replica snapshot/backup mechanism supplied by the deployment

Restore those databases with the matching vendor procedure, then start NodeRun with the same database settings and credential-key configuration. The data directory may contain only a legacy `credentials.key` in older installations; current installations do not require it for remote databases.
