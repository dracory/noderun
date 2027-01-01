# Task 05 — Credential keyring rotation support (CLI + config)

Status: proposed (revised 2026-01-01 after nodestore source verification;
re-verified 2027-01-01 at the current pin — `credential_maintenance.go`,
`credential_cipher.go`, `credential_passphrase.go` all present in
nodestore v0.37.0)
Priority: P1 — security hardening; most primitives already exist in nodestore
Source: comparison with `kuikie.com/noderun` prototype (2026-01-01)

## Background — verified library capabilities

Original version of this task assumed rotation/audit machinery needed
building. Verified against `nodestore` v0.30.0 (`credential_maintenance.go`,
`credential_cipher.go`, `credential_passphrase.go`, `store.go`):

| Capability | Library status |
|---|---|
| `NewKeyringCredentialCipher(currentKey, keys)` — retired keys decrypt-only, current seals | ✅ exists (`credential_cipher.go:196`) |
| `ParseCredentialKeyring(json)` — `keyid → key` map, validates fingerprints | ✅ exists (`credential_passphrase.go:43`) |
| `CredentialKeyFromPassphrase` / `CredentialKeyIDFromPassphrase` | ✅ exist |
| **Boot-time plaintext audit+reseal with counts-only logging** | ✅ **already active in NodeRun**: `CredentialAutoReseal` runs `CredentialResealPlaintext` at store construction and logs `"credential auto-reseal scan complete" total/plaintext/resealed` — fail-closed on error (`store.go` lines 179–204) |
| `CredentialRotateKeys` — re-seal all rows under current key, stats, `ErrCredentialRotationIncomplete` | ✅ exists (`credential_maintenance.go`) — only needs CLI wiring |
| `CredentialAuditPlaintext` — read-only count of unsealed rows | ✅ exists |

**Corrections to the original task:**
- The plaintext-audit work item is **obsolete** — auto-reseal already
  logs counts at every boot, and failure is fail-closed. No additional
  audit code needed; at most assert the log line in a test.
- Rotation does not need a from-scratch reseal implementation —
  `CredentialRotateKeys` is the primitive; the task is configuration and
  CLI plumbing only.

Remaining real gaps in NodeRun today:
1. `NODERUN_CREDENTIALS_KEY` accepts raw key material only (hex/base64/raw
   bytes per README); no keyring support — **rotation is impossible
   without downtime**: switching the key makes all existing credentials
   undecryptable instantly.
2. No `rotate-credentials` command to actually re-seal rows under a new
   key.

## Goal

Zero-downtime credential key rotation: expose the keyring in config, add
a CLI rotation command wrapping `CredentialRotateKeys`, document the
procedure.

## Implementation plan (2027-01-01)

Verification exposed one blocker in the original design:
`nodestore.ParseCredentialKeyring` is passphrase-only, while NodeRun's
current key (`NODERUN_CREDENTIALS_KEY` and legacy `credentials.key`) is
raw 32-byte key material. A raw AES key generally has no known passphrase
preimage, so the passphrase-only JSON cannot represent the retiring key
and cannot support a real NodeRun rotation transition.

Implementation therefore proceeds in this order:

1. **nodestore upstream first:** extend the canonical
   `ParseCredentialKeyring` format with explicitly tagged raw-key values
   (`hex:`, `base64:`, `raw:`) plus explicit `passphrase:` while keeping
   unprefixed values backward-compatible passphrases. Validate the keyid
   against the resulting key bytes exactly as today. This keeps one
   upstream-defined keyring format rather than inventing a NodeRun-only
   format.
2. **NodeRun config:** add `NODERUN_CREDENTIALS_KEYRING`, preserve its
   whitespace/encoded forms like other secrets, parse it through
   `nodestore.ParseCredentialKeyring`, and construct
   `NewKeyringCredentialCipher` when non-empty. Empty keyrings keep the
   existing single-key cipher behavior. Bad JSON, bad key encodings, or
   keyid mismatches fail startup before store construction.
3. **Shared cipher/store wiring:** centralize credential cipher
   construction so normal startup and the rotation command load the
   current key and keyring identically. Rotation opens the configured
   database and entity/node stores without starting the HTTP server or
   workflow engine.
4. **`noderun rotate-credentials`:** offline command; accepts the new
   key only through `NODERUN_CREDENTIALS_NEW_KEY`, a named environment
   variable, an owner-only key file, stdin, or hidden interactive input —
   never argv. It builds a transition ring containing the old raw key,
   runs `CredentialRotateKeys` (with `--dry-run` support), reports only
   fingerprints/counts in operational messages, and prints the exact
   operator configuration for the new current key plus the tagged
   retired-key keyring entry. It never writes secret configuration.
5. **Docs/tests:** document the stop → rotate → update env → start
   procedure, the canonical keyring JSON format, and cleanup of retired
   entries after zero rows remain. Tests cover startup failure, old-key
   decryption through the ring, rotation happy path/incomplete behavior,
   input-source validation, and absence of stored credential values in
   command output.

## Work items

1. Config: add `NODERUN_CREDENTIALS_KEYRING` — JSON object
   `{"keyid": "<passphrase-or-key>", ...}` of retired keys. Parse with
   `nodestore.ParseCredentialKeyring` and build
   `NewKeyringCredentialCipher(currentKey, ring)` in `app.New` when set
   (fall back to `NewAESCredentialCipher` when empty).
   - Decide keyring value format: passphrases (human-friendly,
     `CredentialKeyFromPassphrase`) vs raw keys matching the main key's
     format. `ParseCredentialKeyring` expects passphrases — verify exact
     semantics in `credential_passphrase.go` before documenting; do not
     invent a second format.
2. Passphrase support for the main key (optional, decide): the prototype
   treats the env value as a passphrase; NodeRun's README documents raw
   formats. Supporting both creates ambiguity — recommend keeping raw-key
   semantics for `NODERUN_CREDENTIALS_KEY` and letting the keyring use
   whatever `ParseCredentialKeyring` defines. Document the asymmetry or
   introduce `NODERUN_CREDENTIALS_KEY_FORMAT` if confusion is likely.
3. `noderun rotate-credentials` offline subcommand (stop NodeRun first —
   same operational model the retired `reset-password` had):
   - Load current key + keyring exactly as app boot does.
   - Accept the NEW key (from env/flag-file/stdin — never argv).
   - Build cipher with new key as current + old key in ring; run
     `CredentialRotateKeys`; verify zero rows remain on old keyids (or
     surface `ErrCredentialRotationIncomplete` with counts).
   - **Print — never write — the new configuration** (rebased on task
     08's env-only secret model, post-f1409c4: there is no
     `credentials.key` file for the command to write; during the legacy
     file deprecation window it may update the file IF one exists, but
     the primary output is always the operator-facing config). Output
     the exact lines to set: new `NODERUN_CREDENTIALS_KEY` plus the
     keyring transition JSON carrying the retired keyid in
     `NODERUN_CREDENTIALS_KEYRING` until rotation completes.
4. Docs: README "Rotating the credential key" procedure (adapt
   `kuikie.com/noderun/docs/migration/credential-rotation.md`); config
   table row; `.env.example` entries. Keep the existing "losing
   credentials.key bricks secrets" warning prominent.
5. Tests: keyring parse errors fail startup fast; cipher construction
   with ring decrypts old-key rows; rotation command happy path on a
   test DB; counts-only output (no secret material in stdout/logs).

## Acceptance criteria

- Full rotation drill on a dev instance succeeds: rotate key → restart →
  existing credentials decrypt → new writes use new key → keyring
  cleanup documented.
- Misconfigured keyring (bad JSON, keyid mismatch) fails startup with a
  clear error, never silently.
- Boot log confirms reseal scan counts (already present — assert in
  test).
- `go test ./...` clean.

## Risks / open questions

- Rotation with a running instance: `rotate-credentials` is offline-only
  in v1 (documented); online rotation needs the keyring env dance —
  document the supported sequence: add new key to keyring? no — correct
  sequence: stop → rotate → update env/file → start. Keep it simple.
- `credentials.key` file vs env var precedence during rotation must be
  unambiguous — mirror whatever `secrets.CredentialKey` does today, and
  note the file only exists at all during task 08's deprecation window.
- This task is downstream of task 08: if the credential key becomes
  env-only and fail-closed, the migration/deprecation handling here
  shrinks accordingly.
