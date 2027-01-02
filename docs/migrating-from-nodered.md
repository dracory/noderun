# Migrating from Node-RED

NodeRun imports the standard Node-RED flow JSON array. It is aimed at moving existing flows onto a single-admin Go appliance, not at emulating every Node-RED runtime behavior.

## 1. Export from Node-RED

In the Node-RED editor, select the flow or nodes to migrate, open the menu, choose **Export**, and copy or download the JSON. A complete workspace export normally contains `tab` objects plus node objects; selected-flow exports may omit the tab object and still import correctly.

Node-RED does not export credential values. Passwords, tokens, and account secrets must be re-entered after import.

## 2. Import into NodeRun

### Interactive editor import

While NodeRun is running, open the editor and use its Node-RED import command. Paste the exported JSON, optionally choose a workflow name, and save/deploy from the editor. This is the best path for one-off interactive migrations because type and credential problems can be corrected immediately on the canvas.

### Offline CLI import

Use the CLI for repeatable migrations, disaster recovery, CI seeding, or batch operations:

```bash
# Stop NodeRun first for a SQLite installation.
noderun import flows.json --name "Migrated flow" --data-dir /var/lib/noderun

# Import and mark the workflow deployed for the next server boot:
noderun import flows.json --name "Migrated flow" --deploy --data-dir /var/lib/noderun
```

The command opens only the configured store. It does not start the HTTP listener, workflow engine, or deployed nodes. For SQLite, treat import as offline maintenance and stop NodeRun first; concurrent writes to one SQLite database can otherwise encounter busy-lock failures.

Imported object ids are re-minted so importing the same file twice does not overwrite or collide with the first copy. HTTP routes can still conflict if both copies are deployed.

The import report includes:

- stored workflow id and name
- node and edge counts
- per-node-type counts
- unknown node types, checked against NodeRun's registered builtin and contrib types
- credential fields scrubbed from the imported document

Credential values are never printed. If a source file contains plaintext credential fields, the CLI removes those fields before storage and warns by field name. Re-enter the secrets in the editor after import. This is deliberate: workflow rows must not carry plaintext credential material.

Imports are drafts by default. `--deploy` persists the deployed flag; the workflow starts when the NodeRun server next boots and resumes deployed workflows.

## 3. Export for comparison or debugging

A stored workflow can be converted back to Node-RED flow JSON without starting the server:

```bash
noderun export "Migrated flow" -o exported-flows.json --data-dir /var/lib/noderun
```

The argument may be a workflow id or exact workflow name. The output uses owner-only file permissions. Credential fields and credential sentinel markers are stripped, matching Node-RED export behavior. The file can be re-imported into NodeRun or classic Node-RED to compare structure and diagnose conversion differences.

## Compatibility checklist

### Node types

NodeRun enables the nodebase builtin pack and the migration-oriented contrib pack by default. Contrib compatibility includes `digest`, `feedparse`, the legacy `mysql` node and `MySQLdatabase` configuration node, and `sqlstring-format`. Prefer the builtin `db` node for new database work.

The import report lists types NodeRun does not register. Unknown nodes remain in the stored document for inspection, but they cannot execute until replaced or a compatible Go node pack is added at build time.

### HTTP endpoints and authentication

`httpTrigger` and `submitIn` nodes using `listener: "main"` are public by default, matching Node-RED's `http in` behavior. Do not expose NodeRun to an untrusted network until every deployed route has been audited.

A `submitIn` node configured with `auth: "admin"` requires NodeRun admin credentials. Browser administration should use the admin session; API clients may use HTTP Basic authentication only on TLS, direct loopback, or a correctly configured trusted HTTPS proxy. Flows needing API keys, signatures, IP allowlists, or application-specific user authentication must implement that policy in the flow.

Public flow endpoints are application traffic. NodeRun does not apply admin-login rate limiting or CSRF protection to them. Put internet-facing deployments behind TLS and use the reverse proxy or flow logic for throttling and request limits.

### Filesystem access

Unlike Node-RED, an unset filesystem root does not mean unrestricted access. Local filesystem nodes are disabled until `NODERUN_FILE_ROOT` is set to an absolute directory. File operations are confined inside that root, including symlink and `..` escape checks.

For migration, choose a dedicated root such as `/var/lib/noderun-flow-files`, copy required input files there, and update node paths. `NODERUN_FILE_ROOT_UNRESTRICTED=true` restores Node-RED-style unrestricted access only as a dangerous explicit opt-in.

### Exec nodes and step quotas

Exec nodes are disabled unless `NODERUN_ALLOW_EXEC` is explicitly enabled. Review imported exec commands before enabling them. `NODERUN_MAX_STEPS` can bound engine execution steps for defensive operation.

### Credentials and secret configuration

Stored node credentials are encrypted with `NODERUN_CREDENTIALS_KEY`. Keep that key in the service secret configuration and in a secret backup. It is not stored in the workflow export or in the database backup. During rotation, `NODERUN_CREDENTIALS_KEYRING` may also be required to decrypt older rows.

### Globals and environment values

NodeRun supports node, flow, and global context in function/template-style nodes. On startup it seeds `global.base_url` from the configured external application URL; flow writes to that key are overwritten on restart. Set `APP_URL` explicitly when flows construct absolute links.

Node-RED tab environment entries are merged into the NodeRun workflow-level environment model. Per-tab scoping collapses to per-workflow scope, so review duplicate names and values after importing a multi-tab workspace. Node-RED global config nodes do not have a direct import target.

### Subflows and groups

Node-RED subflows import as NodeRun component definitions and component instances. Their internal node and edge structure is preserved. Node-RED groups import into the editor's visual group model. Re-exporting should preserve structure, but ids are implementation details and may differ after an import because untrusted input ids are re-minted.

## Suggested migration procedure

1. Export the Node-RED flow JSON.
2. Stop NodeRun for offline SQLite import.
3. Run `noderun import` without `--deploy` first.
4. Review unknown types and scrubbed credential fields in the report.
5. Start NodeRun, open the workflow in the editor, replace unknown nodes, and re-enter credentials.
6. Configure filesystem, exec, TLS/proxy, and endpoint authentication deliberately.
7. Test routes and side effects in a non-production data directory.
8. Deploy the workflow, or re-import with `--deploy` once validated.
9. Run `noderun export` and compare the exported structure with the original when conversion questions arise.
