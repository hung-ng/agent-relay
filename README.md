# agent-relay

`agent-relay` is a small coordinator for local Claude Code, Codex, and host-side jobs. It gives every worker an identity, durable messages, targeted jobs, and live wakeups without requiring a peer-to-peer network.

It currently uses only Node.js built-ins. Node 22.13.0 or newer is required because the coordinator stores state through `node:sqlite`, which became available without `--experimental-sqlite` in that release.

## Run the coordinator

On the machine that should host the bus:

```bash
npm start -- --host 127.0.0.1 --port 8787
```

Set `AGENT_RELAY_TOKEN` before allowing network access. Keep remote workers behind Tailscale or another private HTTPS network. The relay assumes trusted workers under one operator.

The `/healthz` endpoint checks that the coordinator is running. The `/readyz` endpoint checks that the database can be read. Readiness and other database-backed HTTP GET requests report lock contention promptly with HTTP 503 and a one-second `Retry-After` hint.

JSON request bodies are limited to 1 MiB and 128 nested objects or arrays, including the root object. They require valid UTF-8. The HTTP and MCP endpoints reject malformed encoding or excessive nesting with HTTP 400 before storing messages or jobs. Braces and brackets inside strings do not count toward the nesting limit. Older records with deeper JSON remain readable. The CLI prints those jobs as compact JSON.

Message and job IDs are trimmed at creation and limited to 4096 characters after `encodeURIComponent`. Reply message IDs allow 4104 characters to fit the generated `reply:` prefix. IDs cannot be `.` or `..`, contain NUL, or contain unpaired Unicode surrogates. Agent identities and sender, recipient, and requester references must also roundtrip the `X-Agent-Id` header without changes, so they require Latin-1 characters, no ASCII control characters, and no leading or trailing spaces. Hosts and conversation IDs cannot contain NUL or unpaired surrogates. Message bodies and job payload text retain their Unicode support.

Capabilities, agent and job kinds, and message types reject NUL and unpaired Unicode surrogates before storage. Valid Unicode capability names remain supported.

For a coordinated credential change, the coordinator can temporarily accept the old credential through `AGENT_RELAY_PREVIOUS_TOKEN` while `AGENT_RELAY_TOKEN` holds the new one. A previous token requires a nonempty primary token. After every worker and client has switched, remove the previous token and restart the coordinator to revoke it. Both credentials grant the same access during the overlap.

## Run workers

Workers register an agent, keep a heartbeat, listen for jobs, and execute supported work locally.

A worker retries temporary registration failures at startup with increasing delays. It starts listening for work after the relay confirms its agent ID and host. The worker reconnects if it goes 45 seconds without a complete event or keep-alive comment. Reconnect delays also grow when event streams close repeatedly, and reset after a stream stays open for at least 15 seconds. A server can extend a registration or event reconnect delay up to five minutes with `Retry-After`. Permanent registration errors stop startup and report the error.

```bash
# Probe worker on the MacBook
node src/cli.js worker \
  --server https://mini.example.ts.net \
  --agent probe@macbook \
  --host macbook \
  --kind probe

# Probe worker on the Mac mini
node src/cli.js worker \
  --server https://mini.example.ts.net \
  --agent probe@mac-mini \
  --host mac-mini \
  --kind probe

# Headless Claude worker
node src/cli.js worker \
  --server https://mini.example.ts.net \
  --agent claude@macbook \
  --host macbook \
  --kind claude \
  --capabilities agent.task

# Headless Codex worker
node src/cli.js worker \
  --server https://mini.example.ts.net \
  --agent codex@mac-mini \
  --host mac-mini \
  --kind codex \
  --capabilities agent.task
```

Run each worker under `launchd` so it reconnects after a reboot. The worker makes outbound requests to the coordinator, so the coordinator does not need to open an inbound port on every host.

Relay clients accept HTTP and HTTPS base URLs with optional reverse-proxy path prefixes. Keep credentials, query parameters, and fragments out of the base URL.

## Connect Claude Code and Codex

The coordinator exposes a small MCP endpoint at `/mcp`. Tool result text uses compact JSON so indentation cannot inflate deeply nested results.

It negotiates protocol `2025-06-18` during initialization. Unsupported `MCP-Protocol-Version` headers receive HTTP 400 before tool execution. Requests without that header remain accepted for existing clients. The endpoint accepts POST messages; GET streams and DELETE session requests receive HTTP 405 with `Allow: POST`, following the [MCP lifecycle](https://modelcontextprotocol.io/specification/2025-06-18/basic/lifecycle) and [transport rules](https://modelcontextprotocol.io/specification/2025-06-18/basic/transports).

```bash
claude mcp add --transport http agent-relay \
  https://mini.example.ts.net/mcp

codex mcp add agent-relay \
  --url https://mini.example.ts.net/mcp
```

If authentication is enabled, add the bearer token using the auth-header option supported by your local client, or put the MCP endpoint behind a private authenticated proxy.

The MCP tools are:

- `register_agent`
- `list_agents`
- `send_message`
- `get_inbox`
- `wait_for_message`
- `ack_message`
- `dispatch_job`
- `run_probe`
- `get_job`
- `wait_for_job`

`wait_for_message` and `wait_for_job` retry temporary SQLite lock errors within the requested timeout. If the final read is still locked, the tool reports the lock error.

Agents identify themselves with stable names such as `claude@macbook` or `codex@mac-mini`. A host can run several agents.

An interactive agent should call `register_agent` when it starts. Workers register themselves automatically.

When a `message`, `request`, or `task` is sent to a Claude or Codex worker, the worker starts a headless agent turn and sends the output back as a `reply`. Probe-only workers keep messages as durable inbox entries instead.

Workers normally prefix the original ID with `reply:`. For legacy IDs that would exceed the reply limit or lose trailing whitespace, they use a stable `reply-sha256:` ID. Replies include the request ID in `payload.in_reply_to`. If the first reply ID belongs to a different message, the worker tries a second stable ID. It also accepts an older reply with matching routing and content. The request stays pending until the relay confirms the reply.

Legacy requests with sender IDs that can no longer receive replies stay in the inbox. Agent workers skip them during replay so newer requests can run.

Workers replay unfinished messages and jobs when the event stream connects or reconnects. If the relay accepts registration but the event stream fails to open, the worker also tries pending replay while it waits to reconnect. A message stays replayable until it is acknowledged. A job stays replayable while it is queued or running for that worker, so a disconnect does not lose work that is already in the SQLite store.

Workers request compact live events with `compact=1` on `/v1/events`. Those events carry record IDs and routing fields. Clients that omit the parameter receive full records in their events.

Each worker executes one item at a time while continuing to read events. Every 15 seconds it sends a heartbeat and starts any recovery checks that have finished their previous pass. Heartbeat requests time out after ten seconds, allowing the next scheduled request to retry before the coordinator's 45-second stale threshold. Claim checks, pending replay, and cached reply delivery run independently. The relay lists IDs for up to 200 pending messages and 200 jobs per pass. Job status and attempt counts let recovery recognize requeues when the live event is missed. The worker fetches each full record when it delivers a message or claims a job. A failed pending read leaves the live event stream open, and later recovery passes retry it. This recovers missed wakeups and drains backlogs larger than one batch. Workers register again after reconnecting or when a heartbeat reports that their registration is missing.

Workers keep up to 400 waiting IDs in memory. Pending replay can replace a newer live notification when the queue is full. Displaced work stays in SQLite for a later pass.

Pending replay advances through a bounded sweep of messages and jobs, then starts again at the oldest work. A full page of failed deliveries can stay pending while later records get a chance to run. A malformed page keeps its previous cursor, and the worker can still replay the other page in the response. When the waiting queue fills, replay resumes at the first record it could not queue and shares newly available slots between messages and jobs. On older coordinators, workers replay addressable records from the first page.

On a temporary pending read failure, `Retry-After` sets a wait of up to five minutes before a recovery pass can try the read again. Workers continue processing live events during the wait.

Workers replay jobs that match the capabilities and kind in their current registration. Incompatible jobs stay in the store without taking up the replay batch. Replay and inbox reads skip records with unreadable stored JSON before applying the limit.

The relay treats unreadable agent capabilities or metadata as empty. The next registration replaces those fields with the worker's current values.

Workers send their identity in the `X-Agent-Id` header. The server checks that header when a worker reads pending work, delivers or acknowledges a message, claims a job, sends a job result, or heartbeats. When `AGENT_RELAY_TOKEN` is set, workers also send the matching bearer token.

Current workers claim jobs with `claim_token_version: 1` and include the returned `claim_token` when completing or failing the job. An expired attempt cannot change a newer attempt. Legacy claims remain supported for staged upgrades, but workers need the current claim protocol for this protection.

Jobs require a capability. The HTTP API uses `kind` as the capability by default, or accepts an explicit `capability` field. Host-based dispatch selects only online agents that advertise that capability. Dispatch and claim both check worker eligibility in the SQLite write transaction.

Jobs retry up to three times by default. Set `max_attempts` from 1 to 10 when creating a job. A job returns to `queued` after a failed attempt or when its worker goes offline, and becomes `failed` after the final attempt, which gives callers a dead-letter state to inspect.

The relay recovers running jobs whose worker registration is missing or past the 45-second stale threshold. It checks for these jobs before a worker registers again or reports a result, even if scheduled recovery is delayed.

When an older job has no target, the relay keeps the retry in the last claimant's pending work. Another eligible worker can still claim it by ID.

Workers can report a permanent failure with `retryable: false` on the failure endpoint. The job then becomes `failed` immediately. Current workers use this when the relay rejects a result that cannot be delivered, so completed work does not run repeatedly because its report is too large. If a connection drops while a worker is reading a delivery rejection, the worker keeps the original result or reply for replay.

Execution can repeat after a disconnect or retry. Tasks with side effects must tolerate repeated execution. Reusing a creation ID prevents duplicate records, but does not guarantee a task runs only once.

While a worker stays running, it retains undelivered job results and message replies so it can resend them after a network error without repeating the same execution. A job result can be resent while another task is running. These cached results do not survive a worker restart. If a reply linked to the request was stored before the worker stopped, the restarted worker acknowledges the request without running it again.

Cached replies are retried outside the waiting queue, even while another task is running. If the server already acknowledged the message, the worker releases the cached reply without running the task again.

With `Retry-After`, the relay can delay retries for a message, a job claim, a job status check, or a cached job result by up to five minutes. The worker keeps processing other work during the delay and starts cancelling a job as soon as it receives the live cancellation event.

## Run a Codex workflow

The CLI provides a repeatable task envelope for an `agent.task` worker. It submits the task, waits for a terminal job state, and prints the resulting job as JSON:

```bash
AGENT_RELAY_URL="https://mini.example.ts.net" \
AGENT_RELAY_TOKEN="..." \
node src/cli.js task \
  --target-agent codex@macbook \
  --requested-by operator@mini \
  --workflow review \
  --prompt "Review the relay health checks and identify the next focused improvement"
```

The initial workflows are:

- `prompt` runs the supplied prompt as written in a read-only sandbox with no approval prompt.
- `review` asks Codex to inspect the repository and return findings without editing files. It runs with a read-only sandbox and no approval prompt.
- `test` asks Codex to run focused checks and report the evidence without editing files. It runs with a read-only sandbox and no approval prompt.
- `implement` asks Codex to make the requested change and run relevant validation. It requires a worker advertising `agent.task.write`; that capability enables a workspace-write sandbox with no approval prompt, so only grant it to an isolated worker you intend to authorize for unattended edits.

Use `--source-host` instead of `--target-agent` when the relay should select an online worker for a host. Use `--wait-ms 0` to submit without polling, or `--cwd` to select the repository directory on the worker. The workflow name remains in the job payload so later policy and audit rules can distinguish read-only reviews from implementation work.

Host-based workflow requests select an online Codex worker with the required capability.

The CLI assigns a job ID before submitting a task. If it cannot confirm the response, it can retry once with the same ID within a 60-second submission window. If confirmation still fails, the CLI reports that ID. Pass `--id YOUR_STABLE_ID` to carry the ID across CLI invocations. The same ID returns the original job, including when its worker has since gone offline. Workflow execution modes must match their workflow, and implementation work always requires `agent.task.write`.

The CLI also supports durable follow-up actions:

```bash
node src/cli.js task status --server https://mini.example.ts.net --job-id JOB_ID
node src/cli.js task wait --server https://mini.example.ts.net --job-id JOB_ID --wait-ms 120000
node src/cli.js task cancel --server https://mini.example.ts.net --job-id JOB_ID --requested-by operator@mini
```

`--wait-ms` limits status polling, including requests already in progress. The CLI retries temporary relay and connection errors within that time and honors `Retry-After` on retryable HTTP responses. If the deadline expires, the CLI exits with code 3 and prints the last job status it received, if any. If polling fails after a successful submission, the CLI exits with code 1 and prints the submission receipt so the job ID is available. `task wait --wait-ms 0` makes a single status request.

Cancellation changes the durable job state and sends an event to the target worker. Current workers abort the running task when they receive that event or observe the cancelled state during a heartbeat. On macOS and Linux, cancellation, task timeout, and worker shutdown terminate the subprocess group, escalating to `SIGKILL` after five seconds if it has not exited. Probe cancellation closes its active connection and skips remaining checks.

The CLI can retry an unconfirmed cancellation once within 60 seconds, using the same job ID and requester. A successful response prints the stored terminal state, including when the job had already finished. An unreachable or older worker may still be executing, so confirm that it has stopped before repeating work with side effects.

## Example network test

From Claude Code or Codex, call `run_probe` with:

```json
{
  "requested_by": "codex@macbook",
  "source_host": "macbook",
  "target_host": "mac-mini",
  "checks": [
    { "type": "dns", "name": "mini.example.ts.net" },
    { "type": "tcp", "host": "mini.example.ts.net", "port": 8787 },
    { "type": "http", "url": "http://mini.example.ts.net:8080/health" }
  ]
}
```

The bus chooses the registered probe worker on `macbook`, sends it the job immediately, and routes the result back to `codex@macbook`. A reverse test uses `source_host: "mac-mini"`.

The same request can be sent over HTTP when a script or another service needs to start work:

```bash
curl -X POST http://127.0.0.1:8787/v1/messages \
  -H 'content-type: application/json' \
  -d '{
    "sender": "service-monitor",
    "recipient": "claude@macbook",
    "type": "request",
    "payload": { "body": "Check the latest probe failure and explain the likely cause." }
  }'
```

Message and job creation accept an optional caller-supplied `id`. Reuse that ID when retrying after a network timeout to retrieve the original record. Creation and job outcome requests publish notifications for their committed state changes.

## Extend the worker

The first worker supports `network.probe` and `agent.task`. Add another job type in `Worker.handleJob`, keep its input typed, and return structured output. Avoid exposing arbitrary remote shell commands. Give sensitive actions their own capability and approval check.

Agent tasks stop after ten minutes by default so a stalled subprocess cannot hold a durable job forever. Set `AGENT_RELAY_TASK_TIMEOUT_MS` or pass `--task-timeout-ms` to the worker to change the limit, up to 24 hours.

On macOS and Linux, each agent task has a supervisor that terminates its process group if the worker exits unexpectedly. It sends `SIGTERM` and escalates to `SIGKILL` after five seconds if needed. When the agent CLI exits, the supervisor terminates any remaining subprocesses in its group. Captured output pipes close after at most one additional second, so descendants that start a separate process group cannot hold task completion or worker shutdown open by retaining those pipes.

Workers send prompts through stdin, so large prompts and text beginning with a CLI flag stay task input. Codex tasks use a read-only sandbox and `approval_policy="never"` unless they explicitly request authorized write execution. Claude print workers use `dontAsk` permission mode, which denies operations that require an interactive permission prompt.

Captured stdout and stderr each have a limit of 128,000 characters and 256,000 JSON-encoded bytes. Results include `stdout_truncated` and `stderr_truncated` flags, which also mark pipes closed at the drain deadline. This keeps job results and message replies within the relay's request limit. Large probe reports retain bounded check details and report any omitted details while still executing every requested check.

## Development

```bash
npm run check
npm test
```

The test suite uses in-memory and temporary SQLite databases. Integration tests open ephemeral ports on `127.0.0.1`, run fake agent tasks, and verify worker recovery, retries, cancellation, CLI idempotency, and the smoke script. It does not call Claude or Codex or connect to deployed workers.

GitHub Actions runs these checks on pushes and pull requests across Node 22, 24, and 26 on Ubuntu and macOS.

## Run with launchd

The repository includes parameterized templates and environment examples in `deploy/launchd`. Render each template with the values for that machine. The renderer writes a private plist and refuses to render when a required value is missing. It keeps the installed plist separate from launchd log paths and protects the input template from both. For the monitor, it also protects `AGENT_RELAY_TOKEN_FILE` from plist output, launchd logs, and directory creation. When a custom plist sets an absolute `WorkingDirectory`, the renderer uses it to check relative log and monitor paths.

```bash
export AGENT_RELAY_ROOT="$PWD"
export AGENT_RELAY_DATA="$PWD/data"
export AGENT_RELAY_TOKEN="choose-a-long-random-token"

AGENT_RELAY_HOST=0.0.0.0 \
  node scripts/render-launchd.mjs \
  deploy/launchd/server.plist.template \
  "$HOME/Library/LaunchAgents/com.agent-relay.server.plist"

AGENT_RELAY_URL="https://mini.example.ts.net" \
AGENT_ID="probe@macbook" \
HOST_ID="macbook" \
AGENT_KIND="probe" \
AGENT_CAPABILITIES="network.probe" \
  node scripts/render-launchd.mjs \
  deploy/launchd/worker.plist.template \
  "$HOME/Library/LaunchAgents/com.agent-relay.worker.probe@macbook.plist"
```

Check the rendered files and load them with launchd:

```bash
plutil -lint "$HOME/Library/LaunchAgents/com.agent-relay.server.plist"
plutil -lint "$HOME/Library/LaunchAgents/com.agent-relay.worker.probe@macbook.plist"
launchctl bootstrap "gui/$UID" "$HOME/Library/LaunchAgents/com.agent-relay.server.plist"
launchctl bootstrap "gui/$UID" "$HOME/Library/LaunchAgents/com.agent-relay.worker.probe@macbook.plist"
npm run smoke
```

Before using a remote worker, choose the server bind address, private URL, port, data directory, bearer token, and stable agent and host IDs. Keep the plist files private because they contain the bearer token. Put a server bound beyond localhost behind Tailscale or another private HTTPS proxy.

The server can also run a daily SQLite backup and a minute-by-minute monitor. Render `backup.plist.template` and `monitor.plist.template` with the same `AGENT_RELAY_ROOT`, `AGENT_RELAY_DATA`, and `AGENT_RELAY_LOG_DIR` values. Set `AGENT_RELAY_BACKUP_RETENTION` to the number of daily copies to keep. The monitor checks `/healthz`, `/readyz`, and the expected online worker capability, then records its last result in `data/monitor-state.json`.

The rendered monitor follows `AGENT_RELAY_HOST` and `AGENT_RELAY_PORT` unless `AGENT_RELAY_MONITOR_URL` is set. A wildcard bind uses the matching IPv4 or IPv6 loopback address. The monitor checks all three endpoints concurrently with a ten-second request timeout and requires successful health and readiness payloads. Concurrent checks each append a log entry. The monitor updates its state file atomically with the result of the most recently started check that has finished. It records the check order as `check_sequence` and uses a private SQLite file beside the state file, named `.monitor-state.json.lock.sqlite` by default. Each check verifies the identity of the state directory and lock file when acquiring the lock and before publishing. SQLite opens the prepared lock as an existing file.

The monitor log must use a separate path from the state JSON, the SQLite lock, and its sidecar files. The renderer keeps those files separate from the plist and launchd stdout and stderr paths. All monitor outputs must also be separate from `AGENT_RELAY_TOKEN_FILE`, even when `AGENT_RELAY_TOKEN` supplies the token. For a missing token file, the monitor treats differences in case or Unicode normalization as potential aliases. It checks for aliases again when it opens the log and publishes state.

A SQLite lock prevents overlapping backups and releases automatically if the backup process exits or crashes. The backup checks that the lock file still has the same identity before publishing and pruning snapshots. If it detects a replacement lock, a later backup can clean up any abandoned partial after acquiring the lock. If the caller disconnects during the file copy, the backup stops copying and attempts to remove its temporary files before releasing the lock.

The backup directory must support hard links. The script publishes the verified snapshot only when its final name is still available. If a file appears at that name during copying, the backup stops before retention runs and preserves the existing file.

Backup recovery removes abandoned snapshot partials and their SQLite rollback journals under the SQLite lock. Retention always keeps the snapshot just verified, including when the system clock moves backward. Cleanup and retention preserve the source database through symlinks and hard links. A backup destination that points to the source is rejected. Only backup scripts using the SQLite lock participate in writer exclusion; older PID-file-only scripts do not coordinate with current writers.

Cleanup and retention recheck each selected file's identity before removing it. Retention changes permissions through an open file descriptor. If a prior backup selected for retention disappears, changes identity, or cannot be opened, the run keeps the new snapshot and skips further pruning.

Backup rejects WAL databases with multiple hard links and keeps previous snapshots. SQLite looks up the WAL by pathname, so opening the wrong hard link can omit committed writes.

Backups build and verify the SQLite snapshot in private temporary storage, then copy and flush it in the destination before pruning older copies. The process holds the destination directory while publishing, so a directory replacement cannot redirect publication or pruning. On macOS and Linux it also flushes the backup directory after publishing the new file.

Load these jobs after rendering them:

```bash
backup_label="com.agent-relay.backup"
monitor_label="com.agent-relay.monitor"
launch_domain="gui/$(id -u)"

launchctl bootout "$launch_domain/$backup_label" 2>/dev/null || true
launchctl bootout "$launch_domain/$monitor_label" 2>/dev/null || true
launchctl bootstrap "$launch_domain" "$HOME/Library/LaunchAgents/$backup_label.plist"
launchctl bootstrap "$launch_domain" "$HOME/Library/LaunchAgents/$monitor_label.plist"
```

Database and backup files use mode `0600`, and new data and backup directories use `0700`. Backups require an existing source database and verify SQLite integrity before keeping a copy under `data/backups`. Keep a copy on another disk or machine.

To restore a snapshot, stop the server and wait for any running backup to finish. Set `database` to the database file on disk, resolving any symlink in `AGENT_RELAY_DB`, and `backup` to the selected snapshot. Run this block as the account that runs the server. The database directory must support hard links.

```bash
(
  set -eu
  umask 077
  database="data/agent-relay.db"
  backup="data/backups/agent-relay-YYYYMMDDTHHMMSSmmmZ.db"

  node --input-type=module - "$database" "$backup" <<'JS'
import { chmodSync, copyFileSync, linkSync, lstatSync, mkdirSync, mkdtempSync,
         realpathSync, renameSync, statSync, unlinkSync } from "node:fs";
import { basename, dirname, join } from "node:path";

const [, , database, backup] = process.argv;
const snapshot = statSync(backup, { bigint: true });
if (!snapshot.isFile()) throw new Error(`Choose a backup file at ${backup}`);

const previousFiles = [];
for (const suffix of ["", "-wal", "-shm", "-journal"]) {
  const file = database + suffix;
  const entry = lstatSync(file, { bigint: true, throwIfNoEntry: false });
  if (!entry) continue;
  if (!entry.isFile()) throw new Error(`Expected a regular file at ${file}`);
  if (entry.dev === snapshot.dev && entry.ino === snapshot.ino) {
    throw new Error(`The selected backup is the same file as ${file}`);
  }
  previousFiles.push(file);
}

const archive = mkdtempSync(join(realpathSync(dirname(database)), ".agent-relay-before-restore."));
const previous = join(archive, "previous");
mkdirSync(previous, { mode: 0o700 });
console.log(`Previous database files will be saved in ${previous}`);

const staged = join(archive, "snapshot.db");
copyFileSync(backup, staged);
chmodSync(staged, 0o600);
for (const file of previousFiles) renameSync(file, join(previous, basename(file)));
linkSync(staged, database);
unlinkSync(staged);
JS
)
```

Start the server after the block succeeds. The saved database, WAL, shared-memory file, and rollback journal stay together in the printed directory when present. If the block fails, keep the server stopped and check both the original location and the printed directory for the previous files.
