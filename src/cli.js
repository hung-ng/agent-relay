#!/usr/bin/env node
import { realpathSync } from "node:fs";
import process from "node:process";
import path from "node:path";
import timers from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { jsonExceedsDepth } from "./body.js";
import { normalizeRecordId } from "./identifiers.js";
import { defaultWorkerCapabilities } from "./routing.js";
import { createServer } from "./server.js";
import { Worker } from "./worker.js";
import { buildTaskPayload, listWorkflows } from "./workflows.js";
import { isRetryableRelayError, normalizeRelayBaseUrl, requestJson, stringifyRelayJson } from "./http.js";

const TASK_POLL_INTERVAL_MS = 500;
const TASK_POST_TIMEOUT_MS = 60_000;
const TASK_POST_MAX_ATTEMPTS = 2;
const TASK_ACTION_VALUE_FLAGS = {
  run: ["requested-by", "target-agent", "source-host", "target-host", "workflow", "prompt", "cwd", "max-attempts", "wait-ms"],
  status: ["job-id"],
  wait: ["job-id", "wait-ms"],
  cancel: ["job-id", "requested-by"]
};

export async function main(argv = process.argv.slice(2)) {
  const [command = "help", ...rawArgs] = argv;
  const taskAction = command === "task" && rawArgs[0] && !rawArgs[0].startsWith("--") ? rawArgs.shift() : "run";
  const options = parseArgs(rawArgs);
  try {
    if (command === "server") await runServer(options);
    else if (command === "worker") await runWorker(options);
    else if (command === "task") await runTask(taskAction, options);
    else printHelp();
  } catch (error) {
    console.error(`agent-relay ${command} failed: ${error.message}`);
    process.exitCode = 1;
  }
}

if (isMainModule()) await main();

function isMainModule() {
  const scriptPath = process.argv[1];
  if (!scriptPath) return false;
  const modulePath = fileURLToPath(import.meta.url);
  if (path.resolve(scriptPath) === modulePath) return true;
  try {
    return realpathSync(scriptPath) === modulePath;
  } catch {
    return false;
  }
}

async function runServer(options) {
  const portValue = options.port ?? process.env.PORT ?? 8787;
  const port = Number(portValue);
  const host = options.host ?? process.env.HOST ?? "127.0.0.1";
  if (typeof host !== "string" || !host.trim()) throw new Error("--host must name a bind address");
  if (typeof portValue === "boolean" || !String(portValue).trim() || !Number.isInteger(port) || port < 0 || port > 65535) {
    throw new Error("--port must be an integer from 0 to 65535");
  }
  const app = createServer({ dbPath: options.db ?? process.env.AGENT_RELAY_DB ?? "./data/agent-relay.db", token: options.token ?? process.env.AGENT_RELAY_TOKEN });
  try {
    await new Promise((resolve, reject) => {
      app.server.once("error", reject);
      app.server.listen(port, host, () => {
        app.server.off("error", reject);
        const address = app.server.address();
        const boundPort = typeof address === "object" && address ? address.port : port;
        console.log(`agent-relay listening on http://${host}:${boundPort}`);
        resolve();
      });
    });
  } catch (error) {
    app.close();
    throw error;
  }
  const shutdown = () => { app.close(); process.exit(0); };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);
}

async function runWorker(options) {
  const server = options.server ?? process.env.AGENT_RELAY_URL;
  const agentId = options.agent ?? process.env.AGENT_ID;
  const hostId = options.host ?? process.env.HOST_ID ?? "local";
  if (!server || !agentId) {
    console.error("worker requires --server and --agent");
    process.exit(2);
  }
  const kind = options.kind ?? process.env.AGENT_KIND ?? "probe";
  const configuredCapabilities = options.capabilities ?? process.env.AGENT_CAPABILITIES;
  const capabilities = configuredCapabilities
    ? configuredCapabilities.split(",").map((value) => value.trim()).filter(Boolean)
    : defaultWorkerCapabilities(kind);
  const worker = new Worker({
    serverUrl: server,
    agentId,
    hostId,
    kind,
    capabilities,
    token: options.token ?? process.env.AGENT_RELAY_TOKEN,
    command: options.command,
    taskTimeoutMs: options.task_timeout_ms ?? process.env.AGENT_RELAY_TASK_TIMEOUT_MS
  });
  await worker.start();
  console.log(`agent-relay worker ${agentId} connected as ${hostId}`);
  const shutdown = async () => { await worker.stop(); process.exit(0); };
  process.once("SIGINT", shutdown);
  process.once("SIGTERM", shutdown);
}

async function runTask(action, options) {
  if (!Object.hasOwn(TASK_ACTION_VALUE_FLAGS, action)) {
    console.error(`unknown task action: ${action}`);
    process.exitCode = 2;
    return;
  }
  const valueFlags = ["server", "token", "id", ...TASK_ACTION_VALUE_FLAGS[action]];
  const missingValue = valueFlags.find((flag) => options[flag.replaceAll("-", "_")] === true);
  if (missingValue) {
    console.error(`--${missingValue} requires a value`);
    process.exitCode = 2;
    return;
  }
  const serverOption = options.server ?? process.env.AGENT_RELAY_URL;
  const server = serverOption ? normalizeRelayBaseUrl(serverOption, "--server") : serverOption;
  const requestedBy = options.requested_by ?? process.env.AGENT_ID ?? "cli@local";
  const headers = {
    ...(options.token ?? process.env.AGENT_RELAY_TOKEN
      ? { authorization: `Bearer ${options.token ?? process.env.AGENT_RELAY_TOKEN}` }
      : {}),
    ...(action === "cancel" ? { "x-agent-id": requestedBy } : {}),
    "content-type": "application/json"
  };
  const jobId = options.job_id ?? options.id;
  if (["status", "wait", "cancel"].includes(action)) {
    if (!server || !jobId) {
      console.error(`task ${action} requires --server and --job-id`);
      process.exitCode = 2;
      return;
    }
    if (action === "cancel") {
      const job = await postJobAction(`${server}/v1/jobs/${encodeURIComponent(jobId)}/cancel`, {
        jobId,
        headers,
        body: {},
        action: "cancellation"
      });
      printJob(job);
      return;
    }
    const result = action === "status"
      ? { job: await getJob(server, jobId, headers), timedOut: false }
      : await waitForJob(server, jobId, { headers, timeoutMs: parseWaitMs(options.wait_ms) });
    printTaskResult(result, jobId);
    return;
  }
  const targetAgent = options.target_agent ?? null;
  const sourceHost = options.source_host ?? null;
  if (!server || (!targetAgent && !sourceHost)) {
    console.error("task requires --server and either --target-agent or --source-host");
    process.exitCode = 2;
    return;
  }

  let payload;
  try {
    payload = buildTaskPayload({
      workflow: options.workflow ?? "prompt",
      prompt: options.prompt,
      cwd: options.cwd ?? null
    });
  } catch (error) {
    console.error(error.message);
    process.exitCode = 2;
    return;
  }

  const body = {
    id: normalizeRecordId(options.id, "job id"),
    kind: "agent.task",
    capability: payload.execution_mode === "write" ? "agent.task.write" : "agent.task",
    requested_by: requestedBy,
    target_agent: targetAgent,
    source_host: sourceHost,
    target_host: options.target_host ?? null,
    max_attempts: options.max_attempts === undefined ? undefined : Number(options.max_attempts),
    payload
  };
  const submitted = await postJobAction(`${server}/v1/jobs`, { jobId: body.id, body, headers, action: "submission" });
  const waitMs = parseWaitMs(options.wait_ms);
  let waited;
  try {
    waited = waitMs === 0
      ? { job: submitted, timedOut: false }
      : await waitForJob(server, submitted.id, { headers, timeoutMs: waitMs, initialJob: submitted });
  } catch (error) {
    if (!submitted?.id) throw error;
    printJob(submitted);
    throw new Error(`job ${submitted.id} was submitted but waiting failed: ${error.message}`, { cause: error });
  }
  printTaskResult(waited, submitted.id);
}

async function postJobAction(url, { jobId, body, headers, action }) {
  const validStatus = action === "cancellation" ? isTerminal : isJobStatus;
  const controller = new AbortController();
  const { signal } = controller;
  const timer = setTimeout(() => controller.abort(), TASK_POST_TIMEOUT_MS);
  let unconfirmed = false;
  try {
    for (let attempt = 1; ; attempt += 1) {
      try {
        const result = await requestJson(url, { method: "POST", body, headers, signal });
        const job = result?.job;
        if (typeof job?.id === "string" && job.id && job.id !== jobId) {
          unconfirmed = true;
          throw new Error(`relay returned a receipt for job ${job.id}`);
        }
        if (job?.id !== jobId || !validStatus(job.status)) {
          throw Object.assign(new Error(`relay returned an invalid job ${action} receipt`), { code: "EINVALIDJSON" });
        }
        return job;
      } catch (error) {
        const retryable = isRetryableRelayError(error) || error?.code === "EINVALIDJSON";
        unconfirmed ||= retryable || signal.aborted;
        if (!retryable || signal.aborted || attempt === TASK_POST_MAX_ATTEMPTS) throw error;
        const delayMs = Math.max(TASK_POLL_INTERVAL_MS, error.retryAfterMs ?? 0);
        await timers.setTimeout(Math.min(delayMs, TASK_POST_TIMEOUT_MS), undefined, { signal });
      }
    }
  } catch (error) {
    if (!unconfirmed) throw error;
    const message = signal.aborted ? `${action} timed out` : error.message;
    throw new Error(`could not confirm ${action} for job ${jobId}: ${message}`, { cause: error });
  } finally {
    clearTimeout(timer);
  }
}

function printTaskResult({ job, timedOut }, jobId) {
  if (timedOut) {
    process.exitCode = 3;
    if (!job) {
      console.error(`timed out waiting for job ${jobId} before receiving its status`);
      return;
    }
  }
  printJob(job);
  if (["failed", "cancelled"].includes(job.status)) process.exitCode = 1;
}

function printJob(job) {
  console.log(stringifyRelayJson(job, jsonExceedsDepth(job) ? undefined : 2));
}

async function getJob(server, id, headers, signal) {
  const result = await requestJson(`${server}/v1/jobs/${encodeURIComponent(id)}`, { headers, signal });
  const job = result?.job;
  if (!isJobStatus(job?.status)) {
    throw new Error("relay returned an invalid job status");
  }
  if (job.id !== id) throw new Error(`relay returned a status receipt without the expected job ID ${id}`);
  return job;
}

async function waitForJob(server, id, { headers, timeoutMs, initialJob = null }) {
  if (timeoutMs === 0) {
    const job = await getJob(server, id, headers);
    return { job, timedOut: !isTerminal(job.status) };
  }
  if (initialJob && isTerminal(initialJob.status)) return { job: initialJob, timedOut: false };

  let job = initialJob;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), Math.ceil(timeoutMs));
  try {
    while (true) {
      let pollDelayMs = TASK_POLL_INTERVAL_MS;
      try {
        job = await getJob(server, id, headers, controller.signal);
        if (isTerminal(job.status)) return { job, timedOut: false };
      } catch (error) {
        const missingRoute = error?.status === 404 && error.message !== "job not found";
        if (!missingRoute && !isRetryableRelayError(error)) throw error;
        pollDelayMs = Math.max(pollDelayMs, error.retryAfterMs ?? 0);
      }
      await timers.setTimeout(Math.min(pollDelayMs, timeoutMs), undefined, { signal: controller.signal });
    }
  } catch (error) {
    if (!controller.signal.aborted) throw error;
    return { job, timedOut: true };
  } finally {
    clearTimeout(timer);
  }
}

export function parseWaitMs(value) {
  if (value === undefined) return 30000;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.min(Math.max(parsed, 0), 300000) : 30000;
}

function isTerminal(status) {
  return ["completed", "failed", "cancelled"].includes(status);
}

function isJobStatus(status) {
  return status === "queued" || status === "running" || isTerminal(status);
}

export function parseArgs(args) {
  const result = {};
  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index];
    if (!arg.startsWith("--")) continue;
    const separator = arg.indexOf("=");
    const key = arg.slice(2, separator === -1 ? undefined : separator);
    const inline = separator === -1 ? undefined : arg.slice(separator + 1);
    if (inline !== undefined) {
      result[key.replaceAll("-", "_")] = inline;
    } else if (index + 1 < args.length && !args[index + 1].startsWith("--")) {
      result[key.replaceAll("-", "_")] = args[++index];
    } else {
      result[key.replaceAll("-", "_")] = true;
    }
  }
  return result;
}

function printHelp() {
  console.log(`agent-relay\n\nCommands:\n  agent-relay server [--host 127.0.0.1] [--port 8787] [--db ./data/agent-relay.db]\n  agent-relay worker --server http://... --agent claude@macbook --host macbook --kind probe [--task-timeout-ms 600000]\n  agent-relay task --server https://... --target-agent codex@macbook --prompt "..." [--workflow prompt]\n  agent-relay task status --server https://... --job-id ID\n  agent-relay task wait --server https://... --job-id ID [--wait-ms 30000]\n  agent-relay task cancel --server https://... --job-id ID\n\nTask workflows:\n${listWorkflows().map(({ name, description }) => `  ${name.padEnd(10)} ${description}`).join("\n")}\n\nEnvironment:\n  AGENT_RELAY_TOKEN  Require Bearer authentication when set.\n  AGENT_RELAY_URL    Worker server URL.\n  AGENT_ID           Worker agent ID or default requester.\n  HOST_ID            Worker host ID.\n  AGENT_RELAY_TASK_TIMEOUT_MS  Maximum worker task runtime.`);
}
