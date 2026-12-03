#!/usr/bin/env node
import path from "node:path";
import { fileURLToPath } from "node:url";
import { constants } from "node:fs";
import { lstat, mkdir, open, readFile } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { jsonExceedsDepth } from "../src/body.js";
import { assertRelayCheck, normalizeRelayBaseUrl, requestJson, stringifyRelayJson } from "../src/http.js";
import { preparePrivateLockFile, sqliteFilename, writePrivateFile } from "../src/files.js";

const STATE_LOCK_TIMEOUT_MS = 5_000;
const STATE_LOCK_RETRY_MS = 20;

export async function checkRelay({
  baseUrl = process.env.AGENT_RELAY_MONITOR_URL ?? "http://127.0.0.1:8787",
  token = "",
  expectedAgentId = process.env.AGENT_RELAY_MONITOR_AGENT_ID ?? "probe@hung-mini",
  expectedCapability = process.env.AGENT_RELAY_MONITOR_CAPABILITY ?? "network.probe",
  fetchImpl = fetch,
  timeoutMs = 10_000
} = {}) {
  const url = normalizeRelayBaseUrl(baseUrl, "AGENT_RELAY_MONITOR_URL");
  const headers = token ? { authorization: `Bearer ${token}` } : {};
  const controller = new AbortController();
  const readCheck = async (route) => {
    const body = await requestJson(`${url}${route}`, { headers, fetchImpl, timeoutMs, signal: controller.signal });
    assertRelayCheck(route, body);
    return body;
  };
  try {
    const [health, readiness, agent] = await Promise.all([
      readCheck("/healthz"),
      readCheck("/readyz"),
      readCheck("/v1/agents").then(({ agents }) => {
        const worker = agents.find((candidate) => candidate?.id === expectedAgentId);
        if (!worker) throw new Error(`expected agent is missing: ${expectedAgentId}`);
        if (worker.status !== "online") throw new Error(`expected agent is ${worker.status}: ${expectedAgentId}`);
        if (expectedCapability && (!Array.isArray(worker.capabilities) || !worker.capabilities.includes(expectedCapability))) {
          throw new Error(`agent is missing capability ${expectedCapability}: ${expectedAgentId}`);
        }
        return worker;
      })
    ]);
    return { ok: true, health, readiness, agent };
  } finally { controller.abort(); }
}

export async function runMonitor({
  tokenFile = process.env.AGENT_RELAY_TOKEN_FILE ?? path.resolve("data/agent-relay.token"),
  logFile = process.env.AGENT_RELAY_MONITOR_LOG ?? path.resolve("data/logs/monitor.log"),
  stateFile = process.env.AGENT_RELAY_MONITOR_STATE ?? path.resolve("data/monitor-state.json"),
  baseUrl = process.env.AGENT_RELAY_MONITOR_URL ?? "http://127.0.0.1:8787",
  token = process.env.AGENT_RELAY_TOKEN,
  expectedAgentId = process.env.AGENT_RELAY_MONITOR_AGENT_ID ?? "probe@hung-mini",
  expectedCapability = process.env.AGENT_RELAY_MONITOR_CAPABILITY ?? "network.probe",
  fetchImpl = fetch,
  timeoutMs = 10_000
} = {}) {
  const resolvedToken = token || await readTokenFile(tokenFile).catch(() => "");
  const check = await reserveCheck(stateFile).catch((error) => ({ checkedAt: new Date().toISOString(), error }));
  const checkFields = { checked_at: check.checkedAt, check_sequence: check.sequence };
  const errors = [];
  let result;
  let event;
  try {
    result = await checkRelay({ baseUrl, token: resolvedToken, expectedAgentId, expectedCapability, fetchImpl, timeoutMs });
    event = { ...checkFields, status: "ok", agent: result.agent };
  } catch (error) {
    errors.push(error);
    event = { ...checkFields, status: "error", error: error.message };
  }

  const writes = await Promise.allSettled([
    appendLog(logFile, event),
    check.error ? Promise.reject(check.error) : publishState(stateFile, event)
  ]);
  for (const write of writes) {
    if (write.status === "rejected") errors.push(write.reason);
  }
  if (errors.length > 1) throw new AggregateError(errors, errors.map(({ message }) => message).join("\n"));
  if (errors.length === 1) throw errors[0];
  return result;
}

async function readTokenFile(filename) {
  // A fallback path can point to a pipe with no writer.
  const handle = await open(filename, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    if (!(await handle.stat()).isFile()) return "";
    return (await handle.readFile("utf8")).trim();
  } finally { await handle.close(); }
}

async function reserveCheck(stateFile) {
  return withStateTransaction(stateFile, async (database) => {
    database.exec(`
      CREATE TABLE IF NOT EXISTS monitor_checks (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        sequence INTEGER NOT NULL
      )
    `);
    const published = await readStateSequence(stateFile);
    const { sequence } = database.prepare(`
      INSERT INTO monitor_checks (id, sequence) VALUES (1, :published + 1)
      ON CONFLICT (id) DO UPDATE SET sequence = max(sequence, :published) + 1
      RETURNING sequence
    `).get({ published });
    return { sequence, checkedAt: new Date().toISOString() };
  });
}

async function publishState(stateFile, event) {
  await withStateTransaction(stateFile, async () => {
    if ((await readStateSequence(stateFile)) >= event.check_sequence) return;
    const state = stringifyRelayJson(event, jsonExceedsDepth(event) ? undefined : 2);
    await writePrivateFile(stateFile, `${state}\n`);
  });
}

async function readStateSequence(stateFile) {
  try {
    if (!(await lstat(stateFile)).isFile()) return 0;
    const { check_sequence: sequence } = JSON.parse(await readFile(stateFile, "utf8")) ?? {};
    return Number.isSafeInteger(sequence) && sequence > 0 ? sequence : 0;
  } catch (error) {
    if (error.code === "ENOENT" || error instanceof SyntaxError) return 0;
    throw error;
  }
}

async function withStateTransaction(stateFile, operation) {
  const directory = path.dirname(stateFile);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const filename = path.join(directory, `.${path.basename(stateFile)}.lock.sqlite`);
  preparePrivateLockFile(filename, "monitor state lock");
  const database = new DatabaseSync(sqliteFilename(filename));
  try {
    database.exec("PRAGMA busy_timeout = 0");
    const deadline = performance.now() + STATE_LOCK_TIMEOUT_MS;
    for (;;) {
      try {
        database.exec("BEGIN EXCLUSIVE");
        break;
      } catch (error) {
        const code = error.errcode & 0xff;
        if (code !== 5 && code !== 6) throw error;
        const remaining = deadline - performance.now();
        if (remaining <= 0) throw new Error("timed out waiting for the monitor state lock", { cause: error });
        await delay(Math.min(remaining, STATE_LOCK_RETRY_MS));
      }
    }
    const result = await operation(database);
    database.exec("COMMIT");
    return result;
  } finally { database.close(); }
}

async function appendLog(logFile, event) {
  await mkdir(path.dirname(logFile), { recursive: true, mode: 0o700 });
  const line = Buffer.from(`${stringifyRelayJson(event)}\n`);
  // A log pipe without a reader must not keep the scheduled check running.
  const flags = constants.O_WRONLY | constants.O_CREAT | constants.O_APPEND | constants.O_NONBLOCK;
  const handle = await open(logFile, flags, 0o600);
  try {
    // One append keeps concurrent writes from splitting a JSON log record.
    const { bytesWritten } = await handle.write(line);
    if (bytesWritten !== line.length) throw new Error("monitor log record was only partially written");
  } finally { await handle.close(); }
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  runMonitor()
    .then((result) => console.log(stringifyRelayJson(result)))
    .catch((error) => {
      console.error(`relay monitor failed: ${error.message}`);
      process.exitCode = 1;
    });
}
