#!/usr/bin/env node
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { constants } from "node:fs";
import { chmod, lstat, mkdir, open, readFile, realpath, rename, stat } from "node:fs/promises";
import { DatabaseSync } from "node:sqlite";
import { setTimeout as delay } from "node:timers/promises";
import { jsonExceedsDepth } from "../src/body.js";
import { assertRelayCheck, normalizeRelayBaseUrl, requestJson, stringifyRelayJson } from "../src/http.js";
import {
  fileConflictsWithPaths, fileIdentityMatches, ignoreUnavailableMetadata, pathInResolvedDirectory,
  preparePrivateLockFile, sameFileIdentity, symlinkLocations, writePrivateFile
} from "../src/files.js";

const STATE_LOCK_TIMEOUT_MS = 5_000;
const STATE_LOCK_RETRY_MS = 20;
const OUTPUT_COLLISION = "EMONITOROUTPUTCOLLISION";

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
  const stateFiles = monitorStateFiles(stateFile);
  await assertSeparateMonitorOutputs(logFile, stateFiles, tokenFile);
  const resolvedToken = token || await readTokenFile(tokenFile).catch(() => "");
  const check = await reserveCheck(stateFile, tokenFile).catch((error) => {
    if (error.code === OUTPUT_COLLISION) throw error;
    return { checkedAt: new Date().toISOString(), error };
  });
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

  let log;
  let logError;
  try { log = await openMonitorLog(logFile, stateFiles, tokenFile, check.location?.lock); }
  catch (error) { logError = error; }
  const pendingWrites = [logError ? Promise.reject(logError) : appendLog(log, event)];
  if (check.error) pendingWrites.push(Promise.reject(check.error));
  else if (logError?.code !== OUTPUT_COLLISION) pendingWrites.push(publishState(stateFile, tokenFile, event, check.location));
  const writes = await Promise.allSettled(pendingWrites);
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

async function reserveCheck(stateFile, tokenFile) {
  return withStateTransaction(stateFile, tokenFile, async (database, { statePath, location }) => {
    database.exec(`
      CREATE TABLE IF NOT EXISTS monitor_checks (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        sequence INTEGER NOT NULL
      )
    `);
    const published = await readStateSequence(statePath);
    const { sequence } = database.prepare(`
      INSERT INTO monitor_checks (id, sequence) VALUES (1, :published + 1)
      ON CONFLICT (id) DO UPDATE SET sequence = max(sequence, :published) + 1
      RETURNING sequence
    `).get({ published });
    return { sequence, checkedAt: new Date().toISOString(), location };
  });
}

async function publishState(stateFile, tokenFile, event, location) {
  await withStateTransaction(stateFile, tokenFile, async (_database, { statePath, checkLocation }) => {
    if ((await readStateSequence(statePath)) >= event.check_sequence) return;
    const state = stringifyRelayJson(event, jsonExceedsDepth(event) ? undefined : 2);
    await writePrivateFile(statePath, `${state}\n`, {
      async install(temporary, destination) {
        await assertSeparateTokenFile(tokenFile, [destination]);
        await checkLocation();
        await rename(temporary, destination);
      }
    });
  }, location);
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

async function withStateTransaction(stateFile, tokenFile, operation, expected) {
  const configuredDirectory = path.dirname(stateFile);
  if (expected) await assertStateIdentity(stat, configuredDirectory, expected.directory, "directory");
  else await mkdir(configuredDirectory, { recursive: true, mode: 0o700 });
  const directory = await realpath(configuredDirectory);
  const statePath = path.join(directory, path.basename(stateFile));
  const filename = stateLockPath(statePath);
  const stateFiles = monitorStateFiles(statePath);
  const directoryIdentity = expected?.directory ?? await stat(directory, { bigint: true });
  const checkDirectory = async () => {
    await assertStateIdentity(stat, directory, directoryIdentity, "directory");
    if (configuredDirectory !== directory) await assertStateIdentity(stat, configuredDirectory, directoryIdentity, "directory");
  };
  await assertSeparateTokenFile(tokenFile, stateFiles);
  await checkDirectory();
  const lockIdentity = expected?.lock ?? preparePrivateLockFile(filename, "monitor state lock");
  const location = { directory: directoryIdentity, lock: lockIdentity };
  const checkLocation = async () => {
    await checkDirectory();
    return assertStateIdentity(lstat, filename, location.lock, "lock");
  };
  const lock = await checkLocation();
  if ((lock.mode & 0o777n) !== 0o600n) {
    await chmod(filename, 0o600);
    await checkLocation();
  }
  const lockUrl = pathToFileURL(filename);
  lockUrl.searchParams.set("mode", "rw");
  let database;
  try {
    database = new DatabaseSync(lockUrl.href);
  } catch (error) {
    await checkLocation();
    throw error;
  }
  try {
    database.exec("PRAGMA busy_timeout = 0");
    const deadline = performance.now() + STATE_LOCK_TIMEOUT_MS;
    for (;;) {
      await assertSeparateTokenFile(tokenFile, stateFiles);
      await checkLocation();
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
    await checkLocation();
    const result = await operation(database, { statePath, checkLocation, location });
    await checkLocation();
    database.exec("COMMIT");
    return result;
  } finally { database.close(); }
}

async function assertStateIdentity(readStat, filename, expected, kind) {
  const current = await readStat(filename, { bigint: true }).catch((error) => {
    if (error.code !== "ENOENT") throw error;
    return null;
  });
  if (!current || current.dev !== expected.dev || current.ino !== expected.ino ||
      (kind === "lock" && (!current.isFile() || current.nlink !== 1n))) {
    throw new Error(`monitor state ${kind} was replaced`);
  }
  return current;
}

function stateLockPath(stateFile) {
  const directory = path.dirname(stateFile);
  const separator = directory.endsWith(path.sep) ? "" : path.sep;
  return `${directory}${separator}.${path.basename(stateFile)}.lock.sqlite`;
}

function monitorStateFiles(stateFile) {
  const lockFile = stateLockPath(stateFile);
  return [stateFile, lockFile, `${lockFile}-journal`, `${lockFile}-wal`, `${lockFile}-shm`];
}

function outputCollision() {
  return Object.assign(new Error("monitor log must differ from the state file and its SQLite lock files"), { code: OUTPUT_COLLISION });
}

function tokenCollision() {
  return Object.assign(new Error("monitor token file must differ from the log, state file, and SQLite lock files"), { code: OUTPUT_COLLISION });
}

async function assertSeparateTokenFile(tokenFile, outputPaths) {
  if (await fileConflictsWithPaths(tokenFile, outputPaths)) throw tokenCollision();
}

async function assertSeparateMonitorOutputs(logFile, stateFiles, tokenFile, reservedLock) {
  const statePaths = await Promise.all(stateFiles.map(pathInResolvedDirectory));
  const logPaths = await symlinkLocations(logFile);
  const logIdentity = await stat(logFile, { bigint: true }).catch(ignoreUnavailableMetadata);
  if (statePaths.some((filename) => logPaths.has(filename)) ||
      sameFileIdentity(logIdentity, reservedLock) || await fileIdentityMatches(logIdentity, statePaths)) {
    throw outputCollision();
  }
  await assertSeparateTokenFile(tokenFile, [...logPaths, ...statePaths]);
}

async function openMonitorLog(logFile, stateFiles, tokenFile, reservedLock) {
  await assertSeparateMonitorOutputs(logFile, stateFiles, tokenFile, reservedLock);
  await mkdir(path.dirname(logFile), { recursive: true, mode: 0o700 });
  // A log pipe without a reader must not keep the scheduled check running.
  const flags = constants.O_WRONLY | constants.O_CREAT | constants.O_APPEND | constants.O_NONBLOCK;
  const handle = await open(logFile, flags, 0o600);
  try {
    const paths = await Promise.all(stateFiles.map(pathInResolvedDirectory));
    const identity = await handle.stat({ bigint: true });
    if (sameFileIdentity(identity, reservedLock) || await fileIdentityMatches(identity, paths)) throw outputCollision();
    if (await fileIdentityMatches(identity, [tokenFile])) throw tokenCollision();
    return handle;
  } catch (error) {
    await handle.close();
    throw error;
  }
}

async function appendLog(handle, event) {
  try {
    const line = Buffer.from(`${stringifyRelayJson(event)}\n`);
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
