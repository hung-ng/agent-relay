import { DatabaseSync } from "node:sqlite";
import { randomUUID } from "node:crypto";
import { chmodSync } from "node:fs";
import { sqliteFilename } from "./files.js";
import {
  MAX_ENCODED_ID_LENGTH,
  MAX_ENCODED_REPLY_ID_LENGTH,
  normalizeRecordId,
  replyIdForMessage,
  validateAgentId,
  validateIdentifier,
  validateRecordId
} from "./identifiers.js";
import {
  messageTypeExpectsReply,
  normalizeCapabilities,
  normalizeMetadata,
  requiredAgentKindForJob,
  supportsCapability
} from "./routing.js";

const ADDRESSABLE_MESSAGE_ID = `relay_addressable_id(id, CAST(id AS BLOB), ${MAX_ENCODED_REPLY_ID_LENGTH})`;
const ADDRESSABLE_JOB_ID = `relay_addressable_id(id, CAST(id AS BLOB), ${MAX_ENCODED_ID_LENGTH})`;
const MESSAGE_REPLY_ROUTE_IS_VALID = "(NOT relay_message_type_expects_reply(type) OR relay_addressable_agent_id(sender, CAST(sender AS BLOB)))";
const HAS_UNTARGETED_CLAIMANT = "target_agent IS NULL AND relay_addressable_agent_id(claimed_by, CAST(claimed_by AS BLOB))";
const MESSAGE_COLUMNS = "id, conversation_id, sender, recipient, type, payload, status, created_at, delivered_at, acknowledged_at";
const JOB_COLUMNS = `id, kind, required_capability, requested_by, target_agent, source_host, target_host, payload, status,
  result, error, attempts, max_attempts, created_at, started_at, completed_at, claimed_by, claim_token, retry_agent`;
const AGENT_CAPABILITIES = `CASE WHEN ${readableTextSql("capabilities")} THEN capabilities END AS capabilities`;
const AGENT_COLUMNS = `id, host_id, kind, ${AGENT_CAPABILITIES},
  CASE WHEN ${readableTextSql("metadata")} THEN metadata END AS metadata, status, last_seen, created_at`;
const DATABASE_BUSY_TIMEOUT_MS = 5_000;
const SQLITE_BUSY = 5;
const SQLITE_LOCKED = 6;
const WAL_STARTUP_RETRY_MS = 20;
const now = () => new Date().toISOString();
const AGENT_STALE_AGE_MS = 45_000;
const staleAgentCutoff = (maxAgeMs = AGENT_STALE_AGE_MS, at = Date.now()) => new Date(at - maxAgeMs).toISOString();

function readableTextSql(column) {
  // Detect raw NULs in SQLite before the driver can truncate the text it returns.
  return `(typeof(${column}) = 'text' AND instr(${column}, char(0)) = 0)`;
}

function readableJsonSql(column) {
  return `(${readableTextSql(column)} AND (json_valid(${column}) OR relay_readable_json(${column})))`;
}

function tryParseJson(value) {
  try {
    return JSON.parse(value);
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    return undefined;
  }
}

function readAgentCapabilities(value) {
  const capabilities = tryParseJson(value);
  return Array.isArray(capabilities) && capabilities.every((capability) => typeof capability === "string") ? capabilities : [];
}

function effectiveAgentStatus(agent, cutoff) {
  return agent.status === "online" && agent.last_seen < cutoff ? "offline" : agent.status;
}

export function isSqliteLockError(error) {
  if (error?.code !== "ERR_SQLITE_ERROR") return false;
  // Extended SQLite result codes put the primary code in the low byte.
  const code = error.errcode & 0xff;
  return code === SQLITE_BUSY || code === SQLITE_LOCKED;
}

function openStoreDatabase(filename) {
  const db = new DatabaseSync(sqliteFilename(filename));
  try {
    if (filename !== ":memory:") chmodSync(filename, 0o600);
    // SQLite can skip its busy handler when WAL promotion needs to upgrade a lock.
    db.exec("PRAGMA busy_timeout = 0;");
    const deadline = performance.now() + DATABASE_BUSY_TIMEOUT_MS;
    const sleeper = new Int32Array(new SharedArrayBuffer(4));
    for (;;) {
      try {
        db.exec("PRAGMA journal_mode = WAL;");
        break;
      } catch (error) {
        const remaining = deadline - performance.now();
        if (!isSqliteLockError(error) || remaining <= 0) throw error;
        Atomics.wait(sleeper, 0, 0, Math.min(remaining, WAL_STARTUP_RETRY_MS));
      }
    }
    db.exec(`PRAGMA busy_timeout = ${DATABASE_BUSY_TIMEOUT_MS}; PRAGMA foreign_keys = ON;`);
    return db;
  } catch (error) {
    db.close();
    throw error;
  }
}

export class Store {
  constructor(filename = "./data/agent-relay.db", { onRecoveredJob } = {}) {
    this.onRecoveredJob = onRecoveredJob;
    this.db = openStoreDatabase(filename);
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS agents (
        id TEXT PRIMARY KEY,
        host_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        capabilities TEXT NOT NULL DEFAULT '[]',
        metadata TEXT NOT NULL DEFAULT '{}',
        status TEXT NOT NULL DEFAULT 'online',
        last_seen TEXT NOT NULL,
        created_at TEXT NOT NULL
      );

      CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        conversation_id TEXT,
        sender TEXT NOT NULL,
        recipient TEXT NOT NULL,
        type TEXT NOT NULL DEFAULT 'message',
        payload TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'queued',
        created_at TEXT NOT NULL,
        delivered_at TEXT,
        acknowledged_at TEXT
      );

      CREATE TABLE IF NOT EXISTS jobs (
        id TEXT PRIMARY KEY,
        kind TEXT NOT NULL,
        required_capability TEXT,
        requested_by TEXT NOT NULL,
        target_agent TEXT,
        source_host TEXT,
        target_host TEXT,
        payload TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'queued',
        result TEXT,
        error TEXT,
        attempts INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 3,
        created_at TEXT NOT NULL,
        started_at TEXT,
        completed_at TEXT,
        claimed_by TEXT,
        claim_token TEXT,
        retry_agent TEXT
      );

      CREATE INDEX IF NOT EXISTS messages_recipient_status
        ON messages(recipient, status, created_at);
      CREATE INDEX IF NOT EXISTS messages_recipient_created
        ON messages(recipient, created_at);
      CREATE INDEX IF NOT EXISTS jobs_status_created
        ON jobs(status, created_at);
      CREATE INDEX IF NOT EXISTS jobs_target_status_created
        ON jobs(target_agent, status, created_at);
      CREATE INDEX IF NOT EXISTS agents_host
        ON agents(host_id, status);
    `);
    migrateJobColumns(this.db);
    this.db.exec(`
      CREATE INDEX IF NOT EXISTS jobs_retry_agent_created ON jobs(retry_agent, created_at)
      WHERE target_agent IS NULL AND status = 'queued' AND retry_agent IS NOT NULL;

      -- Clear the hint even when an older coordinator takes the job out of the queue.
      CREATE TRIGGER IF NOT EXISTS jobs_clear_retry_agent_after_queue
      AFTER UPDATE OF status ON jobs
      WHEN OLD.status = 'queued' AND NEW.status <> 'queued' AND NEW.retry_agent IS NOT NULL
      BEGIN
        UPDATE jobs SET retry_agent = NULL WHERE id = NEW.id;
      END;
    `);
    const { encoding } = this.db.prepare("PRAGMA encoding").get();
    const decoder = new TextDecoder(encoding, { fatal: true, ignoreBOM: true });
    const addressable = (id, bytes, validate, limit) => {
      if (typeof id !== "string") return 0;
      try {
        // SQLite text reads can truncate NUL or replace undecodable bytes.
        if (decoder.decode(bytes) !== id) return 0;
        validate(id, limit);
        return 1;
      } catch {
        return 0;
      }
    };
    const validateRecord = (id, limit) => validateRecordId(id, "record id", limit);
    const options = { deterministic: true, directOnly: true };
    this.db.function("relay_addressable_id", options, (id, bytes, maxEncodedLength) => {
      return addressable(id, bytes, validateRecord, maxEncodedLength);
    });
    this.db.function("relay_addressable_agent_id", options, (id, bytes) => {
      return addressable(id, bytes, validateAgentId);
    });
    // Use the same legacy type classification for replay and delivery on every runtime.
    this.db.function("relay_message_type_expects_reply", options, (type) => Number(messageTypeExpectsReply(type)));
    this.db.function("relay_readable_json", options, (value) => Number(tryParseJson(value) !== undefined));
    // Each row in a pending batch uses the same agent capability list.
    let cachedCapabilityJson;
    let cachedCapabilities;
    this.db.function("relay_supports_job", options, (capabilityJson, agentKind, required, jobKind, workflow, executionMode, legacyPayload) => {
      if (capabilityJson !== cachedCapabilityJson) {
        cachedCapabilities = readAgentCapabilities(capabilityJson);
        cachedCapabilityJson = capabilityJson;
      }
      if (!supportsCapability(cachedCapabilities, required)) return 0;
      try {
        // Legacy payloads can exceed SQLite's JSON depth limit and still be valid in JavaScript.
        const payload = legacyPayload === null
          ? { workflow: JSON.parse(workflow), execution_mode: JSON.parse(executionMode) }
          : JSON.parse(legacyPayload);
        const requiredKind = requiredAgentKindForJob(jobKind, payload);
        return Number(requiredKind === null || requiredKind === agentKind);
      } catch {
        return 0;
      }
    });
  }

  close() {
    this.db.close();
  }

  checkReady() {
    this.db.prepare(`
      SELECT EXISTS (
        SELECT id, host_id, kind, capabilities, metadata, status, last_seen, created_at FROM agents
      ), EXISTS (
        SELECT id, conversation_id, sender, recipient, type, payload, status, created_at, delivered_at, acknowledged_at
        FROM messages
      ), EXISTS (
        SELECT ${JOB_COLUMNS}
        FROM jobs
      )
    `).get();
    return true;
  }

  registerAgent({ id, hostId, kind = "unknown", capabilities = [], metadata = {} }) {
    validateAgentId(id);
    validateIdentifier(hostId, "host_id");
    const normalizedKind = typeof kind === "string" && kind.trim() ? kind : "unknown";
    validateIdentifier(normalizedKind, "kind");
    const normalizedCapabilities = normalizeCapabilities(capabilities);
    const normalizedMetadata = normalizeMetadata(metadata);
    return this.#withAgentJobRecovery(id, (timestamp) => {
      this.db.prepare(`
        INSERT INTO agents (id, host_id, kind, capabilities, metadata, status, last_seen, created_at)
        VALUES (?, ?, ?, ?, ?, 'online', ?, ?)
        ON CONFLICT(id) DO UPDATE SET
          host_id = excluded.host_id,
          kind = excluded.kind,
          capabilities = excluded.capabilities,
          metadata = excluded.metadata,
          status = 'online',
          last_seen = excluded.last_seen
      `).run(id, hostId, normalizedKind, JSON.stringify(normalizedCapabilities), JSON.stringify(normalizedMetadata), timestamp, timestamp);
      return this.getAgent(id);
    });
  }

  heartbeat(id) {
    validateAgentId(id);
    return this.#withAgentJobRecovery(id, (timestamp) => {
      const result = this.db.prepare(
        "UPDATE agents SET status = 'online', last_seen = ? WHERE id = ?"
      ).run(timestamp, id);
      return result.changes > 0 ? this.getAgent(id) : null;
    });
  }

  #withAgentJobRecovery(id, write) {
    // Sample liveness under the write lock before registration makes the worker online.
    const { recovered, result } = this.#withWriteTransaction(() => {
      const time = Date.now();
      const timestamp = new Date(time).toISOString();
      const current = this.db.prepare("SELECT status, last_seen FROM agents WHERE id = ?").get(id);
      const expired = !current || effectiveAgentStatus(current, staleAgentCutoff(AGENT_STALE_AGE_MS, time)) === "offline";
      const recovered = expired ? this.#requeueJobs(timestamp, id) : [];
      return { recovered, result: write(timestamp, expired) };
    });
    for (const job of recovered) this.onRecoveredJob?.(job, id);
    return result;
  }

  #withWriteTransaction(write) {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const result = write();
      this.db.exec("COMMIT");
      return result;
    } catch (error) {
      try {
        this.db.exec("ROLLBACK");
      } catch (rollbackError) {
        // SQLite can already have rolled back after a full-database error.
        if (rollbackError.message !== "cannot rollback - no transaction is active") {
          throw new AggregateError([error, rollbackError], error.message);
        }
      }
      throw error;
    }
  }

  getAgent(id) {
    validateAgentId(id);
    const row = this.db.prepare(`SELECT ${AGENT_COLUMNS} FROM agents WHERE id = ?`).get(id);
    return row ? this.#agent(row) : null;
  }

  listAgents() {
    const cutoff = staleAgentCutoff();
    return this.db.prepare(`SELECT ${AGENT_COLUMNS} FROM agents ORDER BY id`).all()
      .map((row) => this.#agent(row, effectiveAgentStatus(row, cutoff)));
  }

  findAgentForHost(hostId, capability, { kind = null } = {}) {
    validateIdentifier(hostId, "host_id");
    const rows = this.db.prepare(`
      SELECT ${AGENT_COLUMNS} FROM agents
      WHERE host_id = ? AND status = 'online' AND last_seen >= ? AND (? IS NULL OR kind = ?)
        AND relay_addressable_agent_id(id, CAST(id AS BLOB))
      ORDER BY last_seen DESC
    `).all(hostId, staleAgentCutoff(), kind, kind);
    const match = rows.find((row) => supportsCapability(readAgentCapabilities(row.capabilities), capability));
    return match ? this.#agent(match) : null;
  }

  agentSupports(agentId, capability) {
    const agent = this.getAgent(agentId);
    return Boolean(agent && effectiveAgentStatus(agent, staleAgentCutoff()) === "online"
      && supportsCapability(agent.capabilities, capability));
  }

  markStale(maxAgeMs) {
    return this.db.prepare(
      "UPDATE agents SET status = 'offline' WHERE status = 'online' AND last_seen < ?"
    ).run(staleAgentCutoff(maxAgeMs)).changes;
  }

  refreshStaleJobs({ waitForLock = true, notify = false } = {}) {
    const previousClaimants = notify && this.onRecoveredJob ? new Map() : null;
    const recovered = this.withLockWait(waitForLock, () => {
      this.markStale();
      return previousClaimants
        ? this.#withWriteTransaction(() => this.#requeueJobs(now(), undefined, previousClaimants))
        : this.requeueStaleJobs();
    });
    if (previousClaimants) {
      for (const job of recovered) this.onRecoveredJob(job, previousClaimants.get(job.id));
    }
    return recovered;
  }

  withLockWait(waitForLock, operation) {
    if (waitForLock) return operation();
    const timeout = this.db.prepare("PRAGMA busy_timeout").get().timeout;
    if (!timeout) return operation();
    // The operation runs synchronously on this connection while its busy timeout is disabled.
    this.db.exec("PRAGMA busy_timeout = 0");
    try { return operation(); }
    finally { this.db.exec(`PRAGMA busy_timeout = ${timeout}`); }
  }

  requeueStaleJobs() {
    return this.#requeueJobs(now());
  }

  #requeueJobs(timestamp, agentId, previousClaimants) {
    const owner = "COALESCE(jobs.claimed_by, jobs.target_agent)";
    const expiredOwner = agentId === undefined
      ? `${owner} IS NOT NULL AND NOT EXISTS (SELECT 1 FROM agents WHERE id = ${owner} AND status <> 'offline')`
      : `${owner} = ?`;
    const ownerParameters = agentId === undefined ? [] : [agentId];
    if (previousClaimants) {
      // The update clears the claimant. Capture any additional event recipient under the same write lock.
      const claimants = this.db.prepare(`
        SELECT id, claimed_by FROM jobs
        WHERE status = 'running' AND ${expiredOwner} AND claimed_by IS NOT target_agent
          AND relay_addressable_agent_id(claimed_by, CAST(claimed_by AS BLOB)) AND ${ADDRESSABLE_JOB_ID}
      `).all(...ownerParameters);
      for (const { id, claimed_by: claimant } of claimants) previousClaimants.set(id, claimant);
    }
    const rows = this.db.prepare(`
      UPDATE jobs
      SET status = CASE WHEN attempts >= max_attempts THEN 'failed' ELSE 'queued' END,
          error = 'worker went offline before completing the job',
          completed_at = CASE WHEN attempts >= max_attempts THEN ? ELSE NULL END,
          retry_agent = CASE WHEN attempts < max_attempts AND ${HAS_UNTARGETED_CLAIMANT} THEN claimed_by END,
          started_at = NULL, claimed_by = NULL, claim_token = NULL
      WHERE status = 'running' AND ${expiredOwner}
      RETURNING *, CAST(created_at AS TEXT) AS recovery_order,
        (${ADDRESSABLE_JOB_ID} AND ${readableTextSql("payload")}
          AND (result IS NULL OR ${readableTextSql("result")})) AS publishable
    `).all(timestamp, ...ownerParameters).filter((row) => row.publishable);
    const jobs = [];
    rows.sort((left, right) => left.recovery_order.localeCompare(right.recovery_order));
    for (const row of rows) {
      try {
        jobs.push(this.#job(row));
      } catch (error) {
        // Recovery can update job state even when old JSON cannot be included in an event.
        if (!(error instanceof SyntaxError)) throw error;
      }
    }
    return jobs;
  }

  createMessage({ id, conversationId = null, sender, recipient, type = "message", payload }, { onCreated } = {}) {
    const messageId = normalizeRecordId(id, "message id", MAX_ENCODED_REPLY_ID_LENGTH);
    const existing = this.getMessage(messageId);
    if (existing) return existing;
    const normalizedType = typeof type === "string" && type.trim() ? type : "message";
    validateIdentifier(normalizedType, "message type");
    validateRecordId(messageId, "message id", normalizedType === "reply" ? MAX_ENCODED_REPLY_ID_LENGTH : MAX_ENCODED_ID_LENGTH);
    validateAgentId(sender, "sender");
    validateAgentId(recipient, "recipient");
    if (conversationId !== null) validateIdentifier(conversationId, "conversation_id");
    const timestamp = now();
    const insert = this.db.prepare(`
      INSERT INTO messages
        (id, conversation_id, sender, recipient, type, payload, status, created_at)
      VALUES (?, ?, ?, ?, ?, ?, 'queued', ?)
      ON CONFLICT(id) DO NOTHING
    `).run(messageId, conversationId, sender, recipient, normalizedType, JSON.stringify(payload ?? {}), timestamp);
    const message = this.getMessage(messageId);
    if (insert.changes > 0 && message) onCreated?.(message);
    return message;
  }

  getMessage(id) {
    validateRecordId(id, "message id", MAX_ENCODED_REPLY_ID_LENGTH);
    const row = this.db.prepare("SELECT * FROM messages WHERE id = ?").get(id);
    return row ? this.#message(row) : null;
  }

  hasStoredReply(message) {
    if (!messageTypeExpectsReply(message.type)) return false;
    const replies = this.db.prepare(`
      SELECT payload FROM messages
      WHERE id IN (?, ?) AND type = 'reply'
        AND sender = ? AND recipient = ? AND conversation_id IS ?
        AND ${readableTextSql("payload")}
    `).all(replyIdForMessage(message.id), replyIdForMessage(message.id, { alternate: true }),
      message.recipient, message.sender, message.conversation_id);
    return replies.some(({ payload }) => tryParseJson(payload)?.in_reply_to === message.id);
  }

  getMessages(recipient, limit = 50) {
    validateAgentId(recipient, "recipient");
    const rows = this.db.prepare(`
      SELECT * FROM messages
      WHERE recipient = ? AND ${readableJsonSql("payload")}
      ORDER BY created_at DESC, rowid DESC
      LIMIT ?
    `).all(recipient, normalizeLimit(limit));
    return rows.map((row) => this.#message(row));
  }

  getPendingMessages(recipient, limit = 50, { waitForLock = true } = {}) {
    validateAgentId(recipient, "recipient");
    const pendingQueries = ["queued", "delivered"].map((status) => `
      SELECT *, rowid AS pending_rowid FROM messages
      WHERE recipient = :recipient AND status = '${status}' AND ${ADDRESSABLE_MESSAGE_ID}
        AND ${readableJsonSql("payload")}
    `);
    const rows = this.withLockWait(waitForLock, () => {
      const pending = this.db.prepare(`
        ${pendingQueries.join("UNION ALL")}
        ORDER BY created_at ASC, pending_rowid ASC
        LIMIT :limit
      `);
      pending.setReadBigInts(true);
      return pending.all({ recipient, limit: normalizeLimit(limit) });
    });
    return rows.map((row) => this.#message(row));
  }

  getPendingWork(agentId, limit = 50, {
    idsOnly = false, includeJobState = false, replyableOnly = false, supportedJobsOnly = false, pagination = null
  } = {}) {
    validateAgentId(agentId);
    const boundedLimit = normalizeLimit(limit);
    const replyableFilter = replyableOnly ? `AND ${MESSAGE_REPLY_ROUTE_IS_VALID}` : "";
    const paged = pagination !== null;
    const { rows: messageRows, next: nextMessage } = readPendingRecords(this.db, {
      table: "messages",
      columns: idsOnly ? "id" : MESSAGE_COLUMNS,
      scopes: ["recipient = :agentId AND status = 'queued'", "recipient = :agentId AND status = 'delivered'"],
      filters: `AND ${ADDRESSABLE_MESSAGE_ID} AND ${readableJsonSql("payload")} ${replyableFilter}`,
      parameters: { agentId }, limit: boundedLimit, idsOnly, paged, cursor: pagination?.messagesAfter
    });
    const result = {
      messages: messageRows.map((row) => withPendingCursor(idsOnly ? { id: row.id } : this.#message(row), row)),
      jobs: []
    };
    if (paged) result.next = { messages: nextMessage, jobs: null };
    const agent = supportedJobsOnly
      ? this.db.prepare(`SELECT ${AGENT_CAPABILITIES}, kind FROM agents WHERE id = ?`).get(agentId)
      : null;
    if (supportedJobsOnly && !agent) return result;
    const jobSupportFilter = agent ? `
      AND CASE
        WHEN NOT ${readableTextSql("payload")} THEN 0
        WHEN json_valid(payload) THEN relay_supports_job(:capabilities, :agentKind, required_capability, kind,
          payload -> '$.workflow', payload -> '$.execution_mode', NULL)
        ELSE relay_supports_job(:capabilities, :agentKind, required_capability, kind, NULL, NULL, payload)
      END
    ` : "";
    const jobParameters = { agentId };
    if (agent) Object.assign(jobParameters, { capabilities: agent.capabilities, agentKind: agent.kind });
    const jobIdColumns = includeJobState ? "id, status, attempts" : "id";
    const jobPayloadFilter = !idsOnly && !agent ? `AND ${readableJsonSql("payload")}` : "";
    const jobResultFilter = !idsOnly || agent ? `AND (result IS NULL OR result = '' OR ${readableJsonSql("result")})` : "";
    const { rows: jobRows, next: nextJob } = readPendingRecords(this.db, {
      table: "jobs",
      columns: idsOnly ? jobIdColumns : JOB_COLUMNS,
      scopes: [
        "target_agent = :agentId AND status = 'queued'",
        "target_agent = :agentId AND status = 'running'",
        "target_agent IS NULL AND status = 'queued' AND retry_agent = :agentId",
        "target_agent IS NULL AND status = 'running' AND claimed_by = :agentId"
      ],
      filters: `AND ${ADDRESSABLE_JOB_ID} ${jobSupportFilter} ${jobPayloadFilter} ${jobResultFilter}`,
      parameters: jobParameters, limit: boundedLimit, idsOnly, paged, cursor: pagination?.jobsAfter
    });
    result.jobs = jobRows.map((row) => {
      if (!idsOnly) return withPendingCursor(this.#job(row), row);
      const { id, status, attempts } = row;
      return withPendingCursor(includeJobState ? { id, status, attempts } : { id }, row);
    });
    if (paged) result.next.jobs = nextJob;
    return result;
  }

  markMessageDelivered(id) {
    return this.#transitionMessage(id, null, "delivered");
  }

  markMessageDeliveredBy(id, agentId, { replyableOnly = false } = {}) {
    validateAgentId(agentId);
    return this.#transitionMessage(id, agentId, "delivered", replyableOnly);
  }

  acknowledgeMessage(id) {
    return this.#transitionMessage(id, null, "acknowledged");
  }

  acknowledgeMessageBy(id, agentId) {
    validateAgentId(agentId);
    return this.#transitionMessage(id, agentId, "acknowledged");
  }

  #transitionMessage(id, agentId, status, replyableOnly = false) {
    const message = this.getMessage(id);
    if (!message || (agentId && message.recipient !== agentId)) return null;
    if (replyableOnly && message.status !== "acknowledged") {
      const addressable = this.db.prepare(`SELECT 1 FROM messages WHERE id = ? AND ${MESSAGE_REPLY_ROUTE_IS_VALID}`).get(id);
      if (!addressable) throw Object.assign(new Error("message reply address cannot be used"), { status: 422 });
    }
    if (status === "delivered" && ["queued", "delivered"].includes(message.status)) {
      this.db.prepare(
        "UPDATE messages SET status = 'delivered', delivered_at = ? WHERE id = ? AND status IN ('queued', 'delivered')"
      ).run(now(), id);
    } else if (status === "acknowledged" && ["queued", "delivered"].includes(message.status)) {
      this.db.prepare(
        "UPDATE messages SET status = 'acknowledged', acknowledged_at = ? WHERE id = ? AND status IN ('queued', 'delivered')"
      ).run(now(), id);
    }
    return this.getMessage(id);
  }

  createDispatchedJob(id, resolveInput) {
    return this.#withWriteTransaction(() => {
      const existing = id ? this.getJob(id) : null;
      if (existing) return { job: existing, created: false };
      return { job: this.createJob({ ...resolveInput(), id }), created: true };
    });
  }

  createJob({ id, kind, requiredCapability = null, maxAttempts = 3, requestedBy, targetAgent = null, sourceHost = null, targetHost = null, payload = {} }) {
    const jobId = normalizeRecordId(id, "job id");
    const existing = this.getJob(jobId);
    if (existing) return existing;
    validateIdentifier(kind, "kind");
    if (requiredCapability !== null) validateIdentifier(requiredCapability, "capability");
    validateAgentId(requestedBy, "requested_by");
    if (targetAgent !== null) validateAgentId(targetAgent, "target_agent");
    if (sourceHost !== null) validateIdentifier(sourceHost, "source_host");
    if (targetHost !== null) validateIdentifier(targetHost, "target_host");
    const timestamp = now();
    const parsedAttempts = Number(maxAttempts);
    const boundedAttempts = Number.isFinite(parsedAttempts) ? Math.min(Math.max(Math.floor(parsedAttempts) || 3, 1), 10) : 3;
    this.db.prepare(`
      INSERT INTO jobs
        (id, kind, required_capability, requested_by, target_agent, source_host, target_host, payload, status, attempts, max_attempts, created_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'queued', 0, ?, ?)
      ON CONFLICT(id) DO NOTHING
    `).run(jobId, kind, requiredCapability, requestedBy, targetAgent, sourceHost, targetHost, JSON.stringify(payload ?? {}), boundedAttempts, timestamp);
    return this.getJob(jobId);
  }

  getJob(id, { waitForLock = true } = {}) {
    validateRecordId(id, "job id");
    const row = this.withLockWait(waitForLock, () => this.db.prepare("SELECT * FROM jobs WHERE id = ?").get(id));
    return row ? this.#job(row) : null;
  }

  claimJob(id, agentId, { withToken = true } = {}) {
    validateRecordId(id, "job id");
    validateAgentId(agentId);
    return this.#claimJob(id, agentId, withToken, now());
  }

  claimJobForAgent(id, agentId, { claimTokenVersion } = {}) {
    validateRecordId(id, "job id");
    validateAgentId(agentId);
    return this.#withAgentJobRecovery(agentId, (timestamp, expired) => {
      const existing = this.getJob(id);
      if (!existing) return { status: 404, error: "job not found" };
      const agent = this.getAgent(agentId);
      if (expired || agent?.status !== "online" || !supportsCapability(agent.capabilities, existing.required_capability)) {
        return { status: 403, error: "agent is offline or lacks the required capability" };
      }
      if (existing.target_agent && existing.target_agent !== agentId) {
        return { status: 403, error: "agent is not the job target" };
      }
      if (claimTokenVersion !== undefined && claimTokenVersion !== 1) {
        return { status: 400, error: "unsupported claim_token_version" };
      }
      const requiredKind = requiredAgentKindForJob(existing.kind, existing.payload);
      if (requiredKind && agent.kind !== requiredKind) {
        return { status: 403, error: `workflow tasks require a ${requiredKind} agent` };
      }
      const job = this.#claimJob(id, agentId, claimTokenVersion === 1, timestamp);
      return job ? { status: 200, job } : { status: 409, error: "job is not available" };
    });
  }

  #claimJob(id, agentId, withToken, timestamp) {
    const result = this.db.prepare(`
      UPDATE jobs
      SET status = 'running', claimed_by = ?, started_at = ?, attempts = attempts + 1, claim_token = ?
      WHERE id = ? AND status = 'queued' AND (target_agent IS NULL OR target_agent = ?)
    `).run(agentId, timestamp, withToken ? randomUUID() : null, id, agentId);
    if (result.changes > 0) return this.getJob(id);
    const existing = this.getJob(id);
    return existing?.status === 'running' && existing.claimed_by === agentId ? existing : null;
  }

  completeJob(id, result) {
    return this.#finishJob(id, "completed", { result });
  }

  completeJobBy(id, result, agentId, claimToken = null, { onTransition } = {}) {
    validateAgentId(agentId);
    return this.#finishJob(id, "completed", { result }, agentId, claimToken, onTransition);
  }

  failJob(id, error, { retryable = true } = {}) {
    return this.#finishJob(id, "failed", { error, retryable });
  }

  failJobBy(id, error, agentId, claimToken = null, { retryable = true, onTransition } = {}) {
    validateAgentId(agentId);
    return this.#finishJob(id, "failed", { error, retryable }, agentId, claimToken, onTransition);
  }

  #finishJob(id, status, values, agentId = null, claimToken = null, onTransition) {
    if (claimToken !== null) validateIdentifier(claimToken, "claim_token");
    const existing = this.getJob(id);
    if (!existing || (agentId && existing.claimed_by !== agentId)) return null;
    if (agentId && existing.claim_token !== claimToken) return null;
    if (existing.status !== "running") return existing;
    if (!agentId) return this.#recordJobOutcome(existing, status, values, now()).job;
    const { job, changed } = this.#withAgentJobRecovery(agentId, (timestamp, expired) => {
      // Another writer may already have saved this attempt's result before the registration expired.
      if (expired) return { job: this.#confirmJobOutcome(existing, false), changed: false };
      return this.#recordJobOutcome(existing, status, values, timestamp);
    });
    if (changed && job) onTransition?.(job);
    return job;
  }

  #recordJobOutcome(existing, status, values, timestamp) {
    const { id } = existing;
    const claim = [id, existing.claim_token, existing.claimed_by, existing.attempts];
    let outcome;
    if (status === "completed") {
      outcome = this.db.prepare(`
        UPDATE jobs SET status = 'completed', result = ?, error = NULL, completed_at = ?
        WHERE id = ? AND status = 'running' AND claim_token IS ? AND claimed_by IS ? AND attempts = ?
      `).run(JSON.stringify(values.result ?? {}), timestamp, ...claim);
    } else {
      const terminal = values.retryable === false || existing.attempts >= existing.max_attempts;
      const error = String(values.error ?? "job failed");
      if (terminal) {
        outcome = this.db.prepare(`
          UPDATE jobs SET status = 'failed', error = ?, completed_at = ?
          WHERE id = ? AND status = 'running' AND claim_token IS ? AND claimed_by IS ? AND attempts = ?
        `).run(error, timestamp, ...claim);
      } else {
        outcome = this.db.prepare(`
          UPDATE jobs
          SET status = 'queued', error = ?, completed_at = NULL, started_at = NULL, claimed_by = NULL, claim_token = NULL,
              retry_agent = CASE WHEN ${HAS_UNTARGETED_CLAIMANT} THEN claimed_by END
          WHERE id = ? AND status = 'running' AND claim_token IS ? AND claimed_by IS ? AND attempts = ?
        `).run(error, ...claim);
      }
    }
    const changed = outcome.changes > 0;
    return { job: this.#confirmJobOutcome(existing, changed), changed };
  }

  #confirmJobOutcome(existing, written) {
    const current = this.getJob(existing.id);
    if (!current || current.attempts !== existing.attempts || current.status === "running") return null;
    if (!written && (current.claimed_by !== existing.claimed_by || current.claim_token !== existing.claim_token)) return null;
    return current;
  }

  cancelJob(id, { onTransition } = {}) {
    validateRecordId(id, "job id");
    const timestamp = now();
    const update = this.db.prepare(`
      UPDATE jobs SET status = 'cancelled', completed_at = ?
      WHERE id = ? AND status IN ('queued', 'running')
    `).run(timestamp, id);
    const job = this.getJob(id);
    if (update.changes > 0 && job) onTransition?.(job);
    return job;
  }

  #agent(row, status = row.status) {
    return {
      id: row.id,
      host_id: row.host_id,
      kind: row.kind,
      capabilities: readAgentCapabilities(row.capabilities),
      metadata: normalizeMetadata(tryParseJson(row.metadata)),
      status,
      last_seen: row.last_seen,
      created_at: row.created_at
    };
  }

  #message(row) {
    return {
      id: row.id,
      conversation_id: row.conversation_id,
      sender: row.sender,
      recipient: row.recipient,
      type: row.type,
      payload: JSON.parse(row.payload),
      status: row.status,
      created_at: row.created_at,
      delivered_at: row.delivered_at,
      acknowledged_at: row.acknowledged_at
    };
  }

  #job(row) {
    return {
      id: row.id,
      kind: row.kind,
      required_capability: row.required_capability,
      requested_by: row.requested_by,
      target_agent: row.target_agent,
      source_host: row.source_host,
      target_host: row.target_host,
      payload: JSON.parse(row.payload),
      status: row.status,
      result: row.result ? JSON.parse(row.result) : null,
      error: row.error,
      attempts: row.attempts,
      max_attempts: row.max_attempts,
      created_at: row.created_at,
      started_at: row.started_at,
      completed_at: row.completed_at,
      claimed_by: row.claimed_by,
      claim_token: row.claim_token,
      ...(row.status === "queued" && row.target_agent === null && row.retry_agent ? { retry_agent: row.retry_agent } : {})
    };
  }
}

function migrateJobColumns(db) {
  const migrations = {
    required_capability: "TEXT",
    attempts: "INTEGER NOT NULL DEFAULT 0",
    max_attempts: "INTEGER NOT NULL DEFAULT 3",
    claim_token: "TEXT",
    retry_agent: "TEXT"
  };
  const readColumns = () => new Set(db.prepare("PRAGMA table_info(jobs)").all().map(({ name }) => name));
  const current = readColumns();
  if (Object.keys(migrations).every((name) => current.has(name))) return;
  db.exec("BEGIN IMMEDIATE");
  try {
    const columns = readColumns();
    for (const [name, definition] of Object.entries(migrations)) {
      if (!columns.has(name)) db.exec(`ALTER TABLE jobs ADD COLUMN ${name} ${definition}`);
    }
    db.exec("COMMIT");
  } catch (error) {
    db.exec("ROLLBACK");
    throw error;
  }
}

function readPendingRecords(db, { table, columns, scopes, filters, parameters, limit, idsOnly, paged, cursor }) {
  const page = paged ? pendingPageBounds(db, table, cursor) : null;
  const orderedColumns = idsOnly ? `${columns}, created_at` : columns;
  const pageColumn = page ? ", rowid AS pending_rowid" : "";
  const order = page ? "created_at ASC, pending_rowid ASC" : "created_at ASC";
  let range = "";
  if (page) {
    range = "AND rowid <= :through";
    if (page.after !== undefined) {
      // The anchor is retained when its message is acknowledged or its job finishes.
      range += ` AND (created_at, rowid) > ((SELECT created_at FROM ${table} WHERE rowid = :after), :after)`;
    }
  }
  // Merge oldest-first index scans and look one record ahead only when a cursor was requested.
  const scans = scopes.map((scope) => `
    SELECT ${orderedColumns}${pageColumn} FROM ${table}
    WHERE ${scope} ${filters} ${range}
  `);
  const merged = `${scans.join("UNION ALL")} ORDER BY ${order} LIMIT :limit`;
  const sql = page
    ? `SELECT ${columns}, CAST(pending_rowid AS TEXT) AS pending_position FROM (${merged}) ORDER BY ${order}`
    : merged;
  const rows = db.prepare(sql).all({ ...parameters, ...page, limit: page ? limit + 1 : limit });
  const selected = rows.slice(0, limit);
  if (page) {
    for (const row of selected) row.cursor = `${row.pending_position}.${page.through}`;
  }
  return { rows: selected, next: page && rows.length > limit ? selected.at(-1).cursor : null };
}

function withPendingCursor(record, row) {
  if (row.cursor !== undefined) record.cursor = row.cursor;
  return record;
}

function pendingPageBounds(db, table, cursor) {
  if (cursor == null) {
    // A sweep ends at the last row present when it began, even while new work keeps arriving.
    const { through } = db.prepare(`SELECT CAST(COALESCE(MAX(rowid), 0) AS TEXT) AS through FROM ${table}`).get();
    return { through: BigInt(through) };
  }
  const match = /^(-?\d{1,19})\.(-?\d{1,19})$/.exec(cursor);
  if (match) {
    const after = BigInt(match[1]);
    const through = BigInt(match[2]);
    const minRowId = -(1n << 63n);
    const maxRowId = (1n << 63n) - 1n;
    if (after >= minRowId && through <= maxRowId && after <= through) return { after, through };
  }
  throw Object.assign(new Error("invalid pending replay cursor"), { status: 400 });
}

function normalizeLimit(value) {
  const parsed = Number(value);
  return Number.isFinite(parsed) ? Math.min(Math.max(Math.floor(parsed) || 50, 1), 200) : 50;
}
