import timers from "node:timers/promises";
import { isDeepStrictEqual } from "node:util";
import { runProbe } from "./probes.js";
import { isRetryableRelayError, normalizeRelayBaseUrl, requestJson, retryAfterDelayMs, stringifyRelayJson } from "./http.js";
import { messageTypeExpectsReply, normalizeCapabilities } from "./routing.js";
import { replyIdForMessage, validateAgentId, validateIdentifier, validateRecordId } from "./identifiers.js";
import { runTaskProcess } from "./task-process.js";

export { runProcess } from "./task-process.js";

const EVENT_CONNECT_TIMEOUT_MS = 30_000;
const EVENT_IDLE_TIMEOUT_MS = 45_000;
const MAX_EVENT_BUFFER = 2_097_152;
const PENDING_BATCH_LIMIT = 200;
const MAX_PENDING_WORK = PENDING_BATCH_LIMIT * 2;
const HEARTBEAT_INTERVAL_MS = 15_000;
const HEARTBEAT_TIMEOUT_MS = 10_000;
const FIRST_RECONNECT_DELAY_MS = 1_000;
const MAX_RECONNECT_DELAY_MS = 30_000;
const MAX_WORKER_RETRY_AFTER_MS = 300_000;

export class Worker {
  constructor({ serverUrl, agentId, hostId, kind = "probe", capabilities = ["network.probe"], token = "", command = null, cwd = process.cwd(), allowWrite = false, taskTimeoutMs = 600_000, logger = console }) {
    this.serverUrl = normalizeRelayBaseUrl(serverUrl);
    this.agentId = agentId;
    this.hostId = hostId;
    this.kind = kind;
    this.capabilities = normalizeCapabilities(capabilities);
    this.token = token;
    this.command = command;
    this.cwd = cwd;
    this.allowWrite = allowWrite || this.capabilities.includes("agent.task.write");
    this.taskTimeoutMs = normalizeTaskTimeout(taskTimeoutMs);
    this.logger = logger;
    this.stopped = false;
    this.abortController = new AbortController();
    this.activeMessages = new Set();
    this.activeJobs = new Set();
    this.jobControllers = new Map();
    this.jobOutcomes = new Map();
    this.messageReplies = new Map();
    this.messageRetryAt = new Map();
    this.jobClaimRetryAt = new Map();
    this.jobStatusRetryAt = new Map();
    this.jobOutcomeRetryAt = new WeakMap();
    this.pendingWork = new Map();
    this.pendingCursors = { messages: null, jobs: null };
    this.pendingReplayRetryAt = 0;
    this.replayJobsFirst = false;
    this.drainPromise = null;
    this.registrationRetryAt = 0;
    this.reconnectDelayMs = FIRST_RECONNECT_DELAY_MS;
  }

  start() {
    if (this.stopped || this.heartbeatTimer) return Promise.resolve();
    if (!this.startupPromise) {
      this.startupPromise = (async () => {
        await this.registerOnStartup();
        if (this.stopped) return;
        const logRecoveryError = (error) => { if (!this.stopped) this.logger.error(error); };
        this.heartbeatTimer = setInterval(() => {
          this.sendHeartbeat().catch(logRecoveryError);
          if (!this.activeJobReconciliationPromise) this.reconcileActiveJobs().catch(logRecoveryError);
          if (!this.replayPromise) this.replayPending().catch(logRecoveryError);
          if (!this.replyReconciliationPromise) this.reconcileCachedMessageReplies().catch(logRecoveryError);
          if (!this.outcomeReconciliationPromise) {
            this.reconcileCachedJobOutcomes().catch(logRecoveryError);
          }
        }, HEARTBEAT_INTERVAL_MS);
        this.connectionPromise = this.connectEvents({ registered: true });
      })().finally(() => { this.startupPromise = null; });
    }
    return this.startupPromise;
  }

  async registerOnStartup() {
    let backoffMs = FIRST_RECONNECT_DELAY_MS;
    while (!this.stopped) {
      try {
        await this.register();
        return;
      } catch (error) {
        if (this.stopped) return;
        if (!isRetryableRelayError(error) && error?.code !== "EINVALIDJSON") throw error;
        const waitMs = Math.max(backoffMs, this.registrationCooldownMs);
        this.logger.error(`agent-relay retrying registration in ${waitMs} ms after ${error.message}`);
        await timers.setTimeout(waitMs, null, { signal: this.abortController.signal }).catch((error) => {
          if (!this.stopped) throw error;
        });
        backoffMs = Math.min(backoffMs * 2, MAX_RECONNECT_DELAY_MS);
      }
    }
  }

  async stop() {
    this.stopped = true;
    clearInterval(this.heartbeatTimer);
    this.abortController.abort();
    this.pendingWork.clear();
    await Promise.allSettled([
      this.startupPromise, this.registrationPromise, this.connectionPromise, this.heartbeatPromise,
      this.activeJobReconciliationPromise, this.outcomeReconciliationPromise, this.replyReconciliationPromise,
      this.replayPromise, this.drainPromise
    ]);
  }

  get registrationCooldownMs() {
    return Math.max(0, Math.ceil(this.registrationRetryAt - performance.now()));
  }

  register({ timeoutMs } = {}) {
    if (!this.registrationPromise) {
      this.registrationPromise = (async () => {
        const remaining = this.registrationCooldownMs;
        if (remaining > 0) {
          await timers.setTimeout(remaining, null, { signal: this.abortController.signal });
        }
        try {
          const response = await this.request("/v1/agents/register", {
            method: "POST",
            timeoutMs,
            body: {
              id: this.agentId,
              host_id: this.hostId,
              kind: this.kind,
              capabilities: this.capabilities
            }
          });
          this.#confirmAgentReceipt(response, "registration");
        } catch (error) {
          if (isRetryableRelayError(error) && error.retryAfterMs > 0) {
            this.registrationRetryAt = performance.now() + Math.min(error.retryAfterMs, MAX_WORKER_RETRY_AFTER_MS);
          }
          throw error;
        }
      })().finally(() => { this.registrationPromise = null; });
    }
    return this.registrationPromise;
  }

  async heartbeat() {
    const errors = [];
    try {
      await this.sendHeartbeat();
    } catch (error) {
      errors.push(error);
    }
    const passes = await Promise.allSettled([this.reconcileWork(), this.reconcileCachedJobOutcomes()]);
    throwRecoveryErrors([...errors, ...passes.flatMap((pass) => pass.status === "rejected" ? [pass.reason] : [])]);
  }

  sendHeartbeat() {
    if (this.stopped) return Promise.resolve();
    if (!this.heartbeatPromise) {
      this.heartbeatPromise = (async () => {
        try {
          const response = await this.request(`/v1/agents/${encodeURIComponent(this.agentId)}/heartbeat`, {
            method: "POST", timeoutMs: HEARTBEAT_TIMEOUT_MS
          });
          this.#confirmAgentReceipt(response, "heartbeat");
        } catch (error) {
          if (error?.status !== 404 || error.message !== "agent not found") throw error;
          if (!this.registrationPromise && this.registrationCooldownMs === 0) {
            await this.register({ timeoutMs: HEARTBEAT_TIMEOUT_MS });
          }
        }
      })().finally(() => { this.heartbeatPromise = null; });
    }
    return this.heartbeatPromise;
  }

  #confirmAgentReceipt(response, operation) {
    const agent = response?.agent;
    if (!agent || agent.id !== this.agentId || agent.host_id !== this.hostId) {
      throw Object.assign(new Error(`relay did not confirm worker ${operation}`), { code: "EINVALIDJSON" });
    }
  }

  async reconcileWork() {
    const passes = await Promise.allSettled([
      this.reconcileActiveJobs(), this.replayPending(), this.reconcileCachedMessageReplies()
    ]);
    throwRecoveryErrors(passes.flatMap((pass) => pass.status === "rejected" ? [pass.reason] : []));
  }

  reconcileActiveJobs() {
    if (this.stopped) return Promise.resolve();
    if (!this.activeJobReconciliationPromise) {
      this.activeJobReconciliationPromise = this.checkActiveJobs().finally(() => { this.activeJobReconciliationPromise = null; });
    }
    return this.activeJobReconciliationPromise;
  }

  reconcileCachedMessageReplies() {
    if (this.stopped) return Promise.resolve();
    if (!this.replyReconciliationPromise) {
      this.replyReconciliationPromise = this.checkCachedMessageReplies().finally(() => { this.replyReconciliationPromise = null; });
    }
    return this.replyReconciliationPromise;
  }

  reconcileCachedJobOutcomes() {
    if (this.stopped) return Promise.resolve();
    if (!this.outcomeReconciliationPromise) {
      this.outcomeReconciliationPromise = this.checkCachedJobOutcomes().finally(() => { this.outcomeReconciliationPromise = null; });
    }
    return this.outcomeReconciliationPromise;
  }

  async checkActiveJobs() {
    const errors = [];
    for (const [id, active] of [...this.jobControllers]) {
      if (active.attempts === Infinity || active.controller.signal.aborted || this.#jobStatusRetryPending(id)) continue;
      try {
        const job = await this.readJobForRecovery(id);
        if (job?.status !== "running" || job.claimed_by !== this.agentId || !matchesJobAttempt(job, active)) {
          active.controller.abort();
        }
      } catch (error) {
        if (this.stopped) throw error;
        errors.push(error);
      }
    }
    throwRecoveryErrors(errors);
  }

  async checkCachedMessageReplies() {
    const errors = [];
    for (const id of [...this.messageReplies.keys()]) {
      if (this.stopped) break;
      if (!this.messageReplies.has(id)) continue;
      try {
        await this.handleMessage({ id });
      } catch (error) {
        if (this.stopped) throw error;
        errors.push(new Error(`agent-relay message ${id}: ${error.message}`, { cause: error }));
      }
    }
    throwRecoveryErrors(errors);
  }

  async checkCachedJobOutcomes() {
    const errors = [];
    for (const [id, outcome] of [...this.jobOutcomes]) {
      if (this.activeJobs.has(id) || this.jobOutcomes.get(id) !== outcome) continue;
      if (this.#jobStatusRetryPending(id)) continue;
      try {
        const job = await this.readJobForRecovery(id);
        if (this.activeJobs.has(id) || this.jobOutcomes.get(id) !== outcome) continue;
        if (job?.status !== "running" || job.claimed_by !== this.agentId || !matchesJobAttempt(job, outcome)) {
          this.jobOutcomes.delete(id);
          continue;
        }
        const hasPendingHint = this.pendingWork.delete(`job:${id}`);
        await this.handleJob({ id }, { cachedOutcome: outcome, hasPendingHint });
      } catch (error) {
        if (this.stopped) throw error;
        errors.push(error);
      }
    }
    throwRecoveryErrors(errors);
  }

  async readJobForRecovery(id) {
    this.jobStatusRetryAt.delete(id);
    let response;
    try {
      response = await this.request(`/v1/jobs/${encodeURIComponent(id)}`);
    } catch (error) {
      if (isMissingJob(error)) return null;
      const retryAt = isRetryableRelayError(error) ? retryDeadline(error) : undefined;
      const active = this.jobControllers.get(id);
      if (retryAt !== undefined && (this.jobOutcomes.has(id) || (active && !active.controller.signal.aborted))) {
        this.jobStatusRetryAt.set(id, Math.max(retryAt, this.jobStatusRetryAt.get(id) ?? 0));
      }
      throw error;
    }
    const job = response?.job;
    if (job?.id !== id || !["queued", "running", "completed", "failed", "cancelled"].includes(job.status)
        || !Number.isSafeInteger(job.attempts) || job.attempts < 0) {
      throw new Error("relay did not confirm the requested job status");
    }
    if (job.status === "running") {
      if (job.attempts === 0 || typeof job.claimed_by !== "string" || !job.claimed_by) {
        throw new Error("relay did not confirm the running job status");
      }
      if (job.claim_token != null) validateIdentifier(job.claim_token, "job claim token");
    }
    return job;
  }

  async connectEvents({ registered = false } = {}) {
    const logReplayError = (error) => {
      if (!this.stopped) this.logger.error(`agent-relay recovery after connecting failed: ${error.message}`);
    };
    while (!this.stopped) {
      let response;
      let connectTimer;
      let connectController;
      let streamOpenedAt;
      let eventRetryAt = 0;
      try {
        if (!registered) await this.register();
        registered = false;
        connectController = new AbortController();
        connectTimer = setTimeout(() => connectController.abort(), EVENT_CONNECT_TIMEOUT_MS);
        response = await fetch(`${this.serverUrl}/v1/events?agent_id=${encodeURIComponent(this.agentId)}&compact=1`, {
          headers: this.headers(),
          signal: AbortSignal.any([this.abortController.signal, connectController.signal])
        });
        clearTimeout(connectTimer);
        connectTimer = null;
        if (!response.ok || !response.body) {
          if (isRetryableRelayError({ status: response.status })) {
            const delayMs = retryAfterDelayMs(response.headers?.get?.("Retry-After"));
            if (delayMs > 0) eventRetryAt = performance.now() + Math.min(delayMs, MAX_WORKER_RETRY_AFTER_MS);
          }
          throw new Error(`event stream failed: ${response.status}`);
        }
        streamOpenedAt = performance.now();
        this.reconcileCachedMessageReplies().catch(logReplayError);
        this.replayAfterConnecting().catch(logReplayError);
        await this.consumeEvents(response.body);
        if (!this.stopped) throw new Error("event stream closed");
      } catch (error) {
        if (streamOpenedAt !== undefined && performance.now() - streamOpenedAt >= HEARTBEAT_INTERVAL_MS) {
          this.reconnectDelayMs = FIRST_RECONNECT_DELAY_MS;
        }
        if (!this.stopped) this.logger.error(`agent-relay connection lost: ${error.message}`);
      } finally {
        if (connectTimer) clearTimeout(connectTimer);
        connectController?.abort();
        try {
          await response?.body?.cancel?.();
        } catch {
          // The connection is already closed.
        }
      }
      if (this.stopped) break;
      if (connectController && streamOpenedAt === undefined) {
        this.reconcileCachedMessageReplies().catch(logReplayError);
        this.replayPending().catch(logReplayError);
      }
      const waitMs = Math.max(this.reconnectDelayMs, this.registrationCooldownMs, Math.ceil(eventRetryAt - performance.now()));
      await timers.setTimeout(waitMs, null, { signal: this.abortController.signal }).catch(() => {});
      this.reconnectDelayMs = Math.min(this.reconnectDelayMs * 2, MAX_RECONNECT_DELAY_MS);
    }
  }

  async replayAfterConnecting() {
    // A read started before subscription may have missed work created before live events resumed.
    if (this.replayPromise) await this.replayPromise.catch(() => {});
    return this.replayPending();
  }

  async consumeEvents(body) {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    const lineEnds = /\r\n|[\r\n]/g;
    const data = [];
    let pendingLine = "";
    let skipLeadingLf = false;
    let countLeadingLf = false;
    let event = "message";
    let frameLength = 0;
    let idleTimer;
    let idle = false;
    const cancelReader = () => { reader.cancel().catch(() => {}); };
    const renewIdleDeadline = () => {
      clearTimeout(idleTimer);
      idleTimer = setTimeout(() => {
        idle = true;
        cancelReader();
      }, EVENT_IDLE_TIMEOUT_MS);
    };
    this.abortController.signal.addEventListener("abort", cancelReader, { once: true });
    try {
      renewIdleDeadline();
      while (!this.stopped) {
        const { value, done } = await reader.read();
        if (idle) throw new Error("event stream stopped sending events or keep-alives");
        if (done) return;
        const chunk = decoder.decode(value, { stream: true });
        if (!chunk) continue;
        lineEnds.lastIndex = pendingLine.length;
        if (skipLeadingLf && chunk.startsWith("\n")) {
          if (countLeadingLf) frameLength += 1;
          pendingLine += chunk.slice(1);
        } else {
          pendingLine += chunk;
        }
        // A terminal CR ends the line even if the LF arrives in the next chunk.
        skipLeadingLf = chunk.endsWith("\r");
        countLeadingLf = false;
        let start = 0;
        for (const end of pendingLine.matchAll(lineEnds)) {
          const line = pendingLine.slice(start, end.index);
          start = end.index + end[0].length;
          if (!line) {
            if (data.length) {
              this.handleEvent({ event, data: JSON.parse(data.join("\n")) });
              renewIdleDeadline();
            }
            event = "message";
            data.length = 0;
            frameLength = 0;
            continue;
          }
          if (frameLength + line.length > MAX_EVENT_BUFFER) throw new Error("event exceeds the worker buffer limit");
          if (line.startsWith(":")) {
            renewIdleDeadline();
            continue;
          }
          if (line.startsWith("event:")) event = line.slice(6).trim();
          if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
          frameLength += line.length + end[0].length;
          if (skipLeadingLf && start === pendingLine.length) countLeadingLf = true;
        }
        pendingLine = pendingLine.slice(start);
        if (pendingLine && frameLength + pendingLine.length > MAX_EVENT_BUFFER) {
          throw new Error("event exceeds the worker buffer limit");
        }
      }
    } finally {
      clearTimeout(idleTimer);
      this.abortController.signal.removeEventListener("abort", cancelReader);
      await reader.cancel().catch(() => {});
      reader.releaseLock();
    }
  }

  replayPending() {
    if (this.stopped) return Promise.resolve();
    if (!this.replayPromise) {
      this.replayPromise = this.readPending().finally(() => { this.replayPromise = null; });
    }
    return this.replayPromise;
  }

  async readPending() {
    const now = performance.now();
    for (const deadlines of [this.messageRetryAt, this.jobClaimRetryAt, this.jobStatusRetryAt]) {
      for (const [id, retryAt] of deadlines) {
        if (retryAt <= now) deadlines.delete(id);
      }
    }
    if (this.pendingReplayRetryAt > now) return;
    const { messages, jobs } = this.pendingCursors;
    const params = new URLSearchParams({
      agent_id: this.agentId, limit: String(PENDING_BATCH_LIMIT), ids_only: "1",
      include_job_state: "1", supported_jobs_only: "1", paged: "1"
    });
    if (this.repliesToMessages) params.set("replyable_only", "1");
    if (messages) params.set("messages_after", messages);
    if (jobs) params.set("jobs_after", jobs);
    const pending = await this.request(`/v1/pending?${params}`).catch((error) => {
      if (error.status === 400) this.pendingCursors = { messages: null, jobs: null };
      if (isRetryableRelayError(error)) this.pendingReplayRetryAt = retryDeadline(error) ?? 0;
      throw error;
    });
    if (!pending || typeof pending !== "object" || Array.isArray(pending) ||
        (pending.next != null && (typeof pending.next !== "object" || Array.isArray(pending.next)))) {
      throw new Error("relay returned an invalid pending work response");
    }
    const scopes = [["messages", "message"], ["jobs", "job"]];
    const errors = [];
    if (this.replayJobsFirst) scopes.reverse();
    for (const [field, type] of scopes) {
      if (pending[field] === undefined) continue;
      const next = pending.next?.[field];
      let items;
      try {
        items = validatePendingPage(pending[field], next, type);
      } catch (error) {
        errors.push(new Error(`relay returned an invalid pending ${field} page`, { cause: error }));
        continue;
      }
      this.pendingCursors[field] = this.enqueuePendingPage(type, items, this.pendingCursors[field], next);
    }
    throwRecoveryErrors(errors);
  }

  enqueuePendingPage(type, items, cursor, next) {
    let blocked = false;
    for (const item of items) {
      const admission = this.enqueueWork(type, item, { fromReplay: true });
      if (admission === "queued") this.replayJobsFirst = type === "message";
      if (admission === "full") blocked = true;
      // Advance only past work the worker has taken in, while still applying every requeue hint.
      if (!blocked && typeof item?.cursor === "string") cursor = item.cursor;
    }
    if (blocked) return cursor;
    return typeof next === "string" ? next : null;
  }

  get repliesToMessages() {
    return this.kind === "claude" || this.kind === "codex";
  }

  #messageRetryPending(id) {
    return (this.messageRetryAt.get(id) ?? 0) > performance.now();
  }

  #jobClaimRetryPending(id) {
    return (this.jobClaimRetryAt.get(id) ?? 0) > performance.now();
  }

  #jobStatusRetryPending(id) {
    return (this.jobStatusRetryAt.get(id) ?? 0) > performance.now();
  }

  #jobOutcomeRetryPending(outcome) {
    return (this.jobOutcomeRetryAt.get(outcome) ?? 0) > performance.now();
  }

  handleEvent({ event, data }) {
    if (!data || typeof data !== "object") return;
    if ((event === "job.created" || event === "job.queued") && (data.target_agent ?? data.retry_agent) === this.agentId) {
      this.enqueueWork("job", data);
    }
    if (["job.cancelled", "job.failed", "job.completed"].includes(event)) {
      this.pendingWork.delete(`job:${data.id}`);
      this.jobClaimRetryAt.delete(data.id);
      this.jobStatusRetryAt.delete(data.id);
      this.jobOutcomes.delete(data.id);
      this.jobControllers.get(data.id)?.controller.abort();
    }
    if (event === "message.created" && data.recipient === this.agentId) this.enqueueWork("message", data);
  }

  enqueueWork(type, item, { fromReplay = false } = {}) {
    const id = item?.id;
    if (this.stopped || !id) return;
    if (type === "message" && (this.activeMessages.has(id) || this.messageReplies.has(id) || this.#messageRetryPending(id))) return;
    if (type === "job") {
      const active = this.jobControllers.get(id);
      if (item.status === "queued" && Number.isSafeInteger(item.attempts) && item.attempts >= 0) {
        if (active?.attempts === Infinity) {
          active.lastQueuedAttempt = Math.max(active.lastQueuedAttempt, item.attempts);
        } else if (active && item.attempts >= active.attempts) {
          active.controller.abort();
        }
        const outcome = this.jobOutcomes.get(id);
        if (outcome && item.attempts >= outcome.attempts) this.jobOutcomes.delete(id);
      }
      if (this.#jobClaimRetryPending(id) || this.#jobOutcomeRetryPending(this.jobOutcomes.get(id))) return;
      if (this.activeJobs.has(id) && !active?.controller.signal.aborted) {
        if (active?.deliveringOutcome) active.hasPendingHint = true;
        return;
      }
    }
    const key = `${type}:${id}`;
    const waiting = this.pendingWork.get(key);
    if (waiting) {
      if (fromReplay) waiting.fromReplay = true;
      return;
    }
    if (this.pendingWork.size >= MAX_PENDING_WORK && (!fromReplay || !this.dropNewestLiveWork())) return "full";
    this.pendingWork.set(key, { type, item: { id }, fromReplay });
    this.startDrain();
    return "queued";
  }

  dropNewestLiveWork() {
    // A newer live notification must not keep older durable work out of a full queue.
    let newestLiveKey;
    for (const [key, work] of this.pendingWork) {
      if (!work.fromReplay) newestLiveKey = key;
    }
    return this.pendingWork.delete(newestLiveKey);
  }

  startDrain() {
    if (this.drainPromise) return;
    const next = this.takePendingWork();
    if (!next) return;
    this.drainPromise = this.drainQueue(next).finally(() => {
      this.drainPromise = null;
      this.startDrain();
    });
  }

  takePendingWork() {
    if (this.stopped) return null;
    for (const [key, work] of this.pendingWork) {
      if (work.type === "job" && this.activeJobs.has(work.item.id)) continue;
      this.pendingWork.delete(key);
      return work;
    }
    return null;
  }

  async drainQueue(next) {
    while (next) {
      const { type, item } = next;
      try {
        if (type === "job") await this.handleJob(item);
        else await this.handleMessage(item);
      } catch (error) {
        if (!this.stopped) this.logger.error(`agent-relay ${type} ${item.id}: ${error.message}`);
      }
      next = this.takePendingWork();
    }
  }

  async handleMessage({ id }) {
    if (this.stopped || this.activeMessages.has(id) || this.#messageRetryPending(id)) return;
    this.messageRetryAt.delete(id);
    this.activeMessages.add(id);
    try {
      const route = `/v1/messages/${encodeURIComponent(id)}`;
      const deliveryOptions = this.repliesToMessages ? "?replyable_only=1&include_reply_status=1" : "";
      const delivery = await this.request(`${route}/deliver${deliveryOptions}`, { method: "POST" });
      const message = delivery?.message;
      if (!message || message.id !== id || message.recipient !== this.agentId) {
        throw new Error("delivery did not return the requested message");
      }
      if (message.status === "acknowledged") {
        this.messageReplies.delete(id);
        return;
      }
      if (message.status !== "delivered" || typeof message.type !== "string"
          || typeof message.sender !== "string" || !message.sender.trim() || !Object.hasOwn(message, "payload")) {
        throw new Error("delivery returned an incomplete message");
      }
      const body = formatMessageBody(message.payload);
      this.logger.log(`[${this.agentId}] message from ${message.sender}: ${body}`);
      if (this.repliesToMessages && messageTypeExpectsReply(message.type) && delivery.reply_stored !== true) {
        validateAgentId(message.sender, "message reply address");
        let reply = this.messageReplies.get(id);
        if (!reply) {
          let payload;
          try {
            const result = await this.runAgentTask({ prompt: body });
            payload = { body: result.stdout || "", result };
          } catch (error) {
            payload = { body: `Agent failed: ${error.message}`, error: error.message };
          }
          reply = {
            id: replyIdForMessage(id), sender: this.agentId, recipient: message.sender, type: "reply",
            conversation_id: message.conversation_id ?? null, payload: { ...payload, in_reply_to: id }
          };
          this.messageReplies.set(id, reply);
        }
        await this.deliverMessageReply(id, reply);
      }
      const acknowledgement = await this.request(`${route}/ack`, { method: "POST" });
      const acknowledged = acknowledgement?.message;
      if (acknowledged?.id !== id || acknowledged.recipient !== this.agentId || acknowledged.status !== "acknowledged") {
        throw new Error("relay did not confirm the message acknowledgement");
      }
      this.messageReplies.delete(id);
    } catch (error) {
      const retryAt = retryDeadline(error);
      if (retryAt !== undefined) this.messageRetryAt.set(id, retryAt);
      throw error;
    } finally {
      this.activeMessages.delete(id);
    }
  }

  async deliverMessageReply(id, reply) {
    for (;;) {
      let receipt;
      let sent = reply;
      try {
        receipt = await this.request("/v1/messages", { method: "POST", body: reply });
      } catch (error) {
        if (!isOutputLimitError(error)) throw error;
        const failure = `worker could not deliver its reply: HTTP ${error.status}`;
        sent = { ...reply, payload: { body: failure, error: failure, in_reply_to: id } };
        receipt = await this.request("/v1/messages", { method: "POST", body: sent });
      }
      const stored = receipt?.message;
      if (stored?.id !== reply.id || typeof stored.sender !== "string" || typeof stored.recipient !== "string"
          || typeof stored.type !== "string" || (stored.conversation_id !== null && typeof stored.conversation_id !== "string")
          || !Object.hasOwn(stored, "payload")) {
        throw new Error("relay did not confirm the stored reply");
      }
      if (stored.sender === reply.sender && stored.recipient === reply.recipient
          && stored.type === reply.type && stored.conversation_id === reply.conversation_id) {
        if (stored.payload?.in_reply_to === id) return;
        if (stored.payload?.in_reply_to === undefined) {
          const { in_reply_to, ...legacyPayload } = sent.payload;
          if (isDeepStrictEqual(stored.payload, legacyPayload)) return;
        }
      }

      const alternateId = replyIdForMessage(id, { alternate: true });
      if (reply.id === alternateId) throw new Error("both reply IDs belong to other messages");
      reply = { ...reply, id: alternateId };
      this.messageReplies.set(id, reply);
    }
  }

  async handleJob(job, { cachedOutcome = null, hasPendingHint = false } = {}) {
    if (this.stopped || this.activeJobs.has(job.id)) return;
    if (this.#jobOutcomeRetryPending(cachedOutcome ?? this.jobOutcomes.get(job.id))) return;
    if (!cachedOutcome && this.#jobClaimRetryPending(job.id)) return;
    this.activeJobs.add(job.id);
    const controller = new AbortController();
    const active = {
      controller,
      claimToken: cachedOutcome?.claimToken ?? null,
      attempts: cachedOutcome?.attempts ?? Infinity,
      lastQueuedAttempt: -1,
      deliveringOutcome: false,
      replayAfterDelivery: false,
      hasPendingHint
    };
    this.jobControllers.set(job.id, active);
    const signal = AbortSignal.any([this.abortController.signal, controller.signal]);
    let replayClaim = false;
    try {
      if (cachedOutcome) {
        await this.deliverJobOutcome(job.id, cachedOutcome, active, signal);
        return;
      }
      this.jobClaimRetryAt.delete(job.id);
      let claimed;
      try {
        const response = await this.request(`/v1/jobs/${encodeURIComponent(job.id)}/claim`, {
          method: "POST",
          body: { agent_id: this.agentId, claim_token_version: 1 },
          signal
        });
        claimed = response?.job;
        if (claimed?.id !== job.id || claimed.status !== "running" || claimed.claimed_by !== this.agentId
            || !Number.isSafeInteger(claimed.attempts) || claimed.attempts < 1) {
          throw new Error("relay did not confirm the job claim");
        }
        if (claimed.claim_token != null) validateIdentifier(claimed.claim_token, "job claim token");
      } catch (error) {
        if (isMissingJob(error) || (error.status === 409 && error.message === "job is not available")) {
          this.jobOutcomes.delete(job.id);
          return;
        }
        const retryable = isRetryableRelayError(error);
        const retryAt = retryable && !signal.aborted ? retryDeadline(error) : undefined;
        if (retryAt !== undefined) this.jobClaimRetryAt.set(job.id, retryAt);
        const claimMayHaveReachedRelay = claimed !== undefined
          || error.status === undefined || [404, 409].includes(error.status) || retryable;
        // Attempt zero may have been observed before the claim reached the relay.
        replayClaim = claimMayHaveReachedRelay && active.lastQueuedAttempt > 0;
        throw error;
      }
      job = claimed;
      active.claimToken = job.claim_token;
      active.attempts = job.attempts;
      active.hasPendingHint = false;
      replayClaim = active.lastQueuedAttempt >= active.attempts;
      if (signal.aborted || replayClaim) return;
      let outcome = this.jobOutcomes.get(job.id);
      if (!outcome || !matchesJobAttempt(job, outcome)) outcome = null;
      if (!outcome) {
        let action = "complete";
        let body;
        try {
          let result;
          if (job.kind === "network.probe") result = await runProbe(job.payload, { signal });
          else if (job.kind === "agent.task") result = await this.runAgentTask(job.payload, { signal });
          else throw new Error(`unsupported job kind: ${job.kind}`);
          body = { result, claim_token: job.claim_token };
        } catch (error) {
          if (signal.aborted) return;
          action = "fail";
          body = { error: error.message, claim_token: job.claim_token };
        }
        if (signal.aborted) return;
        outcome = { action, body, claimToken: job.claim_token, attempts: job.attempts };
        this.jobOutcomes.set(job.id, outcome);
      }
      await this.deliverJobOutcome(job.id, outcome, active, signal);
    } catch (error) {
      if (!signal.aborted) throw error;
    } finally {
      this.activeJobs.delete(job.id);
      this.jobControllers.delete(job.id);
      if (!signal.aborted && (replayClaim || (active.replayAfterDelivery && active.hasPendingHint))) this.enqueueWork("job", job);
      if (cachedOutcome) this.startDrain();
    }
  }

  async deliverJobOutcome(id, outcome, active, signal) {
    if (signal.aborted) return;
    const route = `/v1/jobs/${encodeURIComponent(id)}`;
    active.deliveringOutcome = true;
    try {
      let response;
      try {
        response = await this.request(`${route}/${outcome.action}`, { method: "POST", body: outcome.body, signal });
      } catch (error) {
        if (signal.aborted || !isOutputLimitError(error)) throw error;
        const body = {
          error: `worker could not deliver its result: HTTP ${error.status}`, retryable: false, claim_token: outcome.claimToken
        };
        response = await this.request(`${route}/fail`, { method: "POST", body, signal });
      }
      const receipt = response?.job;
      const status = receipt?.status;
      const token = receipt?.claim_token ?? null;
      const matchingClaim = token === (outcome.claimToken ?? null);
      const finishedWithResult = status === "completed" || status === "failed";
      const confirmed = (finishedWithResult && matchingClaim)
        || (status === "queued" && token === null)
        || (status === "cancelled" && (token === null || matchingClaim));
      if (!confirmed || receipt.id !== id || receipt.attempts !== outcome.attempts) {
        throw new Error("relay did not confirm the job outcome");
      }
      active.replayAfterDelivery = status === "queued";
    } catch (error) {
      if (!signal.aborted && (!active.hasPendingHint || error?.status !== 409 || error.message !== "job claim is no longer current")) {
        const retryAt = retryDeadline(error);
        if (retryAt !== undefined) this.jobOutcomeRetryAt.set(outcome, retryAt);
        throw error;
      }
      active.replayAfterDelivery = !signal.aborted;
    }
    if (this.jobOutcomes.get(id) === outcome) this.jobOutcomes.delete(id);
  }

  async runAgentTask(payload, { signal = this.abortController.signal } = {}) {
    const prompt = String(payload?.prompt ?? "");
    if (!prompt) throw new Error("agent.task requires payload.prompt");
    if (payload?.execution_mode === "write" && !this.allowWrite) {
      throw new Error("write workflow requires an agent.task.write capability");
    }
    const command = this.command ?? this.kind;
    const args = agentTaskArgs(this.kind, { ...payload, allow_write: this.allowWrite });
    return runTaskProcess(command, args, {
      input: prompt,
      cwd: payload.cwd ?? this.cwd,
      timeoutMs: normalizeTaskTimeout(payload.task_timeout_ms ?? this.taskTimeoutMs),
      signal
    });
  }

  async request(path, { method = "GET", body, timeoutMs, signal = this.abortController.signal } = {}) {
    return requestJson(`${this.serverUrl}${path}`, {
      method,
      headers: { ...this.headers(), ...(body === undefined ? {} : { "content-type": "application/json" }) },
      body,
      timeoutMs,
      signal
    });
  }

  headers() {
    return {
      ...(this.token ? { authorization: `Bearer ${this.token}` } : {}),
      "x-agent-id": this.agentId
    };
  }
}

function retryDeadline(error) {
  if (error?.retryAfterMs > 0) {
    return performance.now() + Math.min(error.retryAfterMs, MAX_WORKER_RETRY_AFTER_MS);
  }
}

function formatMessageBody(payload) {
  const body = payload?.body;
  if (body == null) return stringifyRelayJson(payload);
  try {
    return String(body);
  } catch {
    return stringifyRelayJson(body);
  }
}

function validatePendingPage(items, next, type) {
  const validCursor = (value) => value == null || (typeof value === "string" && value.length > 0);
  if (!Array.isArray(items) || !validCursor(next)) throw new Error("invalid pending records or continuation");
  const paged = next !== undefined || items.some((item) => item?.cursor != null);
  return items.filter((item) => {
    if (typeof item?.id !== "string" || !validCursor(item.cursor)) throw new Error("invalid pending record");
    try {
      // Older coordinators may still serve records wider than today's ID limits.
      validateRecordId(item.id, `pending ${type} id`, Infinity);
      return true;
    } catch (error) {
      // Unpaged legacy receipts can contain unaddressable IDs alongside valid work.
      if (paged || error.status !== 400) throw error;
      return false;
    }
  });
}

function throwRecoveryErrors(errors) {
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, errors.map((error) => error.message).join("\n"));
}

function matchesJobAttempt(job, { attempts, claimToken }) {
  return job.attempts === attempts && (job.claim_token ?? null) === (claimToken ?? null);
}

function isMissingJob(error) {
  // An intermediary can return 404 for the route while the job still exists.
  return error?.status === 404 && error.message === "job not found";
}

function isOutputLimitError(error) {
  if (error?.retryAfterMs !== undefined || error?.code === "ETIMEDOUT" || error?.code === "ERESPONSEBODY") return false;
  return error?.status === 413 || (error?.status === 400 && /^request body exceeds \d+ levels of nesting$/.test(error.message));
}

export function agentTaskArgs(command, payload = {}) {
  const mode = payload.execution_mode ?? "default";
  if (!["default", "read_only", "write"].includes(mode)) throw new Error(`unknown execution mode: ${mode}`);
  if (mode === "write" && !payload.allow_write) throw new Error("write workflow requires an agent.task.write capability");
  if (command === "claude") {
    if (mode !== "default") throw new Error("workflow execution modes require a codex worker");
    return ["-p", "--output-format", "json", "--permission-mode", "dontAsk"];
  }
  if (command !== "codex") throw new Error(`unsupported agent kind: ${command}`);
  return [
    "exec",
    "--sandbox", mode === "write" ? "workspace-write" : "read-only",
    "--config", 'approval_policy="never"',
    "-"
  ];
}

function normalizeTaskTimeout(value) {
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed <= 0) return 600_000;
  return Math.min(Math.max(Math.floor(parsed), 1), 86_400_000);
}
