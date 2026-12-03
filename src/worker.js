import { spawn } from "node:child_process";
import timers from "node:timers/promises";
import { StringDecoder } from "node:string_decoder";
import { isDeepStrictEqual } from "node:util";
import { runProbe } from "./probes.js";
import { isRetryableRelayError, normalizeRelayBaseUrl, requestJson, retryAfterDelayMs, stringifyRelayJson } from "./http.js";
import { messageTypeExpectsReply, normalizeCapabilities } from "./routing.js";
import { replyIdForMessage, validateAgentId, validateIdentifier } from "./identifiers.js";

const MAX_PROCESS_OUTPUT = 128_000;
const MAX_ENCODED_OUTPUT = 256_000;
const EVENT_CONNECT_TIMEOUT_MS = 30_000;
const EVENT_IDLE_TIMEOUT_MS = 45_000;
const MAX_EVENT_BUFFER = 2_097_152;
const PENDING_BATCH_LIMIT = 200;
const MAX_PENDING_WORK = PENDING_BATCH_LIMIT * 2;
const HEARTBEAT_INTERVAL_MS = 15_000;
const HEARTBEAT_TIMEOUT_MS = 10_000;
const PROCESS_DRAIN_TIMEOUT_MS = 1_000;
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
    this.pendingWork = new Map();
    this.pendingCursors = { messages: null, jobs: null };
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
          const agent = response?.agent;
          if (!agent || agent.id !== this.agentId || agent.host_id !== this.hostId) {
            throw Object.assign(new Error("relay did not confirm worker registration"), { code: "EINVALIDJSON" });
          }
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
    await this.sendHeartbeat();
    const passes = await Promise.allSettled([this.reconcileWork(), this.reconcileCachedJobOutcomes()]);
    throwRecoveryErrors(passes.flatMap((pass) => pass.status === "rejected" ? [pass.reason] : []));
  }

  sendHeartbeat() {
    if (this.stopped) return Promise.resolve();
    if (!this.heartbeatPromise) {
      this.heartbeatPromise = (async () => {
        try {
          await this.request(`/v1/agents/${encodeURIComponent(this.agentId)}/heartbeat`, { method: "POST", timeoutMs: HEARTBEAT_TIMEOUT_MS });
        } catch (error) {
          if (error.status !== 404) throw error;
          if (!this.registrationPromise && this.registrationCooldownMs === 0) {
            await this.register({ timeoutMs: HEARTBEAT_TIMEOUT_MS });
          }
        }
      })().finally(() => { this.heartbeatPromise = null; });
    }
    return this.heartbeatPromise;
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
      if (active.attempts === Infinity) continue;
      try {
        const job = await this.readJobForRecovery(id);
        if (job.status !== "running" || job.claimed_by !== this.agentId || !matchesJobAttempt(job, active)) {
          active.controller.abort();
        }
      } catch (error) {
        if (error.status === 404) active.controller.abort();
        else if (this.stopped) throw error;
        else errors.push(error);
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
      try {
        const job = await this.readJobForRecovery(id).catch((error) => {
          if (error.status !== 404) throw error;
          return null;
        });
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
    const response = await this.request(`/v1/jobs/${encodeURIComponent(id)}`);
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
    let buffer = "";
    let idleTimer;
    const onAbort = () => { reader.cancel().catch(() => {}); };
    this.abortController.signal.addEventListener("abort", onAbort, { once: true });
    try {
      while (!this.stopped) {
        let idle = false;
        idleTimer = setTimeout(() => { idle = true; reader.cancel().catch(() => {}); }, EVENT_IDLE_TIMEOUT_MS);
        const { value, done } = await reader.read();
        clearTimeout(idleTimer);
        if (idle) throw new Error("event stream stopped sending keep-alives");
        if (done) return;
        buffer += decoder.decode(value, { stream: true });
        let boundary;
        while ((boundary = /\r?\n\r?\n/.exec(buffer))) {
          const raw = buffer.slice(0, boundary.index);
          buffer = buffer.slice(boundary.index + boundary[0].length);
          if (raw.length > MAX_EVENT_BUFFER) throw new Error("event exceeds the worker buffer limit");
          const event = parseEvent(raw);
          if (event) this.handleEvent(event);
        }
        if (buffer.length > MAX_EVENT_BUFFER) throw new Error("event exceeds the worker buffer limit");
      }
    } finally {
      clearTimeout(idleTimer);
      this.abortController.signal.removeEventListener("abort", onAbort);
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
      throw error;
    });
    const scopes = [["messages", "message"], ["jobs", "job"]];
    if (this.replayJobsFirst) scopes.reverse();
    for (const [field, type] of scopes) {
      this.pendingCursors[field] = this.enqueuePendingPage(type, pending[field] ?? [], this.pendingCursors[field], pending.next?.[field]);
    }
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

  handleEvent({ event, data }) {
    if (!data || typeof data !== "object") return;
    if ((event === "job.created" || event === "job.queued") && data.target_agent === this.agentId) {
      this.enqueueWork("job", data);
    }
    if (["job.cancelled", "job.failed", "job.completed"].includes(event)) {
      this.pendingWork.delete(`job:${data.id}`);
      this.jobOutcomes.delete(data.id);
      this.jobControllers.get(data.id)?.controller.abort();
    }
    if (event === "message.created" && data.recipient === this.agentId) this.enqueueWork("message", data);
  }

  enqueueWork(type, item, { fromReplay = false } = {}) {
    const id = item?.id;
    if (this.stopped || !id) return;
    if (type === "message" && (this.activeMessages.has(id) || this.messageReplies.has(id))) return;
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
    if (this.stopped || this.activeMessages.has(id)) return;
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
    } finally {
      this.activeMessages.delete(id);
    }
  }

  async deliverMessageReply(id, reply) {
    for (;;) {
      let receipt;
      try {
        receipt = await this.request("/v1/messages", { method: "POST", body: reply });
      } catch (error) {
        if (![400, 413, 422].includes(error.status)) throw error;
        const failure = `worker could not deliver its reply: HTTP ${error.status}`;
        reply = { ...reply, payload: { body: failure, error: failure, in_reply_to: id } };
        this.messageReplies.set(id, reply);
        receipt = await this.request("/v1/messages", { method: "POST", body: reply });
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
          const { in_reply_to, ...legacyPayload } = reply.payload;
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
        if ([404, 409].includes(error.status)) {
          this.jobOutcomes.delete(job.id);
          return;
        }
        const claimMayHaveReachedRelay = claimed !== undefined
          || error.status === undefined || error.status === 502 || error.status === 504;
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
        if (signal.aborted || ![400, 413, 422].includes(error.status)) throw error;
        const { claimToken, attempts } = outcome;
        outcome = {
          action: "fail", claimToken, attempts,
          body: { error: `worker could not deliver its result: HTTP ${error.status}`, retryable: false, claim_token: claimToken }
        };
        this.jobOutcomes.set(id, outcome);
        response = await this.request(`${route}/fail`, { method: "POST", body: outcome.body, signal });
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
      if (signal.aborted || error.status !== 409 || !active.hasPendingHint) throw error;
      active.replayAfterDelivery = true;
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
    return runProcess(command, args, {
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

function formatMessageBody(payload) {
  const body = payload?.body;
  if (body == null) return stringifyRelayJson(payload);
  try {
    return String(body);
  } catch {
    return stringifyRelayJson(body);
  }
}

function throwRecoveryErrors(errors) {
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, errors.map((error) => error.message).join("\n"));
}

function matchesJobAttempt(job, { attempts, claimToken }) {
  return job.attempts === attempts && (job.claim_token ?? null) === (claimToken ?? null);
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

function parseEvent(raw) {
  let event = "message";
  const data = [];
  for (const line of raw.split(/\r?\n/)) {
    if (line.startsWith("event:")) event = line.slice(6).trim();
    if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
  }
  if (data.length === 0) return null;
  return { event, data: JSON.parse(data.join("\n")) };
}

export function runProcess(command, args, { timeoutMs, signal, input, ...spawnOptions } = {}) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(new Error(`${command} was aborted`));
    const grouped = process.platform !== "win32";
    const child = spawn(command, args, { ...spawnOptions, detached: grouped, stdio: [input === undefined ? "ignore" : "pipe", "pipe", "pipe"] });
    const stdoutDecoder = new StringDecoder("utf8");
    const stderrDecoder = new StringDecoder("utf8");
    const stdout = captureOutput();
    const stderr = captureOutput();
    let timedOut = false;
    let stopping = false;
    let inputError;
    let killTimer;
    let drainTimer;
    const normalizedTimeoutMs = Number(timeoutMs);
    const kill = (signal) => {
      if (!child.pid) return;
      try {
        if (grouped) process.kill(-child.pid, signal);
        else child.kill(signal);
      } catch (error) {
        if (error.code !== "ESRCH") child.kill(signal);
      }
    };
    const stopChild = () => {
      if (stopping) return;
      stopping = true;
      kill("SIGTERM");
      killTimer = setTimeout(() => kill("SIGKILL"), 5_000);
    };
    const timeout = Number.isFinite(normalizedTimeoutMs) && normalizedTimeoutMs > 0
      ? setTimeout(() => {
        timedOut = true;
        stopChild();
      }, normalizedTimeoutMs)
      : null;
    if (signal) {
      if (signal.aborted) stopChild();
      else signal.addEventListener("abort", stopChild, { once: true });
    }
    const cleanup = () => {
      if (timeout) clearTimeout(timeout);
      if (killTimer) clearTimeout(killTimer);
      if (drainTimer) clearTimeout(drainTimer);
      signal?.removeEventListener("abort", stopChild);
    };
    child.stdout.on("data", (chunk) => stdout.append(stdoutDecoder.write(chunk)));
    child.stderr.on("data", (chunk) => stderr.append(stderrDecoder.write(chunk)));
    child.on("error", (error) => {
      cleanup();
      reject(error);
    });
    child.once("exit", () => {
      clearTimeout(timeout);
      kill("SIGKILL");
      // Detached descendants can retain pipes after leaving this process group.
      drainTimer = setTimeout(() => {
        if (!child.stdout.readableEnded) stdout.truncated = true;
        if (!child.stderr.readableEnded) stderr.truncated = true;
        child.stdout.destroy();
        child.stderr.destroy();
        child.stdin?.destroy();
      }, PROCESS_DRAIN_TIMEOUT_MS);
    });
    child.on("close", (code, signal) => {
      if (stopping) kill("SIGKILL");
      cleanup();
      stdout.append(stdoutDecoder.end());
      stderr.append(stderrDecoder.end());
      if (timedOut) {
        reject(new Error(`${command} timed out after ${normalizedTimeoutMs}ms`));
      } else if (inputError) {
        reject(inputError);
      } else if (stopping) {
        reject(new Error(`${command} was aborted`));
      } else if (code === 0) {
        resolve({ command, args, code, signal, stdout: stdout.text, stderr: stderr.text, stdout_truncated: stdout.truncated, stderr_truncated: stderr.truncated });
      } else {
        reject(new Error(`${command} exited with code ${code ?? "unknown"}${signal ? ` (${signal})` : ""}: ${stderr.text || stdout.text}`));
      }
    });
    if (input !== undefined) {
      child.stdin.on("error", (error) => {
        if (error.code !== "EPIPE") {
          inputError = error;
          stopChild();
        }
      });
      child.stdin.end(input);
    }
  });
}

function captureOutput() {
  return {
    text: "", encodedBytes: 0, truncated: false,
    append(chunk) {
      if (!chunk) return;
      if (this.truncated) return;
      let end = safeTextEnd(chunk, Math.min(chunk.length, MAX_PROCESS_OUTPUT - this.text.length));
      const available = MAX_ENCODED_OUTPUT - this.encodedBytes;
      const encodedSize = (length) => Buffer.byteLength(JSON.stringify(chunk.slice(0, safeTextEnd(chunk, length)))) - 2;
      if (encodedSize(end) > available) {
        let low = 0, high = end;
        while (low < high) {
          const middle = Math.ceil((low + high) / 2);
          if (encodedSize(middle) <= available) low = middle;
          else high = middle - 1;
        }
        end = safeTextEnd(chunk, low);
      }
      this.encodedBytes += encodedSize(end);
      this.text += chunk.slice(0, end);
      if (end < chunk.length) this.truncated = true;
    }
  };
}

function safeTextEnd(text, end) {
  if (end > 0 && end < text.length && /[\uD800-\uDBFF]/.test(text[end - 1]) && /[\uDC00-\uDFFF]/.test(text[end])) return end - 1;
  return end;
}

function normalizeTaskTimeout(value) {
  const parsed = Number(value);
  if (!Number.isFinite(parsed) || parsed <= 0) return 600_000;
  return Math.min(Math.max(Math.floor(parsed), 1), 86_400_000);
}
