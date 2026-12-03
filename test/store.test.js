import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { Store } from "../src/store.js";
import { Worker } from "../src/worker.js";

test("registers agents and selects an online host capability", () => {
  const store = new Store(":memory:");
  store.registerAgent({ id: "probe@macbook", hostId: "macbook", kind: "probe", capabilities: ["network.probe"] });
  store.registerAgent({ id: "claude@macbook", hostId: "macbook", kind: "claude", capabilities: ["agent.task"] });

  assert.equal(store.findAgentForHost("macbook", "network.probe").id, "probe@macbook");
  assert.equal(store.listAgents().length, 2);
  store.close();
});

test("unreadable agent fields leave healthy workers visible and routable", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "healthy", hostId: "host", capabilities: ["agent.task"], metadata: { label: "ready" } });
  store.registerAgent({ id: "unreadable", hostId: "host", capabilities: ["agent.task"] });
  const message = store.createMessage({ sender: "operator", recipient: "unreadable" });
  const job = store.createJob({ kind: "agent.task", requiredCapability: "agent.task", requestedBy: "operator", targetAgent: "unreadable" });
  store.db.exec(`
    UPDATE agents SET capabilities = '[', metadata = '{' WHERE id = 'unreadable';
    UPDATE agents SET last_seen = strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 second') WHERE id = 'healthy';
  `);

  assert.deepEqual(store.listAgents().map(({ id, capabilities, metadata }) => ({ id, capabilities, metadata })), [
    { id: "healthy", capabilities: ["agent.task"], metadata: { label: "ready" } },
    { id: "unreadable", capabilities: [], metadata: {} }
  ]);
  assert.equal(store.findAgentForHost("host", "agent.task").id, "healthy");
  assert.equal(store.agentSupports("unreadable", "agent.task"), false);
  assert.deepEqual(store.heartbeat("unreadable").capabilities, []);
  const pending = () => store.getPendingWork("unreadable", 1, { idsOnly: true, supportedJobsOnly: true });
  assert.deepEqual(pending(), { messages: [{ id: message.id }], jobs: [] });
  const raw = store.db.prepare("SELECT capabilities, metadata FROM agents WHERE id = ?").get("unreadable");
  assert.equal(raw.capabilities, "[");
  assert.equal(raw.metadata, "{");

  for (const capabilities of ['["agent.task",{}]', '["agent.task"]\0damaged']) {
    store.db.prepare("UPDATE agents SET capabilities = ?, metadata = ? WHERE id = ?")
      .run(capabilities, '{"label":"wrong"}\0damaged', "unreadable");
    assert.deepEqual(store.getAgent("unreadable").capabilities, []);
    assert.deepEqual(store.getAgent("unreadable").metadata, {});
    assert.equal(store.findAgentForHost("host", "agent.task").id, "healthy");
    assert.deepEqual(pending().jobs, []);
  }
  store.registerAgent({ id: "unreadable", hostId: "host", capabilities: ["agent.task"] });
  assert.deepEqual(pending().jobs, [{ id: job.id }]);
});

test("persists messages and job lifecycle", () => {
  const store = new Store(":memory:");
  store.registerAgent({ id: "codex@mini", hostId: "mini", kind: "codex" });
  const message = store.createMessage({ sender: "claude@book", recipient: "codex@mini", payload: { body: "hello" } });
  assert.equal(store.getMessages("codex@mini")[0].id, message.id);
  store.markMessageDelivered(message.id);
  assert.equal(store.getPendingWork("codex@mini").messages[0].id, message.id);
  store.acknowledgeMessage(message.id);
  assert.equal(store.markMessageDelivered(message.id).status, "acknowledged");

  const job = store.createJob({ kind: "network.probe", requestedBy: "claude@book", targetAgent: "codex@mini", payload: { checks: [] } });
  assert.equal(store.claimJob(job.id, "codex@mini").status, "running");
  assert.equal(store.claimJob(job.id, "codex@mini").status, "running");
  assert.equal(store.getPendingWork("codex@mini").jobs[0].id, job.id);
  assert.equal(store.completeJob(job.id, { ok: true }).status, "completed");
  assert.deepEqual(store.getJob(job.id).result, { ok: true });
  store.close();
});

test("reuses caller supplied IDs for safe retries", () => {
  const store = new Store(":memory:");
  const message = store.createMessage({
    id: "message-retry",
    sender: "claude@book",
    recipient: "codex@mini",
    payload: { body: "hello" }
  });
  const repeatedMessage = store.createMessage({
    id: "message-retry",
    sender: "different-sender",
    recipient: "different-recipient",
    payload: { body: "different" }
  });
  assert.deepEqual(repeatedMessage, message);

  const job = store.createJob({
    id: "job-retry",
    kind: "agent.task",
    requestedBy: "service-monitor",
    targetAgent: "codex@mini",
    payload: { prompt: "inspect" }
  });
  const repeatedJob = store.createJob({
    id: "job-retry",
    kind: "network.probe",
    requestedBy: "different-requester",
    targetAgent: "probe@mini",
    payload: { checks: [] }
  });
  assert.deepEqual(repeatedJob, job);
  store.close();
});

test("an expired job attempt cannot finish or fail a newer attempt", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "worker", hostId: "host" });
  const job = store.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const first = store.claimJob(job.id, "worker");
  store.db.prepare("UPDATE agents SET status = 'offline' WHERE id = ?").run("worker");
  store.requeueStaleJobs();
  store.heartbeat("worker");
  const second = store.claimJob(job.id, "worker");

  assert.ok(first.claim_token);
  assert.notEqual(second.claim_token, first.claim_token);
  assert.equal(store.completeJobBy(job.id, { stale: true }, "worker", first.claim_token), null);
  assert.equal(store.failJobBy(job.id, "stale error", "worker", first.claim_token), null);
  assert.equal(store.completeJobBy(job.id, {}, "worker"), null);
  assert.equal(store.getJob(job.id).status, "running");
  assert.equal(store.completeJobBy(job.id, { fresh: true }, "worker", second.claim_token).status, "completed");
});

test("the coordinator recovers running claims when their registration is missing", async (t) => {
  for (const trigger of ["registration", "heartbeat", "claim", "result", "maintenance"]) await t.test(trigger, (t) => {
    const recovered = [];
    const store = new Store(":memory:", { onRecoveredJob: (job) => recovered.push(job) });
    t.after(() => store.close());
    const worker = { id: "worker", hostId: "host", capabilities: ["agent.task"] };
    const other = { ...worker, id: "other" };
    store.registerAgent(worker);
    store.registerAgent(other);
    const create = (id, options) => store.createJob({ id, kind: "agent.task", requestedBy: "operator", ...options });
    const claim = (id, agentId) => store.claimJobForAgent(id, agentId, { claimTokenVersion: 1 }).job;
    const first = claim(create("retry").id, worker.id);
    claim(create("final", { targetAgent: worker.id, maxAttempts: 1 }).id, worker.id);
    const healthy = claim(create("healthy", { targetAgent: other.id }).id, other.id);
    const finished = claim(create("finished", { targetAgent: worker.id }).id, worker.id);
    const receipt = store.completeJobBy(finished.id, { accepted: true }, worker.id, finished.claim_token);
    store.db.prepare("DELETE FROM agents WHERE id = ?").run(worker.id);

    if (trigger === "registration") assert.equal(store.registerAgent(worker).status, "online");
    if (trigger === "heartbeat") assert.equal(store.heartbeat(worker.id), null);
    if (trigger === "claim") assert.equal(store.claimJobForAgent(first.id, worker.id).status, 403);
    if (trigger === "result") assert.equal(store.completeJobBy(first.id, { stale: true }, worker.id, first.claim_token), null);
    if (trigger === "maintenance") recovered.push(...store.refreshStaleJobs());

    assert.deepEqual(recovered.map(({ id, status }) => [id, status]).sort(), [["final", "failed"], ["retry", "queued"]]);
    assert.equal(store.getJob(first.id).claim_token, null);
    assert.equal(store.getJob(first.id).retry_agent, worker.id);
    assert.equal(store.getJob("final").claim_token, null);
    assert.ok(store.getJob("final").completed_at);
    assert.deepEqual(store.getJob(healthy.id), healthy);
    assert.deepEqual(store.completeJobBy(finished.id, { accepted: true }, worker.id, finished.claim_token), receipt);

    store.registerAgent(worker);
    assert.deepEqual(store.getPendingWork(worker.id, 50, { idsOnly: true }).jobs, [{ id: first.id }]);
    const replacement = claim(first.id, worker.id);
    assert.equal(replacement.attempts, 2);
    assert.notEqual(replacement.claim_token, first.claim_token);
    assert.equal(store.completeJobBy(first.id, { stale: true }, worker.id, first.claim_token), null);
    assert.deepEqual(store.completeJobBy(first.id, { fresh: true }, worker.id, replacement.claim_token).result, { fresh: true });
    assert.equal(recovered.length, 2);
  });
});

test("fractional and non-finite inbox limits cannot break SQLite reads", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.createMessage({ sender: "operator", recipient: "worker", payload: {} });
  for (const limit of ["1.5", "Infinity", "NaN", -1, 0, 500]) {
    assert.equal(store.getMessages("worker", limit).length, 1);
    assert.equal(store.getPendingWork("worker", limit).messages.length, 1);
  }
});

test("reopening an older inbox enables indexed newest-first reads", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-inbox-index-"));
  let reopened;
  t.after(async () => {
    reopened?.close();
    await rm(root, { recursive: true, force: true });
  });
  const filename = path.join(root, "relay.db");
  const original = new Store(filename);
  try {
    original.db.exec("DROP INDEX IF EXISTS messages_recipient_created");
    t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 0, 1) });
    for (const [id, recipient] of [["old", "worker"], ["unrelated", "other"]]) {
      original.createMessage({ id, sender: "operator", recipient });
    }
    t.mock.timers.tick(1);
    for (const id of ["same-time-first", "same-time-last"]) {
      original.createMessage({ id, sender: "operator", recipient: "worker" });
    }
    original.acknowledgeMessage("same-time-first");
  } finally {
    original.close();
  }

  reopened = new Store(filename);
  assert.deepEqual(reopened.getMessages("worker", 2).map(({ id }) => id), ["same-time-last", "same-time-first"]);
  const plan = reopened.db.prepare(`
    EXPLAIN QUERY PLAN SELECT * FROM messages WHERE recipient = ? ORDER BY created_at DESC, rowid DESC LIMIT ?
  `).all("worker", 2).map(({ detail }) => detail);
  assert.ok(plan.some((detail) => detail.includes("messages_recipient_created")), plan.join("\n"));
  assert.ok(plan.every((detail) => !detail.includes("TEMP B-TREE")), plan.join("\n"));
});

test("opening an older database migrates claims without losing a running job", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-migration-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const filename = path.join(root, "relay.db");
  const original = new Store(filename);
  original.registerAgent({ id: "worker", hostId: "host" });
  const created = original.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "inspect" } });
  original.claimJob(created.id, "worker", { withToken: false });
  const legacy = original.createJob({ kind: "agent.task", requestedBy: "operator" });
  original.claimJob(legacy.id, "worker", { withToken: false });
  original.db.exec(`
    DROP TRIGGER jobs_clear_retry_agent_after_queue;
    DROP INDEX jobs_retry_agent_created;
    ALTER TABLE jobs DROP COLUMN retry_agent;
    ALTER TABLE jobs DROP COLUMN claim_token;
  `);
  original.close();
  const migrated = new Store(filename);
  t.after(() => migrated.close());
  assert.equal(migrated.getJob(created.id).status, "running");
  assert.equal(migrated.getJob(created.id).claim_token, null);
  assert.equal(migrated.completeJobBy(created.id, { ok: true }, "worker").status, "completed");
  assert.equal(migrated.failJobBy(legacy.id, "retry me", "worker").retry_agent, "worker");
  assert.deepEqual(migrated.getPendingWork("worker", 1, { idsOnly: true }).jobs, [{ id: legacy.id }]);
});

test("the database clears retry hints when an older coordinator claims a job", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "first", hostId: "host" });
  const { id } = store.createJob({ kind: "agent.task", requestedBy: "operator" });
  const first = store.claimJob(id, "first");
  assert.equal(store.failJobBy(id, "retry", "first", first.claim_token).retry_agent, "first");

  // The previous schema's claim and requeue statements leave the new column untouched.
  store.db.prepare(`
    UPDATE jobs SET status = 'running', claimed_by = 'other', attempts = attempts + 1, claim_token = 'other-claim'
    WHERE id = ? AND status = 'queued'
  `).run(id);
  store.db.prepare(`
    UPDATE jobs SET status = 'queued', claimed_by = NULL, claim_token = NULL
    WHERE id = ? AND status = 'running'
  `).run(id);

  assert.equal(store.getJob(id).retry_agent, undefined);
  assert.deepEqual(store.getPendingWork("first").jobs, []);
  assert.equal(store.claimJob(id, "other").attempts, 3);
});

test("claim checks remain atomic when another database connection retries a job", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-claim-race-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const filename = path.join(root, "relay.db");
  const first = new Store(filename);
  const second = new Store(filename);
  t.after(() => { first.close(); second.close(); });
  first.registerAgent({ id: "worker", hostId: "host" });
  const created = first.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const oldClaim = first.claimJob(created.id, "worker");
  const getJob = first.getJob.bind(first);
  let raced = false;
  first.getJob = (id) => {
    const snapshot = getJob(id);
    if (!raced) {
      raced = true;
      second.failJobBy(id, "retry", "worker", oldClaim.claim_token);
      second.claimJob(id, "worker");
    }
    return snapshot;
  };
  assert.equal(first.completeJobBy(created.id, { stale: true }, "worker", oldClaim.claim_token), null);
  const current = second.getJob(created.id);
  assert.equal(current.status, "running");
  assert.equal(current.attempts, 2);
  assert.equal(current.result, null);
});

test("notification callbacks report the winning committed write across database connections", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-notification-race-"));
  const filename = path.join(root, "relay.db");
  const first = new Store(filename);
  const second = new Store(filename);
  t.after(async () => { first.close(); second.close(); await rm(root, { recursive: true, force: true }); });

  const message = { id: "race", sender: "operator", recipient: "worker" };
  const getMessage = first.getMessage.bind(first);
  const unexpectedNotice = () => assert.fail("the losing writer published a notification");
  const notices = [];
  t.mock.method(first, "getMessage", (id) => {
    const snapshot = getMessage(id);
    second.createMessage({ ...message, payload: { body: "winner" } }, {
      onCreated(created) {
        assert.deepEqual(getMessage(id), created);
        notices.push(created.id);
      }
    });
    return snapshot;
  }, { times: 1 });
  const stored = first.createMessage(message, { onCreated: unexpectedNotice });
  assert.deepEqual(stored.payload, { body: "winner" });

  first.registerAgent({ id: "worker", hostId: "host" });
  const job = first.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const claim = first.claimJob(job.id, "worker");
  const getJob = first.getJob.bind(first);
  const finishFromSecond = () => second.completeJobBy(job.id, { winner: true }, "worker", claim.claim_token, {
    onTransition(completed) {
      assert.deepEqual(getJob(job.id), completed);
      notices.push(completed.id);
    }
  });
  t.mock.method(first, "getJob", (id) => {
    const snapshot = getJob(id);
    finishFromSecond();
    return snapshot;
  }, { times: 1 });
  const receipt = first.completeJobBy(job.id, { loser: true }, "worker", claim.claim_token, { onTransition: unexpectedNotice });
  assert.deepEqual(receipt.result, { winner: true });
  assert.deepEqual(first.cancelJob(job.id, { onTransition: unexpectedNotice }), receipt);

  const cancellation = first.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const active = first.claimJob(cancellation.id, "worker");
  const prepare = first.db.prepare.bind(first.db);
  t.mock.method(first.db, "prepare", (sql) => {
    if (sql.includes("UPDATE jobs SET status = 'cancelled'")) {
      second.completeJobBy(cancellation.id, { wonBeforeCancel: true }, "worker", active.claim_token, {
        onTransition(completed) { notices.push(completed.id); }
      });
    }
    return prepare(sql);
  }, { times: 1 });
  const alreadyCompleted = first.cancelJob(cancellation.id, { onTransition: unexpectedNotice });
  assert.equal(alreadyCompleted.status, "completed");
  assert.deepEqual(alreadyCompleted.result, { wonBeforeCancel: true });
  assert.deepEqual(notices, [stored.id, job.id, cancellation.id]);
});

test("an outcome cannot confirm a claim requeued during renewal", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-renewal-race-"));
  const filename = path.join(root, "relay.db");
  const first = new Store(filename);
  const second = new Store(filename);
  t.after(async () => { first.close(); second.close(); await rm(root, { recursive: true, force: true }); });
  first.registerAgent({ id: "worker", hostId: "host" });
  const job = first.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const claim = first.claimJob(job.id, "worker");
  t.mock.timers.tick(45_001);
  const getJob = first.getJob.bind(first);
  t.mock.method(first, "getJob", (id) => {
    const running = getJob(id);
    second.heartbeat("worker");
    return running;
  }, { times: 1 });

  assert.equal(first.completeJobBy(job.id, { stale: true }, "worker", claim.claim_token), null);
  assert.equal(second.getJob(job.id).status, "queued");
  assert.equal(second.getJob(job.id).attempts, 1);
});

function invalidIdentifier(operation, field) {
  assert.throws(operation, (error) => {
    assert.equal(error.status, 400);
    assert.match(error.message, new RegExp(field));
    assert.ok(!error.message.includes("private-value"));
    return true;
  });
}

test("record IDs reject SQLite corruption, dot segments, and oversized worker URLs", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  for (const id of ["private-value\0id", "private-value\ud800", "private-value\udfff", ".", " .. ", "x".repeat(20_000), "雪".repeat(2000)]) {
    invalidIdentifier(() => store.createMessage({ id, sender: "operator", recipient: "worker" }), "message id");
    invalidIdentifier(() => store.createJob({ id, kind: "agent.task", requestedBy: "operator" }), "job id");
  }
  assert.equal(store.db.prepare("SELECT count(*) AS count FROM messages").get().count, 0);
  assert.equal(store.db.prepare("SELECT count(*) AS count FROM jobs").get().count, 0);
});

test("agent identities and references must survive X-Agent-ID without changes", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  for (const id of ["private-value\0", "private-value\ud800", "雪worker", "bad\nworker", " worker ", "worker\t", "bad\x7fworker", ".", "..", "x".repeat(4097)]) {
    invalidIdentifier(() => store.registerAgent({ id, hostId: "host" }), "agent id");
    invalidIdentifier(() => store.createMessage({ sender: id, recipient: "worker" }), "sender");
    invalidIdentifier(() => store.createMessage({ sender: "operator", recipient: id }), "recipient");
    invalidIdentifier(() => store.createJob({ kind: "agent.task", requestedBy: id }), "requested_by");
    invalidIdentifier(() => store.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: id }), "target_agent");
  }
  assert.equal(store.registerAgent({ id: "café", hostId: "雪host😀" }).id, "café");
  const message = store.createMessage({ sender: "café", recipient: "café" });
  assert.equal(store.acknowledgeMessageBy(message.id, "café").status, "acknowledged");
});

test("host and conversation identifiers reject corruption without restricting payload text", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  for (const id of ["private-value\0", "private-value\ud800", "private-value\udfff"]) {
    invalidIdentifier(() => store.registerAgent({ id: "worker", hostId: id }), "host_id");
    invalidIdentifier(() => store.findAgentForHost(id, "agent.task"), "host_id");
    invalidIdentifier(() => store.createMessage({ sender: "operator", recipient: "worker", conversationId: id }), "conversation_id");
    invalidIdentifier(() => store.createJob({ kind: "agent.task", requestedBy: "operator", sourceHost: id }), "source_host");
    invalidIdentifier(() => store.createJob({ kind: "agent.task", requestedBy: "operator", targetHost: id }), "target_host");
  }
  const text = "free text\0\ud800 text \udfff雪😀";
  const message = store.createMessage({ sender: "operator", recipient: "worker", conversationId: "雪😀", payload: { body: text } });
  assert.equal(message.conversation_id, "雪😀");
  assert.equal(message.payload.body, text);
  assert.equal(store.createMessage({ sender: "operator", recipient: "worker", conversationId: "" }).conversation_id, "");
  const job = store.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: text } });
  assert.equal(job.payload.prompt, text);
  store.claimJob(job.id, "worker");
  assert.equal(store.completeJob(job.id, { stdout: text }).result.stdout, text);
});

test("invalid selectors cannot acknowledge or claim a different identifier", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const message = store.createMessage({ id: "private-value�", sender: "operator", recipient: "worker" });
  const job = store.createJob({ id: message.id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  for (const id of ["private-value\ud800", "private-value\udfff", "private-value\0"]) {
    for (const operation of [
      () => store.getMessage(id), () => store.markMessageDelivered(id), () => store.acknowledgeMessage(id),
      () => store.markMessageDeliveredBy(id, "worker"), () => store.acknowledgeMessageBy(id, "worker")
    ]) invalidIdentifier(operation, "message id");
    for (const operation of [
      () => store.getJob(id), () => store.claimJob(id, "worker"), () => store.cancelJob(id),
      () => store.completeJob(id, {}), () => store.failJob(id, "failed"),
      () => store.completeJobBy(id, {}, "worker"), () => store.failJobBy(id, "failed", "worker")
    ]) invalidIdentifier(operation, "job id");
  }
  for (const actor of ["private-value\ud800", "private-value\0", " worker "]) {
    invalidIdentifier(() => store.acknowledgeMessageBy(message.id, actor), "agent id");
    invalidIdentifier(() => store.markMessageDeliveredBy(message.id, actor), "agent id");
    invalidIdentifier(() => store.claimJob(job.id, actor), "agent id");
    invalidIdentifier(() => store.completeJobBy(job.id, {}, actor), "agent id");
    invalidIdentifier(() => store.failJobBy(job.id, "failed", actor), "agent id");
    invalidIdentifier(() => store.getPendingWork(actor), "agent id");
    invalidIdentifier(() => store.getMessages(actor), "recipient");
    invalidIdentifier(() => store.getPendingMessages(actor), "recipient");
    invalidIdentifier(() => store.heartbeat(actor), "agent id");
    invalidIdentifier(() => store.getAgent(actor), "agent id");
  }
  assert.equal(store.getMessage(message.id).status, "queued");
  assert.equal(store.getJob(job.id).status, "queued");
  assert.equal(store.getMessage(` ${message.id} `), null);
  assert.equal(store.claimJob(` ${job.id} `, "worker"), null);
});

test("record IDs retain trim, slash, colon, emoji, and reply budgets", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  for (const id of ["  a:b/c😀  ", "x".repeat(4096), "雪".repeat(455) + "x", "😀".repeat(341) + "abcd"]) {
    assert.ok(encodeURIComponent(id.trim()).length <= 4096);
    const message = store.createMessage({ id, sender: "operator", recipient: "worker" });
    assert.equal(message.id, id.trim());
    const reply = store.createMessage({ id: `reply:${message.id}`, type: "reply", sender: "worker", recipient: "operator" });
    assert.equal(reply.id, `reply:${message.id}`);
    const job = store.createJob({ id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
    assert.equal(store.claimJob(job.id, "worker").id, id.trim());
  }
  invalidIdentifier(() => store.createMessage({ id: "x".repeat(4097), sender: "operator", recipient: "worker" }), "message id");
  invalidIdentifier(() => store.createMessage({ id: "x".repeat(4105), type: "reply", sender: "worker", recipient: "operator" }), "message id");
  assert.equal(store.createMessage({ id: "x".repeat(4104), type: "reply", sender: "worker", recipient: "operator" }).id.length, 4104);
  assert.equal(store.createMessage({ id: 123, sender: "operator", recipient: "worker" }).id, "123");
});

test("same-ID replays return the original before validating unused fields", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const message = store.createMessage({ id: "reply:" + "x".repeat(4096), sender: "worker", recipient: "operator", type: "reply" });
  const circular = {};
  circular.self = circular;
  assert.deepEqual(store.createMessage({ id: ` ${message.id} `, sender: "雪", recipient: " worker ", conversationId: "private-value\0", type: "request", payload: circular }), message);
  const job = store.createJob({ id: "job", kind: "agent.task", requestedBy: "operator" });
  assert.deepEqual(store.createJob({ id: " job ", kind: "other", requestedBy: "雪", targetAgent: " worker ", sourceHost: "private-value\0", payload: circular }), job);
});

test("legacy invalid rows do not prevent reopening or stale job recovery", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-legacy-identifiers-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const filename = path.join(root, "relay.db");
  const original = new Store(filename);
  original.registerAgent({ id: "worker", hostId: "host" });
  const legacy = original.createJob({ id: "legacy", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  original.claimJob(legacy.id, "worker");
  original.db.prepare("UPDATE jobs SET id = ? WHERE id = ?").run("legacy\0row", legacy.id);
  original.createJob({ id: "legacy", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  original.createJob({ id: "ordinary", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  original.claimJob("ordinary", "worker");
  original.db.exec("UPDATE agents SET status = 'offline'");
  original.close();
  const reopened = new Store(filename);
  t.after(() => reopened.close());
  assert.deepEqual(reopened.requeueStaleJobs().map(job => job.id), ["ordinary"]);
  assert.equal(reopened.getJob("legacy").status, "queued");
  assert.equal(reopened.db.prepare("SELECT status FROM jobs WHERE id = ?").get("legacy\0row").status, "queued");
});

test("stale recovery advances healthy jobs even when other stored job JSON is unreadable", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "worker", hostId: "host" });
  store.registerAgent({ id: "online", hostId: "host" });
  const entries = [
    ["bad-payload", "worker", 1, "2001-01-01T00:00:00.000Z"],
    ["valid-late", "worker", 2, "2001-01-04T00:00:00.000Z"],
    ["valid-early", "worker", 1, "2001-01-03T00:00:00.000Z"],
    ["bad-result", "worker", 2, "2001-01-02T00:00:00.000Z"],
    ["active", "online", 2, "2001-01-05T00:00:00.000Z"]
  ];
  for (const [id, targetAgent, maxAttempts, timestamp] of entries) {
    store.createJob({ id, kind: "agent.task", requestedBy: "operator", targetAgent, maxAttempts });
    store.claimJob(id, targetAgent);
    store.db.prepare("UPDATE jobs SET created_at = ? WHERE id = ?").run(timestamp, id);
  }
  store.db.exec(`
    UPDATE jobs SET payload = '{' WHERE id = 'bad-payload';
    UPDATE jobs SET result = '[' WHERE id = 'bad-result';
    UPDATE jobs SET created_at = CAST(created_at AS BLOB) WHERE id = 'valid-late';
    UPDATE agents SET status = 'offline' WHERE id = 'worker';
  `);

  const recovered = store.refreshStaleJobs();

  assert.deepEqual(recovered.map(({ id, status, attempts, claim_token }) => [id, status, attempts, claim_token]), [
    ["valid-early", "failed", 1, null], ["valid-late", "queued", 1, null]
  ]);
  assert.ok(recovered[0].completed_at);
  assert.equal(recovered[1].completed_at, null);
  assert.deepEqual(store.db.prepare(`
    SELECT status, payload, result FROM jobs WHERE id IN ('bad-payload', 'bad-result') ORDER BY id
  `).all().map(({ status, payload, result }) => [status, payload, result]), [["failed", "{", null], ["queued", "{}", "["]]);
  assert.equal(store.getJob("active").status, "running");
  assert.deepEqual(store.refreshStaleJobs(), []);
});

test("unreadable job results cannot fill a worker's replay page", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const agent = { id: "worker", hostId: "host", capabilities: ["agent.task"] };
  store.registerAgent(agent);
  const create = (id) => store.createJob({
    id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker", requiredCapability: "agent.task"
  });
  for (let i = 0; i < 200; i += 1) {
    const { id } = create(`bad-result-${i}`);
    store.claimJob(id, agent.id);
  }
  store.db.exec(`
    UPDATE jobs SET result = '[', created_at = '2001-01-01T00:00:00.000Z';
    UPDATE jobs SET created_at = '2000-01-01T00:00:00.000Z' WHERE id = 'bad-result-0';
    UPDATE agents SET status = 'offline';
  `);
  store.refreshStaleJobs();
  store.registerAgent(agent);
  const nested = `${"[".repeat(1100)}0${"]".repeat(1100)}`;
  create("deep-result");
  store.db.prepare("UPDATE jobs SET result = ?, created_at = '2001-01-02T00:00:00.000Z' WHERE id = ?")
    .run(nested, "deep-result");
  create("empty-result");
  store.db.prepare("UPDATE jobs SET result = '' WHERE id = ?").run("empty-result");

  const replay = store.getPendingWork(agent.id, 200, { idsOnly: true, includeJobState: true, supportedJobsOnly: true });
  assert.equal(replay.jobs.length, 2);
  assert.deepEqual(replay.jobs, [
    { id: "deep-result", status: "queued", attempts: 0 },
    { id: "empty-result", status: "queued", attempts: 0 }
  ]);
  assert.deepEqual(store.getPendingWork(agent.id).jobs.map(({ id }) => id), ["deep-result", "empty-result"]);
  assert.equal(store.getPendingWork(agent.id, 1, { idsOnly: true }).jobs[0].id, "bad-result-0");
  assert.throws(() => store.getJob("bad-result-0"), SyntaxError);
});

test("stale legacy IDs cannot notify a different running job", async (t) => {
  for (const [name, storedId, validId] of [
    ["NUL truncation", Buffer.from("shared\0legacy"), "shared"],
    ["invalid UTF-8 replacement", Buffer.from([0x73, 0x68, 0x61, 0x72, 0x65, 0x64, 0x80]), "shared�"]
  ]) await t.test(name, (t) => {
    const store = new Store(":memory:");
    t.after(() => store.close());
    for (const id of ["old-worker", "worker"]) store.registerAgent({ id, hostId: "host" });
    const legacy = store.createJob({ id: "legacy", kind: "agent.task", requestedBy: "worker", targetAgent: "old-worker", maxAttempts: 1 });
    store.claimJob(legacy.id, "old-worker");
    store.db.prepare("UPDATE jobs SET id = CAST(? AS TEXT) WHERE id = ?").run(storedId, legacy.id);
    store.createJob({ id: validId, kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
    const claimed = store.claimJob(validId, "worker");
    const worker = new Worker({ serverUrl: "http://unused", agentId: "worker", hostId: "host" });
    const controller = new AbortController();
    const outcome = { claimToken: claimed.claim_token, attempts: claimed.attempts, result: { ok: true } };
    worker.jobControllers.set(validId, { controller, claimToken: claimed.claim_token, attempts: claimed.attempts });
    worker.jobOutcomes.set(validId, outcome);
    store.db.prepare("UPDATE agents SET status = 'offline' WHERE id = ?").run("old-worker");

    const notifications = store.requeueStaleJobs();
    for (const job of notifications) worker.handleEvent({ event: `job.${job.status}`, data: job });

    assert.equal(controller.signal.aborted, false);
    assert.equal(worker.jobOutcomes.get(validId), outcome);
    assert.deepEqual(notifications, []);
    assert.equal(store.getJob(validId).status, "running");
    assert.equal(store.db.prepare("SELECT status FROM jobs WHERE CAST(id AS BLOB) = ?").get(storedId).status, "failed");
  });
});

test("legacy IDs cannot fill the worker or MCP pending limits", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const insertMessage = store.db.prepare(`
    INSERT INTO messages (id, sender, recipient, payload, created_at)
    VALUES (CAST(? AS TEXT), 'operator', 'worker', '{"body":"legacy message"}', '2000-01-01T00:00:00.000Z')
  `);
  const insertJob = store.db.prepare(`
    INSERT INTO jobs (id, kind, requested_by, target_agent, payload, created_at)
    VALUES (CAST(? AS TEXT), 'agent.task', 'operator', 'worker', '{}', '2000-01-01T00:00:00.000Z')
  `);
  for (let index = 0; index < 200; index += 1) {
    const tail = index % 2 ? [0, 120] : [0x80];
    const bytes = Buffer.concat([Buffer.from(`legacy-${index}`), Buffer.from(tail)]);
    insertMessage.run(bytes);
    insertJob.run(bytes);
  }
  for (const id of [".", "..", " \t", "x".repeat(4105)]) {
    insertMessage.run(Buffer.from(id));
    insertJob.run(Buffer.from(id));
  }

  const unicodeId = "é/文件😀�";
  const replyId = `reply:${"x".repeat(4096)}`;
  const longLegacyId = "x".repeat(4097);
  insertMessage.run(Buffer.from(longLegacyId));
  store.createMessage({ id: unicodeId, sender: "operator", recipient: "worker" });
  store.createMessage({ id: replyId, sender: "operator", recipient: "worker", type: "reply" });
  store.markMessageDelivered(replyId);
  store.createJob({ id: unicodeId, kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  store.claimJob(unicodeId, "worker");

  for (const idsOnly of [false, true]) {
    const pending = store.getPendingWork("worker", 200, { idsOnly });
    assert.equal(pending.messages.length, 3);
    assert.equal(pending.jobs.length, 1);
    assert.deepEqual(new Set(pending.messages.map(({ id }) => id)), new Set([unicodeId, replyId, longLegacyId]));
    assert.deepEqual(pending.jobs.map(({ id }) => id), [unicodeId]);
  }
  assert.deepEqual(store.getPendingMessages("worker", 2).map(({ id }) => id), [longLegacyId, unicodeId]);
  assert.equal(store.markMessageDelivered(longLegacyId).status, "delivered");
  assert.ok(store.getMessages("worker", 4).some(({ payload }) => payload.body === "legacy message"));
  assert.equal(store.db.prepare("SELECT count(*) AS count FROM jobs").get().count, 205);
});

test("unreadable messages cannot block worker replay or MCP inbox reads", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "worker", hostId: "host", kind: "codex" });
  const createMessage = (id) => store.createMessage({ id, sender: "operator", recipient: "worker" });
  for (let i = 0; i < 200; i += 1) createMessage(`unreadable-${i}`);
  store.db.exec(`UPDATE messages SET payload = '{', created_at = '2001-01-01T00:00:00.000Z'`);
  const valid = createMessage("deep-message");
  const nested = `${"[".repeat(1100)}0${"]".repeat(1100)}`;
  store.db.prepare("UPDATE messages SET payload = ?, created_at = '2001-01-02T00:00:00.000Z' WHERE id = ?")
    .run(`{"body":${nested}}`, valid.id);
  createMessage("unreadable-newest");
  store.db.exec(`UPDATE messages SET payload = '[', created_at = '2001-01-03T00:00:00.000Z' WHERE id = 'unreadable-newest'`);

  const pending = store.getPendingWork("worker", 200, { idsOnly: true, replyableOnly: true, supportedJobsOnly: true });
  assert.equal(pending.messages.length, 1);
  assert.deepEqual(pending.messages, [{ id: valid.id }]);
  assert.deepEqual(store.getPendingWork("worker", 1).messages.map(({ id }) => id), [valid.id]);
  assert.deepEqual(store.getPendingMessages("worker", 1).map(({ id }) => id), [valid.id]);
  assert.deepEqual(store.getMessages("worker", 1).map(({ id }) => id), [valid.id]);
  assert.equal(store.db.prepare("SELECT count(*) AS count FROM messages WHERE payload IN ('{', '[')").get().count, 201);
  assert.throws(() => store.getMessage("unreadable-newest"), SyntaxError);
});

test("replay and inbox queries exclude stored JSON with raw NUL suffixes", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const worker = { id: "worker", hostId: "host", capabilities: ["agent.task"] };
  store.registerAgent(worker);
  const createMessage = (id) => store.createMessage({ id, sender: "operator", recipient: worker.id });
  createMessage("invalid-oldest");
  createMessage("valid-message");
  createMessage("invalid-newest");
  const dates = ["2001-01-01T00:00:00.000Z", "2001-01-02T00:00:00.000Z", "2001-01-03T00:00:00.000Z"];
  const updateMessage = store.db.prepare("UPDATE messages SET payload = ?, created_at = ? WHERE id = ?");
  for (const [id, timestamp] of [["invalid-oldest", dates[0]], ["invalid-newest", dates[2]]]) {
    updateMessage.run('{"body":"wrong"}\0damaged', timestamp, id);
  }
  updateMessage.run(JSON.stringify({ body: "valid\0text" }), dates[1], "valid-message");

  const createJob = (id) => store.createJob({
    id, kind: "agent.task", requestedBy: "operator", targetAgent: worker.id, requiredCapability: "agent.task"
  });
  for (const id of ["invalid-payload", "invalid-result"]) {
    createJob(id);
    store.claimJob(id, worker.id);
  }
  store.db.prepare("UPDATE jobs SET payload = ?, created_at = ? WHERE id = 'invalid-payload'")
    .run('{"prompt":"wrong"}\0damaged', dates[0]);
  store.db.prepare("UPDATE jobs SET result = ?, created_at = ? WHERE id = 'invalid-result'")
    .run('{"output":"wrong"}\0damaged', dates[1]);
  store.db.exec("UPDATE agents SET status = 'offline'");
  assert.deepEqual(store.requeueStaleJobs(), []);
  store.registerAgent(worker);
  createJob("valid-job");

  const pending = store.getPendingWork(worker.id, 1, { idsOnly: true, supportedJobsOnly: true });
  assert.deepEqual(pending, { messages: [{ id: "valid-message" }], jobs: [{ id: "valid-job" }] });
  assert.equal(store.getPendingWork(worker.id, 1).jobs[0].id, "valid-job");
  assert.equal(store.getPendingMessages(worker.id, 1)[0].id, "valid-message");
  assert.equal(store.getMessages(worker.id, 1)[0].payload.body, "valid\0text");
});

test("replyable pending work skips unroutable legacy requests before limiting the batch", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const insertMessage = store.db.prepare(`
    INSERT INTO messages (id, sender, recipient, type, payload, status, created_at)
    VALUES (?, CAST(? AS TEXT), 'worker', ?, '{"body":"legacy"}', ?, ?)
  `);
  const requestTypes = ["message", "request", "task", "request\0old", "task\0old"];
  const invalidSenders = ["operator-😀", Buffer.from("operator\0old"), Buffer.from([0x80]), "operator "];
  const legacyIds = [];
  for (let i = 0; i < 200; i++) {
    const id = `legacy-${i}`;
    legacyIds.push(id);
    insertMessage.run(id, invalidSenders[i % invalidSenders.length], requestTypes[i % requestTypes.length],
      i % 2 ? "queued" : "delivered", "2000-01-01T00:00:00.000Z");
  }
  insertMessage.run("legacy-reply", "operator-😀", "reply", "queued", "2000-01-02T00:00:00.000Z");
  const message = store.createMessage({ id: "fresh", sender: "opérateur", recipient: "worker", type: "request" });
  store.createJob({ id: "job", kind: "agent.task", requestedBy: "opérateur", targetAgent: "worker" });

  const defaultPending = store.getPendingWork("worker", 200, { idsOnly: true });
  assert.deepEqual(new Set(defaultPending.messages.map(({ id }) => id)), new Set(legacyIds));
  const filtered = store.getPendingWork("worker", 200, { idsOnly: true, replyableOnly: true });
  assert.equal(filtered.messages.length, 2);
  assert.deepEqual(filtered, { messages: [{ id: "legacy-reply" }, { id: message.id }], jobs: [{ id: "job" }] });
  const { messages } = store.getPendingWork("worker", 200, { replyableOnly: true });
  assert.deepEqual(messages.map(({ id, sender }) => ({ id, sender })), [
    { id: "legacy-reply", sender: "operator-😀" }, { id: "fresh", sender: "opérateur" }
  ]);
  const inbox = store.getMessages("worker", 200);
  assert.ok(inbox.some(({ id, payload }) => legacyIds.includes(id) && payload.body === "legacy"));
  assert.equal(store.getPendingMessages("worker", 1)[0].created_at, "2000-01-01T00:00:00.000Z");
  assert.equal(store.getMessage("legacy-0").status, "delivered");
  assert.equal(store.getMessage("legacy-1").status, "queued");
});

test("pending work can exclude jobs outside the registered capabilities", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "worker", hostId: "host", capabilities: ["active-capability"] });
  for (const [id, requiredCapability] of [
    ["unsupported", "retired-capability"],
    ["blank", " \t"],
    ["bad-payload", null],
    ["legacy", null],
    ["supported", "\u00a0active-capability\t"]
  ]) {
    store.createJob({ id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker", requiredCapability });
  }
  store.db.prepare("UPDATE jobs SET created_at = '2000-01-01T00:00:00.000Z' WHERE id = ?").run("unsupported");
  store.db.prepare("UPDATE jobs SET payload = '{', created_at = '2000-01-02T00:00:00.000Z' WHERE id = ?").run("bad-payload");

  const unfiltered = store.getPendingWork("worker", 1, { idsOnly: true });
  assert.deepEqual(unfiltered.jobs, [{ id: "unsupported" }]);
  const filtered = store.getPendingWork("worker", 2, { supportedJobsOnly: true });
  assert.deepEqual(new Set(filtered.jobs.map(({ id }) => id)), new Set(["legacy", "supported"]));

  store.db.prepare("DELETE FROM agents WHERE id = ?").run("worker");
  assert.deepEqual(store.getPendingWork("worker", 2, { idsOnly: true, supportedJobsOnly: true }).jobs, []);
  assert.deepEqual(store.getPendingWork("worker", 2, { idsOnly: true }).jobs, [
    { id: "unsupported" }, { id: "bad-payload" }
  ]);
});

test("pending message pages use the status index to skip acknowledged history", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const update = store.db.prepare("UPDATE messages SET created_at = ?, sender = ?, payload = ? WHERE id = ?");
  const create = (id, offset, { delivered = false, sender = "operator", payload = '{"body":"inspect"}' } = {}) => {
    store.createMessage({ id, sender: "operator", recipient: "worker", type: "request" });
    if (delivered) store.markMessageDelivered(id);
    update.run(new Date(Date.UTC(2000, 0, 1, 0, 0, 0, offset)).toISOString(), sender, payload, id);
  };
  for (let index = 0; index < 50; index++) {
    const id = `acknowledged-${index}`;
    create(id, -100 + index);
    store.acknowledgeMessage(id);
  }
  create("unreadable", 0, { delivered: true, payload: "{" });
  create("unreplyable", 1, { sender: "operator-😀" });
  const nested = `${"[".repeat(1100)}0${"]".repeat(1100)}`;
  create("legacy", 2, { delivered: true, payload: `{"body":"legacy","context":${nested}}` });
  create("queued", 3);
  create("delivered", 4, { delivered: true });
  create("tied-queued", 5);
  create("tied-delivered", 5, { delivered: true });
  for (let index = 0; index < 30; index++) {
    create(`later-queued-${index}`, 6 + index);
    create(`later-delivered-${index}`, 6 + index, { delivered: true });
  }

  let plan;
  const prepare = store.db.prepare.bind(store.db);
  t.mock.method(store.db, "prepare", (sql) => {
    const statement = prepare(sql);
    if (!sql.includes("FROM messages")) return statement;
    return { all(...args) {
      plan = prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...args).map(({ detail }) => detail);
      return statement.all(...args);
    } };
  });
  for (const idsOnly of [true, false]) {
    const { messages } = store.getPendingWork("worker", 5, { idsOnly, replyableOnly: true });
    assert.deepEqual(messages.slice(0, 3).map(({ id }) => id), ["legacy", "queued", "delivered"]);
    assert.deepEqual(messages.slice(3).map(({ id }) => id).sort(), ["tied-delivered", "tied-queued"]);
    if (idsOnly) assert.deepEqual(messages[0], { id: "legacy" });
    else assert.equal(messages[0].payload.body, "legacy");
    assert.equal(plan.filter((step) => step.includes("messages_recipient_status")).length, 2, plan.join("\n"));
  }
});

test("pending job pages stop scanning once the oldest supported work is found", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  const update = store.db.prepare("UPDATE jobs SET created_at = ?, payload = ? WHERE id = ?");
  const create = (id, offset, {
    targetAgent = "worker", claimant = null, capability = "agent.task", storedPayload = '{"prompt":"inspect"}'
  } = {}) => {
    store.createJob({ id, kind: "agent.task", requestedBy: "operator", targetAgent, requiredCapability: capability });
    if (claimant) store.claimJob(id, claimant);
    update.run(new Date(Date.UTC(2000, 0, 1, 0, 0, 0, offset)).toISOString(), storedPayload, id);
  };
  create("unsupported", 0, { capability: "network.probe" });
  create("unreadable", 1, { claimant: "worker", storedPayload: "{" });
  create("other-claim", 2, { targetAgent: null, claimant: "other" });
  const nested = `${"[".repeat(1100)}0${"]".repeat(1100)}`;
  create("legacy-untargeted", 3, {
    targetAgent: null, claimant: "worker", storedPayload: `{"prompt":"legacy","context":${nested}}`
  });
  create("targeted-running", 4, { claimant: "worker" });
  create("targeted-queued", 5);
  create("tied-queued", 6);
  create("tied-untargeted", 6, { targetAgent: null, claimant: "worker" });
  for (let index = 0; index < 20; index++) {
    create(`later-queued-${index}`, 7 + index);
    create(`later-running-${index}`, 7 + index, { claimant: "worker" });
    create(`later-untargeted-${index}`, 7 + index, { targetAgent: null, claimant: "worker" });
  }

  let checked = 0;
  // Every fixture ID is valid. Count checks instead of timing the SQLite query.
  store.db.function("relay_addressable_id", { deterministic: true, directOnly: true }, (_id, _bytes, _limit) => {
    checked += 1;
    return 1;
  });
  for (const projection of [{ idsOnly: true }, { idsOnly: true, includeJobState: true }, {}]) {
    checked = 0;
    const { jobs } = store.getPendingWork("worker", 5, { supportedJobsOnly: true, ...projection });
    assert.deepEqual(jobs.slice(0, 3).map(({ id }) => id), ["legacy-untargeted", "targeted-running", "targeted-queued"]);
    assert.deepEqual(jobs.slice(3).map(({ id }) => id).sort(), ["tied-queued", "tied-untargeted"]);
    const [first] = jobs;
    if (projection.includeJobState) {
      assert.deepEqual(first, { id: "legacy-untargeted", status: "running", attempts: 1 });
    } else if (projection.idsOnly) {
      assert.deepEqual(first, { id: "legacy-untargeted" });
    } else {
      assert.equal(first.payload.prompt, "legacy");
    }
    assert.ok(checked <= 18, `checked ${checked} job IDs for a page of five`);
  }
});

test("filtered replay includes valid deeply nested jobs from older databases", (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.registerAgent({ id: "worker", hostId: "host", kind: "claude", capabilities: ["agent.task"] });

  const nested = `${"[".repeat(1100)}0${"]".repeat(1100)}`;
  for (const [id, payload] of [
    ["ordinary", `{"prompt":"inspect","context":${nested}}`],
    ["codex-only", `{"prompt":"inspect","workflow":"review","context":${nested}}`],
    ["invalid", `{"prompt":"inspect","context":${nested}`]
  ]) {
    store.createJob({ id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker", requiredCapability: "agent.task" });
    store.db.prepare("UPDATE jobs SET payload = ? WHERE id = ?").run(payload, id);
  }

  const pending = () => store.getPendingWork("worker", 200, { idsOnly: true, supportedJobsOnly: true }).jobs;
  assert.deepEqual(pending(), [{ id: "ordinary" }]);
  assert.equal(store.getJob("ordinary").payload.prompt, "inspect");

  store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  assert.deepEqual(new Set(pending().map(({ id }) => id)), new Set(["ordinary", "codex-only"]));
});

test("pending recovery accepts Unicode IDs in UTF-16 databases", async (t) => {
  for (const encoding of ["UTF-16le", "UTF-16be"]) await t.test(encoding, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-utf16-"));
    const filename = path.join(root, "relay.db");
    const initial = new DatabaseSync(filename);
    initial.exec(`PRAGMA encoding = '${encoding}'; CREATE TABLE seed (id TEXT)`);
    initial.close();
    const store = new Store(filename);
    t.after(async () => {
      store.close();
      await rm(root, { recursive: true, force: true });
    });
    store.createMessage({ id: "older", sender: "operator", recipient: "worker" });
    store.db.prepare("UPDATE messages SET id = ?, created_at = ? WHERE id = 'older'")
      .run("é\0suffix", "2000-01-01T00:00:00.000Z");
    const validId = "é/文件😀�";
    store.createMessage({ id: validId, sender: "opérateur", recipient: "worker" });

    const pending = store.getPendingWork("worker", 1, { idsOnly: true });
    assert.deepEqual(pending.messages, [{ id: validId }]);

    store.createMessage({ id: "legacy-sender", sender: "operator", recipient: "worker" });
    store.db.prepare("UPDATE messages SET sender = ?, type = ?, created_at = ? WHERE id = 'legacy-sender'")
      .run("opérateur\0old", "task\0old", "2000-01-01T00:00:00.000Z");
    assert.deepEqual(store.getPendingWork("worker", 1, { idsOnly: true, replyableOnly: true }).messages, [{ id: validId }]);

    store.registerAgent({ id: "worker", hostId: "host" });
    store.createJob({ id: validId, kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
    store.claimJob(validId, "worker");
    store.db.exec("UPDATE agents SET status = 'offline'");
    assert.deepEqual(store.requeueStaleJobs().map(({ id }) => id), [validId]);
  });
});
