import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { request as httpRequest } from "node:http";
import { createConnection } from "node:net";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { MAX_JSON_BYTES } from "../src/body.js";
import { createServer } from "../src/server.js";
import { Worker, runProcess } from "../src/worker.js";
import { requestJson } from "../src/http.js";

async function startRelay(t, {
  worker: startWorker = true, token = "integration-token", previousToken = "", workerToken = token, dbPath = ":memory:"
} = {}) {
  const app = createServer({ dbPath, token, previousToken });
  const errors = [];
  let worker;
  t.after(async () => {
    await worker?.stop();
    app.close();
    app.server.closeAllConnections();
  });
  await new Promise((resolve, reject) => {
    app.server.once("error", reject);
    app.server.listen(0, "127.0.0.1", resolve);
  });
  const serverUrl = `http://127.0.0.1:${app.server.address().port}`;
  const request = (route, options = {}) => requestJson(`${serverUrl}${route}`, {
    ...options,
    headers: { authorization: `Bearer ${token}`, ...options.headers }
  });
  if (startWorker) {
    worker = new Worker({
      serverUrl, agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      token: workerToken, logger: { log() {}, error: (error) => errors.push(error) }
    });
  }
  const dispatch = (prompt, extra = {}) => request("/v1/jobs", {
    method: "POST",
    body: { kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt }, ...extra }
  });
  return { app, worker, errors, serverUrl, request, dispatch };
}

async function waitUntil(predicate, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= deadline) throw new Error("condition timed out");
    await delay(10);
  }
}

async function recordWorkerEvents(t, { app, serverUrl }) {
  const events = [];
  app.server.prependListener("request", (incoming, outgoing) => {
    if (!incoming.url.startsWith("/v1/events?")) return;
    const write = outgoing.write;
    outgoing.write = (chunk, ...args) => {
      if (chunk.startsWith("event: ") && !chunk.startsWith("event: ready\n")) {
        const [event, data] = chunk.split("\n", 2);
        events.push([event.slice("event: ".length), JSON.parse(data.slice("data: ".length)).id]);
      }
      return write.call(outgoing, chunk, ...args);
    };
  });
  const controller = new AbortController();
  t.after(() => controller.abort());
  const response = await fetch(`${serverUrl}/v1/events?agent_id=worker`, {
    headers: { authorization: "Bearer integration-token", "x-agent-id": "worker" },
    signal: controller.signal
  });
  assert.equal(response.status, 200);
  // Read the initial frame so fetch keeps the subscription alive during the receipt checks.
  const { done } = await response.body.getReader().read();
  assert.equal(done, false, "event stream closed before ready");
  return events;
}

test("HTTP and MCP message retries confirm the stored record without a new notification", async (t) => {
  const relay = await startRelay(t, { worker: false });
  const { request } = relay;
  const events = await recordWorkerEvents(t, relay);
  const httpSend = async (body) => (await request("/v1/messages", { method: "POST", body })).message;
  const mcpSend = async (body) => (await request("/mcp", { method: "POST", body: {
    jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "send_message", arguments: body }
  } })).result.structuredContent;

  for (const [id, send, retry] of [["http", httpSend, mcpSend], ["mcp", mcpSend, httpSend]]) {
    const input = { id, sender: "operator", recipient: "worker", body: "original" };
    const created = await send(input);
    assert.equal(created.payload.body, "original");
    assert.deepEqual(await retry({ ...input, body: "changed" }), created);
    assert.deepEqual(await send({ ...input, body: "changed again" }), created);
  }
  assert.deepEqual(events, [["message.created", "http"], ["message.created", "mcp"]]);
});

test("job receipt retries publish only genuine state transitions", async (t) => {
  const relay = await startRelay(t, { worker: false });
  const { request, dispatch } = relay;
  const events = await recordWorkerEvents(t, relay);
  await request("/v1/agents/register", { method: "POST", body: {
    id: "worker", host_id: "host", kind: "codex", capabilities: ["agent.task"]
  } });
  const post = (id, action, body) => request(`/v1/jobs/${id}/${action}`, {
    method: "POST", headers: { "x-agent-id": "worker" }, body
  });
  const claim = (id) => post(id, "claim", { agent_id: "worker", claim_token_version: 1 });
  const expected = [];
  for (const [action, status, payload] of [
    ["complete", "completed", { result: { stdout: "done" } }],
    ["fail", "failed", { error: "permanent", retryable: false }],
    ["cancel", "cancelled", {}]
  ]) {
    const { job } = await dispatch("work", { id: action });
    assert.deepEqual(await dispatch("changed", { id: action }), { job });
    const { job: running } = await claim(action);
    const body = { ...payload, claim_token: running.claim_token };
    const receipt = await post(action, action, body);
    assert.equal(receipt.job.status, status);
    assert.deepEqual(await post(action, action, body), receipt);
    if (action === "cancel") assert.deepEqual(await post(action, "complete", body), receipt);
    expected.push(["job.created", action], [`job.${status}`, action]);
  }

  await dispatch("work again", { id: "retry" });
  const { job: running } = await claim("retry");
  const failure = { error: "temporary", claim_token: running.claim_token };
  assert.equal((await post("retry", "fail", failure)).job.status, "queued");
  await assert.rejects(post("retry", "fail", failure), { status: 409 });
  expected.push(["job.created", "retry"], ["job.created", "retry"]);
  assert.deepEqual(events, expected);
});

test("HTTP reads report SQLite contention and keep health checks responsive", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-http-read-lock-"));
  const dbPath = path.join(root, "relay.db");
  const { app, serverUrl, request } = await startRelay(t, { worker: false, dbPath });
  const db = app.store.db;
  db.exec("PRAGMA journal_mode = DELETE; PRAGMA busy_timeout = 150");
  app.store.registerAgent({ id: "worker", hostId: "host" });
  app.store.createJob({ id: "waiting", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const writer = new DatabaseSync(dbPath);
  t.after(async () => { writer.close(); await rm(root, { recursive: true, force: true }); });
  writer.exec("BEGIN EXCLUSIVE");

  const prepare = db.prepare.bind(db);
  const busyTimeout = () => prepare("PRAGMA busy_timeout").get().timeout;
  const waits = [];
  t.mock.method(db, "prepare", (sql) => {
    if (!sql.startsWith("PRAGMA")) waits.push(busyTimeout());
    return prepare(sql);
  });
  const logged = t.mock.method(console, "error", () => {});
  const routes = ["/readyz", "/v1/agents", "/v1/messages?agent_id=worker", "/v1/pending?agent_id=worker", "/v1/jobs/waiting"];
  const headers = { authorization: "Bearer integration-token", "x-agent-id": "worker" };
  const reads = Promise.all(routes.map(async (route) => {
    const response = await fetch(serverUrl + route, { headers });
    assert.equal(response.status, 503, route);
    assert.equal(response.headers.get("Retry-After"), "1");
    assert.deepEqual(await response.json(), { error: "database is busy" });
  }));
  const healthy = request("/healthz");
  const [health] = await Promise.all([healthy, reads]);
  assert.deepEqual(health, { ok: true, service: "agent-relay" });
  assert.ok(waits.length >= routes.length);
  assert.ok(waits.every((value) => value === 0));
  assert.equal(busyTimeout(), 150);
  await assert.rejects(request("/v1/pending?agent_id=worker", { headers: { "x-agent-id": "other" } }), { status: 403 });
  assert.equal(logged.mock.callCount(), 0);

  const message = { id: "after-lock", sender: "operator", recipient: "worker" };
  await assert.rejects(request("/v1/messages", { method: "POST", body: message }), { status: 503, message: "database is busy" });
  assert.equal(waits.at(-1), 150);
  writer.exec("ROLLBACK");
  assert.equal((await request("/v1/messages", { method: "POST", body: message })).message.id, message.id);
  for (const route of routes) await request(route, { headers });
  assert.equal(busyTimeout(), 150);

  db.exec("DROP TABLE jobs");
  await assert.rejects(request("/readyz"), { status: 500, message: "internal server error" });
  assert.equal(logged.mock.callCount(), 1);
  assert.equal(busyTimeout(), 150);
});

test("HTTP and MCP bound nesting before writes and return compact boundary records", { timeout: 10_000 }, async (t) => {
  const { app, serverUrl, request } = await startRelay(t, { worker: false });
  const nested = depth => '{"n":'.repeat(depth) + "null" + "}".repeat(depth);
  for (const [route, boundary, envelope] of [
    ["/v1/agents/register", 127, metadata => '{"id":"http","host_id":"host","metadata":' + metadata + "}"],
    ["/mcp", 125, metadata => '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"register_agent","arguments":{"agent_id":"mcp","host_id":"host","metadata":' + metadata + "}}}"]
  ]) {
    const before = app.store.listAgents().length;
    for (const depth of [boundary + 1, 5845]) {
      const response = await fetch(serverUrl + route, {
        method: "POST", headers: { authorization: "Bearer integration-token", "content-type": "application/json" },
        body: envelope(nested(depth))
      });
      assert.equal(response.status, 400);
      assert.match(await response.text(), /128 levels of nesting/);
      assert.equal(app.store.listAgents().length, before);
    }
    const accepted = await fetch(serverUrl + route, {
      method: "POST", headers: { authorization: "Bearer integration-token", "content-type": "application/json" },
      body: envelope(nested(boundary))
    });
    assert.equal(accepted.status, 200);
    await accepted.arrayBuffer();
    assert.equal(app.store.listAgents().length, before + 1);
  }
  const { agents } = await request("/v1/agents");
  assert.equal(agents.length, 2);
  const listed = await request("/mcp", { method: "POST", body: {
    jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "list_agents", arguments: {} }
  } });
  assert.deepEqual(JSON.parse(listed.result.content[0].text), agents);
  assert.ok(Buffer.byteLength(JSON.stringify(listed)) < 16_384);
  assert.equal((await request("/readyz")).ok, true);
});

test("MCP declines unsupported stream and session methods without reporting a missing endpoint", { timeout: 10_000 }, async (t) => {
  const { app, serverUrl, request } = await startRelay(t, { worker: false });
  const initialized = await request("/mcp", { method: "POST", body: {
    jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: "2025-06-18" }
  } });
  assert.equal(initialized.result.protocolVersion, "2025-06-18");
  for (const method of ["GET", "DELETE", "PUT"]) {
    const response = await fetch(`${serverUrl}/mcp`, {
      method, headers: { authorization: "Bearer integration-token", "mcp-protocol-version": "2025-06-18" }
    });
    assert.equal(response.status, 405, method);
    assert.equal(response.headers.get("allow"), "POST");
    await response.arrayBuffer();
  }
  const ping = await request("/mcp", { method: "POST", headers: { "mcp-protocol-version": "2025-06-18" }, body: {
    jsonrpc: "2.0", id: 2, method: "ping"
  } });
  assert.deepEqual(ping.result, {});
  await assert.rejects(request("/mcp", { method: "POST", headers: { "mcp-protocol-version": "2099-01-01" }, body: {
    jsonrpc: "2.0", id: 3, method: "tools/call", params: {
      name: "send_message", arguments: { sender: "operator", recipient: "worker", body: "must not be sent" }
    }
  } }), (error) => error.status === 400);
  assert.equal(app.store.db.prepare("SELECT count(*) AS count FROM messages").get().count, 0);
});

test("HTTP and MCP reject invalid UTF-8 before persisting messages", { timeout: 10_000 }, async (t) => {
  const { app, serverUrl, request } = await startRelay(t, { worker: false });
  const envelopes = [
    ["/v1/messages", '{"sender":"operator","recipient":"worker","payload":{"body":"', '"}}'],
    ["/mcp", '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"send_message","arguments":{"sender":"operator","recipient":"worker","body":"', '"}}}']
  ];
  for (const [route, prefix, suffix] of envelopes) {
    const bytes = Buffer.concat([Buffer.from(prefix), Buffer.from([0xff]), Buffer.from(suffix)]);
    const response = await new Promise((resolve, reject) => {
      const outgoing = httpRequest(new URL(route, serverUrl), {
        method: "POST",
        headers: { authorization: "Bearer integration-token", "content-type": "application/json", "content-length": bytes.length }
      }, (incoming) => {
        incoming.resume();
        incoming.on("end", () => resolve({ status: incoming.statusCode }));
        incoming.on("error", reject);
      });
      outgoing.setTimeout(5000, () => outgoing.destroy(new Error("request stalled")));
      outgoing.on("error", reject);
      outgoing.end(bytes);
    });
    assert.equal(response.status, 400, route);
    assert.equal(app.store.db.prepare("SELECT count(*) AS count FROM messages").get().count, 0);
  }
  const body = "€😀�";
  const { message } = await request("/v1/messages", {
    method: "POST", body: { sender: "operator", recipient: "worker", payload: { body } }
  });
  assert.equal(message.payload.body, body);
});

test("HTTP and MCP close oversized uploads after replying with 413", { timeout: 10_000 }, async (t) => {
  const { app, serverUrl, request } = await startRelay(t, { worker: false });
  const partialChunk = Buffer.alloc(MAX_JSON_BYTES + 1, 0x20);
  const chunkLength = (partialChunk.length + 1).toString(16);
  for (const [route, errorBody] of [
    ["/v1/messages", '"error":"request body exceeds 1048576 bytes"'],
    ["/mcp", '"error":{"code":-32700,"message":"request body exceeds 1048576 bytes"}']
  ]) await t.test(route, async (t) => {
    const socket = createConnection(Number(new URL(serverUrl).port), "127.0.0.1");
    t.after(() => socket.destroy());
    socket.setTimeout(2000, () => socket.destroy(new Error("server left the oversized upload open")));
    const response = await new Promise((resolve, reject) => {
      const chunks = [];
      socket.on("data", (chunk) => chunks.push(chunk));
      socket.once("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
      socket.once("error", reject);
      socket.write(`POST ${route} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer integration-token\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n${chunkLength}\r\n`);
      socket.write(partialChunk);
    });
    assert.match(response, /^HTTP\/1\.1 413 /);
    assert.match(response, /^Connection: close\r?$/im);
    assert.ok(response.includes(errorBody));
  });
  assert.equal(app.store.db.prepare("SELECT count(*) AS count FROM messages").get().count, 0);
  assert.equal((await request("/readyz")).ok, true);
});

test("old workers keep executing while the operator uses the new rotation credential", { timeout: 10_000 }, async (t) => {
  const { app, worker, dispatch, errors } = await startRelay(t, {
    token: "new-token", previousToken: "old-token", workerToken: "old-token"
  });
  let executions = 0;
  worker.runAgentTask = async () => ({ stdout: `completed ${++executions}` });
  await worker.start();
  const { job } = await dispatch("work during rotation");
  await waitUntil(() => app.store.getJob(job.id).status === "completed");
  assert.equal(app.store.getJob(job.id).result.stdout, "completed 1");
  assert.equal(app.store.getJob(job.id).attempts, 1);
  assert.equal(executions, 1);
  assert.deepEqual(errors, []);
});

test("HTTP workers retry, cancel a running task, and continue queued work serially", { timeout: 10_000 }, async (t) => {
  const { app, worker, dispatch, request, errors } = await startRelay(t);
  let failures = 0;
  let active = 0;
  let maxActive = 0;
  let cancelled = false;
  let cancellationEvent;
  const handleEvent = worker.handleEvent.bind(worker);
  worker.handleEvent = (event) => {
    if (event.event === "job.cancelled") cancellationEvent = event.data;
    handleEvent(event);
  };
  worker.runAgentTask = async ({ prompt }, { signal }) => {
    active += 1;
    maxActive = Math.max(maxActive, active);
    try {
      if (prompt === "retry" && failures++ < 2) throw new Error("transient failure");
      if (prompt === "slow") {
        try { await delay(20_000, null, { signal }); }
        finally { cancelled = signal.aborted; }
      }
      return { stdout: prompt };
    } finally { active -= 1; }
  };
  await worker.start();
  const { job: retry } = await dispatch("retry");
  await waitUntil(() => app.store.getJob(retry.id).status === "completed");
  assert.equal(app.store.getJob(retry.id).attempts, 3);

  const { job: slow } = await dispatch("slow");
  await waitUntil(() => active === 1);
  const { job: next } = await dispatch("next");
  const cancellation = await request(`/v1/jobs/${slow.id}/cancel`, {
    method: "POST", headers: { "x-agent-id": "operator" }, body: {}
  });
  assert.equal(cancellation.job.status, "cancelled");
  await waitUntil(() => app.store.getJob(next.id).status === "completed");
  assert.equal(cancelled, true);
  assert.equal(maxActive, 1);
  assert.equal(app.store.getJob(slow.id).status, "cancelled");
  assert.deepEqual(cancellationEvent, { id: slow.id, target_agent: "worker", status: "cancelled", attempts: 1 });
  assert.deepEqual(errors, []);
});

test("SSE delivers large terminal events and disconnects a backlogged subscriber", { timeout: 10_000 }, async (t) => {
  const { app, serverUrl, request } = await startRelay(t, { worker: false });
  const actor = { "x-agent-id": "worker" };
  let slowResponse;
  app.server.prependListener("request", (incoming, outgoing) => {
    if (incoming.headers["x-test-backpressure"] === "1") slowResponse = outgoing;
  });
  await request("/v1/agents/register", { method: "POST", body: {
    id: "worker", host_id: "host", kind: "codex", capabilities: ["agent.task"]
  } });
  const openEvents = async (query, headers) => {
    const response = await fetch(`${serverUrl}/v1/events?agent_id=worker${query}`, {
      headers: { authorization: "Bearer integration-token", ...actor, ...headers }, signal: AbortSignal.timeout(5000)
    });
    assert.equal(response.status, 200);
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    return async () => {
      while (!buffer.includes("\n\n")) {
        const { done, value } = await reader.read();
        assert.equal(done, false, "event stream closed");
        buffer += decoder.decode(value, { stream: true });
      }
      const end = buffer.indexOf("\n\n");
      const [event, data] = buffer.slice(0, end).split("\n");
      buffer = buffer.slice(end + 2);
      return { event: event.slice("event: ".length), data: JSON.parse(data.slice("data: ".length)) };
    };
  };
  const nextFullEvent = await openEvents("");
  const nextCompactEvent = await openEvents("&compact=1");
  const nextSlowEvent = await openEvents("&compact=1", { "x-test-backpressure": "1" });
  const ready = { event: "ready", data: { agent_id: "worker" } };
  assert.deepEqual(await nextFullEvent(), ready);
  assert.deepEqual(await nextCompactEvent(), ready);
  assert.deepEqual(await nextSlowEvent(), ready);

  const payload = { prompt: "" };
  const creation = { id: "large", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload };
  payload.prompt = "p".repeat(MAX_JSON_BYTES - Buffer.byteLength(JSON.stringify(creation)));
  const { job } = await request("/v1/jobs", { method: "POST", body: creation });
  assert.deepEqual(await nextFullEvent(), { event: "job.created", data: job });
  const compactCreation = await nextCompactEvent();
  assert.deepEqual(await nextSlowEvent(), compactCreation);
  const { job: claimed } = await request("/v1/jobs/large/claim", {
    method: "POST", headers: actor, body: { agent_id: "worker", claim_token_version: 1 }
  });
  const result = { stdout: "" };
  const completion = { claim_token: claimed.claim_token, result };
  result.stdout = "r".repeat(MAX_JSON_BYTES - Buffer.byteLength(JSON.stringify(completion)));
  // Simulate queued bytes without depending on the operating system's socket buffer size.
  Object.defineProperty(slowResponse, "writableLength", { value: 2 * MAX_JSON_BYTES });
  const { job: completed } = await request("/v1/jobs/large/complete", { method: "POST", headers: actor, body: completion });
  assert.ok(Buffer.byteLength(JSON.stringify(completed)) > 2 * MAX_JSON_BYTES);
  assert.deepEqual(await nextFullEvent(), { event: "job.completed", data: completed });
  assert.deepEqual(await nextCompactEvent(), {
    event: "job.completed", data: { id: "large", target_agent: "worker", status: "completed", attempts: 1 }
  });
  await assert.rejects(nextSlowEvent(), /terminated|event stream closed/);
  assert.deepEqual(compactCreation, {
    event: "job.created", data: { id: "large", target_agent: "worker", status: "queued", attempts: 0 }
  });

  const { message } = await request("/v1/messages", { method: "POST", body: { id: "next", sender: "operator", recipient: "worker", body: "next" } });
  assert.deepEqual(await nextFullEvent(), { event: "message.created", data: message });
  assert.deepEqual(await nextCompactEvent(), { event: "message.created", data: { id: "next", recipient: "worker" } });
});

test("heartbeat restores registration and drains work beyond a pending batch", { timeout: 10_000 }, async (t) => {
  const { app, worker, errors } = await startRelay(t);
  const jobs = Array.from({ length: 205 }, () => app.store.createJob({
    kind: "agent.task", requestedBy: "operator", targetAgent: "worker", requiredCapability: "agent.task", payload: { prompt: "backlog" }
  }));
  worker.runAgentTask = async () => ({ stdout: "done" });
  await worker.start();
  await waitUntil(() => jobs.slice(0, 200).every((job) => app.store.getJob(job.id).status === "completed"));
  app.store.db.exec("DELETE FROM agents");
  await worker.heartbeat();
  assert.equal(app.store.getAgent("worker").status, "online");
  await waitUntil(() => jobs.every((job) => app.store.getJob(job.id).status === "completed"));
  assert.ok(jobs.every((job) => app.store.getJob(job.id).attempts === 1));
  assert.deepEqual(errors, []);
});

test("worker replay lists compact records and fetches full records before execution", { timeout: 10_000 }, async (t) => {
  const { app, worker, request, errors } = await startRelay(t);
  const largeText = "x".repeat(800_000);
  const messageBody = `message ${largeText}`;
  const jobPrompt = `job ${largeText}`;
  await worker.register();
  const { message } = await request("/v1/messages", {
    method: "POST", body: { sender: "operator", recipient: "worker", payload: { body: messageBody } }
  });
  const job = app.store.createJob({
    kind: "agent.task", requestedBy: "operator", targetAgent: "worker", requiredCapability: "agent.task", payload: { prompt: jobPrompt }
  });
  app.store.markMessageDelivered(message.id);
  app.store.claimJob(job.id, "worker");

  const pending = await request("/v1/pending?agent_id=worker", { headers: { "x-agent-id": "worker" } });
  assert.equal(pending.messages[0].payload.body === messageBody, true);
  assert.equal(pending.jobs[0].payload.prompt === jobPrompt, true);

  const realRequest = worker.request.bind(worker);
  let replayResponse;
  worker.request = async (route, options) => {
    const response = await realRequest(route, options);
    if (route.startsWith("/v1/pending?")) replayResponse = response;
    return response;
  };
  const executed = [];
  worker.runAgentTask = async ({ prompt }) => {
    assert.ok(prompt === messageBody || prompt === jobPrompt);
    executed.push(prompt === messageBody ? message.id : job.id);
    return { stdout: "done" };
  };
  await worker.replayPending();
  await worker.drainPromise;

  const withoutCursor = ({ cursor, ...item }) => {
    assert.equal(typeof cursor, "string");
    return item;
  };
  assert.deepEqual(replayResponse.messages.map(withoutCursor), [{ id: message.id }]);
  assert.deepEqual(replayResponse.jobs.map(withoutCursor), [{ id: job.id, status: "running", attempts: 1 }]);
  assert.deepEqual(replayResponse.next, { messages: null, jobs: null });
  assert.deepEqual(executed, [message.id, job.id]);
  assert.equal(app.store.getMessage(message.id).status, "acknowledged");
  assert.equal(app.store.getJob(job.id).status, "completed");
  assert.deepEqual(errors, []);
});

test("a worker can reply to legacy IDs that do not fit the usual reply format", { timeout: 10_000 }, async (t) => {
  const { app, worker, errors } = await startRelay(t);
  await worker.register();
  const insert = app.store.db.prepare(`
    INSERT INTO messages (id, sender, recipient, type, payload, created_at)
    VALUES (?, 'operator', 'worker', 'task', '{"body":"legacy task"}', '2000-01-01T00:00:00.000Z')
  `);
  const ids = ["x".repeat(4097), "legacy", "legacy "];
  for (const id of ids) insert.run(id);
  worker.runAgentTask = async ({ prompt }) => ({ stdout: `handled ${prompt}` });

  await worker.replayPending();
  await worker.drainPromise;

  for (const id of ids) assert.ok(app.store.getMessage(id).status === "acknowledged");
  const replies = app.store.getMessages("operator");
  assert.equal(replies.length, 3);
  assert.equal(replies.filter(({ id }) => /^reply-sha256:[a-f0-9]{64}$/.test(id)).length, 2);
  assert.equal(replies.filter(({ id }) => id === "reply:legacy").length, 1);
  assert.ok(replies.every(({ payload }) => payload.body === "handled legacy task"));
  assert.deepEqual(errors, []);
});

test("an agent worker recovers newer requests past an unroutable legacy inbox", { timeout: 10_000 }, async (t) => {
  const { app, worker, errors } = await startRelay(t);
  await worker.register();
  const insert = app.store.db.prepare(`
    INSERT INTO messages (id, sender, recipient, type, payload, created_at)
    VALUES (?, 'operator-🙂', 'worker', 'task', '{"body":"legacy task"}', '2000-01-01T00:00:00.000Z')
  `);
  for (let index = 0; index < 200; index += 1) insert.run(`legacy-${index}`);
  app.store.db.prepare("UPDATE messages SET sender = ? WHERE id = 'legacy-0'").run("operator\0old");
  const current = app.store.createMessage({ sender: "opérateur", recipient: "worker", payload: { body: "new task" } });
  const prompts = [];
  worker.runAgentTask = async ({ prompt }) => {
    prompts.push(prompt);
    return { stdout: "done" };
  };

  await worker.replayPending();
  await worker.drainPromise;

  assert.equal(app.store.getMessage(current.id).status, "acknowledged");
  assert.equal(app.store.getMessage("legacy-0").status, "queued");
  assert.equal(app.store.getMessages("opérateur")[0].payload.body, "done");
  assert.deepEqual(prompts, ["new task"]);
  assert.deepEqual(errors, []);

  await assert.rejects(worker.handleMessage({ id: "legacy-0" }), /message reply address/);
  assert.equal(app.store.getMessage("legacy-0").status, "queued");
  assert.deepEqual(prompts, ["new task"]);
});

test("heartbeat recovers cached replies after ambiguous acknowledgements", { timeout: 10_000 }, async (t) => {
  for (const committed of [false, true]) {
    await t.test(committed ? "response lost after commit" : "request lost before commit", async (t) => {
      const { app, worker, request } = await startRelay(t);
      let executions = 0;
      worker.runAgentTask = async () => ({ stdout: `answer ${++executions}` });
      await worker.register();
      const { message } = await request("/v1/messages", {
        method: "POST",
        body: { sender: "operator", recipient: "worker", type: "request", payload: { body: "work" } }
      });
      const realRequest = worker.request.bind(worker);
      let loseAcknowledgement = true;
      worker.request = async (route, options) => {
        if (route.endsWith("/ack") && loseAcknowledgement) {
          loseAcknowledgement = false;
          if (committed) await realRequest(route, options);
          throw new Error("acknowledgement response lost");
        }
        return realRequest(route, options);
      };
      await assert.rejects(worker.handleMessage(message), /acknowledgement response lost/);
      assert.equal(worker.messageReplies.size, 1);
      assert.equal(app.store.getMessage(message.id).status, committed ? "acknowledged" : "delivered");
      if (committed) assert.deepEqual(app.store.getPendingWork("worker").messages, []);

      await worker.heartbeat();
      await worker.drainPromise;

      assert.equal(worker.messageReplies.size, 0);
      assert.equal(executions, 1);
      assert.equal(app.store.getMessage(message.id).status, "acknowledged");
      assert.deepEqual(app.store.getMessages("operator").map((reply) => reply.payload), [{
        body: "answer 1", result: { stdout: "answer 1" }, in_reply_to: message.id
      }]);
    });
  }
});

test("the CLI reuses --id after its worker goes offline and preserves the prompt", { timeout: 10_000 }, async (t) => {
  const { app, serverUrl } = await startRelay(t, { worker: false });
  app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  const args = ["src/cli.js", "task", "--server", serverUrl, "--target-agent", "worker", "--id", "stable-id", "--prompt=check x=y=z", "--wait-ms", "0"];
  const options = { timeoutMs: 5000, env: { ...process.env, AGENT_RELAY_TOKEN: "integration-token" } };
  const first = JSON.parse((await runProcess(process.execPath, args, options)).stdout);
  app.store.db.exec("UPDATE agents SET status = 'offline', capabilities = '[]'");
  const repeated = JSON.parse((await runProcess(process.execPath, args, options)).stdout);
  assert.equal(first.id, "stable-id");
  assert.equal(first.payload.prompt, "check x=y=z");
  assert.deepEqual(repeated, first);
  assert.equal(app.store.db.prepare("SELECT count(*) AS count FROM jobs").get().count, 1);
  const smoke = await runProcess(process.execPath, ["scripts/smoke.mjs"], {
    ...options, env: { ...options.env, AGENT_RELAY_URL: serverUrl }
  });
  assert.match(smoke.stdout, /\/healthz:.*"ok":true/);
  assert.match(smoke.stdout, /\/readyz:.*"ok":true/);
  assert.match(smoke.stdout, /\/v1\/agents:/);
});

test("the smoke check fails on invalid relay payloads despite HTTP 200", async (t) => {
  for (const [route, payload, error] of [
    ["/healthz", { ok: false, service: "agent-relay" }, /relay health check did not report success/],
    ["/readyz", { ok: true, service: "other" }, /relay readiness check did not report success/],
    ["/v1/agents", { agents: "invalid" }, /relay returned an invalid agent list/]
  ]) {
    await t.test(route, async () => {
      const responses = {
        "/healthz": { ok: true, service: "agent-relay" },
        "/readyz": { ok: true, service: "agent-relay" },
        "/v1/agents": { agents: [] },
        [route]: payload
      };
      const stub = `
        const responses = ${JSON.stringify(responses)};
        globalThis.fetch = async (url) => Response.json(responses[new URL(url).pathname]);
        await import("./scripts/smoke.mjs");
      `;
      await assert.rejects(
        runProcess(process.execPath, ["--input-type=module", "-e", stub], {
          env: { ...process.env, AGENT_RELAY_URL: "http://relay.test", AGENT_RELAY_TOKEN: "" },
          timeoutMs: 5000
        }),
        error
      );
    });
  }
});

test("large escaped task output fits both job results and message replies", { timeout: 10_000 }, async (t) => {
  const { app, worker, dispatch, request, errors } = await startRelay(t);
  worker.runAgentTask = async () => runProcess(process.execPath, ["-e", `
process.stdout.write("\\u0001".repeat(128_000));
process.stderr.write("\\u0001".repeat(128_000));`], { timeoutMs: 3000 });
  await worker.start();
  const { job } = await dispatch("large output");
  await waitUntil(() => app.store.getJob(job.id).status === "completed");
  assert.equal(app.store.getJob(job.id).result.stdout_truncated, true);
  const { message } = await request("/v1/messages", {
    method: "POST", body: { sender: "operator", recipient: "worker", type: "request", payload: { body: "large output" } }
  });
  await waitUntil(() => app.store.getMessage(message.id).status === "acknowledged");
  const reply = app.store.getMessage(`reply:${message.id}`);
  assert.equal(reply.payload.result.stderr_truncated, true);
  assert.deepEqual(errors, []);
});

test("an undeliverable result fails once instead of keeping a job running forever", { timeout: 10_000 }, async (t) => {
  const { app, worker, dispatch, errors } = await startRelay(t);
  let executions = 0;
  worker.runAgentTask = async () => { executions += 1; return { stdout: "x".repeat(1_048_576) }; };
  await worker.start();
  const { job } = await dispatch("undeliverable");
  await waitUntil(() => app.store.getJob(job.id).status === "failed");
  const failed = app.store.getJob(job.id);
  assert.match(failed.error, /HTTP 413/);
  assert.equal(failed.attempts, 1);
  assert.equal(executions, 1);
  assert.deepEqual(errors, []);
});

test("an undeliverable reply reports the error and acknowledges the original message", { timeout: 10_000 }, async (t) => {
  const { app, worker, request, errors } = await startRelay(t);
  let executions = 0;
  worker.runAgentTask = async () => { executions += 1; return { stdout: "x".repeat(1_048_576) }; };
  await worker.start();
  const { message } = await request("/v1/messages", {
    method: "POST", body: { sender: "operator", recipient: "worker", type: "request", payload: { body: "undeliverable" } }
  });
  await waitUntil(() => app.store.getMessage(message.id).status === "acknowledged");
  assert.match(app.store.getMessage(`reply:${message.id}`).payload.error, /HTTP 413/);
  assert.equal(executions, 1);
  assert.deepEqual(errors, []);
});

test("a large probe completes all checks with a bounded deliverable report", { timeout: 10_000 }, async (t) => {
  const { app, worker, request, errors } = await startRelay(t);
  worker.kind = "probe";
  worker.capabilities = ["network.probe"];
  await worker.start();
  const { job } = await request("/v1/jobs", { method: "POST", body: {
    kind: "network.probe", requested_by: "operator", target_agent: "worker",
    payload: { checks: Array.from({ length: 15_000 }, () => ({})) }
  } });
  await waitUntil(() => app.store.getJob(job.id).status === "completed");
  const completed = app.store.getJob(job.id);
  assert.equal(completed.attempts, 1);
  assert.equal(completed.result.ok, false);
  assert.equal(completed.result.truncated, true);
  assert.equal(completed.result.completed_checks, 15_000);
  assert.equal(completed.result.omitted_checks, 15_000 - completed.result.checks.length);
  assert.ok(Buffer.byteLength(JSON.stringify(completed.result)) <= 524_288);
  assert.deepEqual(errors, []);
});
