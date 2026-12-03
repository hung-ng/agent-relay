import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "../src/server.js";
import { EventEmitter } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { Store } from "../src/store.js";

function requestFor(method, url, body, headers = {}) {
  return {
    method,
    url,
    headers: { host: "localhost", "content-type": "application/json", ...headers },
    async *[Symbol.asyncIterator]() {
      if (body !== undefined) yield Buffer.from(JSON.stringify(body));
    }
  };
}

function responseFor(resolve) {
  return Object.assign(new EventEmitter(), {
    headers: {},
    setHeader(name, value) { this.headers[name] = value; },
    writeHead(status, headers = {}) {
      this.status = status;
      this.headers = { ...this.headers, ...headers };
    },
    end(body = "") {
      this.body = body;
      resolve(this);
    }
  });
}

async function jsonRequest(app, method, url, body, headers) {
  const response = await new Promise((resolve) => {
    app.server.emit("request", requestFor(method, url, body, headers), responseFor(resolve));
  });
  const value = response.body ? JSON.parse(response.body) : null;
  return { response, value };
}

function beforeFirstWrite(t, database, statementText, action) {
  let reached = false;
  const beforeWrite = () => {
    if (reached) return;
    reached = true;
    action();
  };
  const exec = database.exec.bind(database);
  const prepare = database.prepare.bind(database);
  t.mock.method(database, "exec", (sql) => {
    if (sql === "BEGIN IMMEDIATE") beforeWrite();
    return exec(sql);
  });
  t.mock.method(database, "prepare", (sql) => {
    const statement = prepare(sql);
    if (!sql.includes(statementText)) return statement;
    return { run(...args) { beforeWrite(); return statement.run(...args); } };
  });
  return () => reached;
}

test("routing text validation covers direct Store writes", (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  for (const suffix of ["\0private-value", "\ud800private-value", "\udfffprivate-value"]) {
    const badCapability = "agent.task" + suffix;
    for (const operation of [
      () => app.store.registerAgent({ id: "worker", hostId: "host", capabilities: [badCapability] }),
      () => app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex" + suffix }),
      () => app.store.createJob({ kind: "agent.task" + suffix, requestedBy: "operator" }),
      () => app.store.createJob({ kind: "agent.task", requestedBy: "operator", requiredCapability: badCapability }),
      () => app.store.createMessage({ sender: "operator", recipient: "worker", type: "request" + suffix })
    ]) assert.throws(operation, error => error.status === 400 && !error.message.includes("private-value"));
  }
  for (const table of ["agents", "jobs", "messages"]) {
    assert.equal(app.store.db.prepare(`SELECT count(*) AS count FROM ${table}`).get().count, 0);
  }
});

test("routing text is rejected through HTTP and MCP before persistence", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  const call = async (name, args) => {
    const { response, value } = await jsonRequest(app, "POST", "/mcp", {
      jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args }
    });
    assert.equal(response.status, 200);
    assert.equal(value.result.isError, true);
    assert.ok(!value.result.content[0].text.includes("private-value"));
  };
  const reject = async (route, body) => {
    const { response, value } = await jsonRequest(app, "POST", route, body);
    assert.equal(response.status, 400);
    assert.ok(!value.error.includes("private-value"));
  };
  for (const suffix of ["\0private-value", "\ud800private-value", "\udfffprivate-value"]) {
    const capability = "agent.task" + suffix;
    for (const fields of [{ capabilities: [capability] }, { kind: "codex" + suffix }]) {
      await reject("/v1/agents/register", { id: "new-worker", host_id: "host", ...fields });
      await call("register_agent", { agent_id: "new-worker", host_id: "host", ...fields });
    }
    // Legacy capability JSON can preserve values that raw SQLite routing fields cannot.
    app.store.db.prepare("UPDATE agents SET capabilities = ? WHERE id = ?")
      .run(JSON.stringify(["agent.task", capability]), "worker");
    for (const fields of [{ capability }, { kind: "agent.task" + suffix, capability: "agent.task" }]) {
      const job = { kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "inspect" }, ...fields };
      await reject("/v1/jobs", job);
      await call("dispatch_job", job);
    }
    const message = { sender: "operator", recipient: "worker", type: "request" + suffix, body: "inspect" };
    await reject("/v1/messages", message);
    await call("send_message", message);
  }
  assert.equal(app.store.listAgents().length, 1);
  for (const table of ["jobs", "messages"]) {
    assert.equal(app.store.db.prepare(`SELECT count(*) AS count FROM ${table}`).get().count, 0);
  }
});

test("routing text preserves Unicode, normalization, and same-ID replay", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  const capability = "custom/雪😀";
  const payloadText = "text\0\ud800😀";
  const agent = app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: [" " + capability + " ", capability] });
  assert.deepEqual(agent.capabilities, [capability]);
  const { response, value } = await jsonRequest(app, "POST", "/v1/jobs", {
    id: "job", kind: "agent.task", capability, requested_by: "operator", target_agent: "worker", payload: { prompt: payloadText }
  });
  assert.equal(response.status, 201);
  assert.equal(value.job.required_capability, capability);
  assert.equal(value.job.payload.prompt, payloadText);
  const claim = await jsonRequest(app, "POST", "/v1/jobs/job/claim", { agent_id: "worker", claim_token_version: 1 }, { "x-agent-id": "worker" });
  assert.equal(claim.response.status, 200);
  assert.equal(claim.value.job.status, "running");
  const replay = await jsonRequest(app, "POST", "/v1/jobs", {
    id: "job", kind: "invalid\0kind", capability: "invalid\ud800capability", requested_by: "operator", target_agent: "worker", payload: {}
  });
  assert.equal(replay.response.status, 201);
  assert.deepEqual(replay.value.job, claim.value.job);
  const message = app.store.createMessage({ id: "message", sender: "operator", recipient: "worker", type: capability, payload: { body: payloadText } });
  assert.equal(message.type, capability);
  assert.equal(message.payload.body, payloadText);
  assert.deepEqual(app.store.createMessage({ id: "message", sender: "operator", recipient: "worker", type: "request\0invalid" }), message);
});

test("pending replay filters unroutable legacy requests only when requested", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.createMessage({ id: "legacy", sender: "operator", recipient: "worker", type: "request" });
  app.store.db.prepare("UPDATE messages SET sender = ?, created_at = ? WHERE id = 'legacy'")
    .run("operator-😀", "2000-01-01T00:00:00.000Z");
  app.store.createMessage({ id: "fresh", sender: "opérateur", recipient: "worker", type: "task" });
  const route = "/v1/pending?agent_id=worker&limit=1&ids_only=1";
  const headers = { "x-agent-id": "worker" };
  for (const query of ["", "&replyable_only=0", "&replyable_only=1"]) {
    const { response, value } = await jsonRequest(app, "GET", route + query, undefined, headers);
    assert.equal(response.status, 200);
    assert.deepEqual(value.messages, [{ id: query === "&replyable_only=1" ? "fresh" : "legacy" }]);
  }
  const { response, value } = await jsonRequest(app, "GET", "/v1/messages?agent_id=worker");
  assert.equal(response.status, 200);
  assert.equal(value.messages.find(({ id }) => id === "legacy").status, "queued");
});

test("pending job state is opt-in for ID-only reads", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  const headers = { "x-agent-id": "worker" };
  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "worker", host_id: "mini", kind: "probe", capabilities: ["network.probe"]
  });
  await jsonRequest(app, "POST", "/v1/messages", { id: "msg", sender: "operator", recipient: "worker" });
  for (const id of ["queued-job", "running-job"]) {
    await jsonRequest(app, "POST", "/v1/jobs", {
      id, kind: "network.probe", requested_by: "operator", target_agent: "worker", payload: { checks: [] }
    });
    t.mock.timers.tick(1);
  }
  const claim = await jsonRequest(app, "POST", "/v1/jobs/running-job/claim", {
    agent_id: "worker", claim_token_version: 1
  }, headers);
  assert.equal(claim.response.status, 200);

  const route = "/v1/pending?agent_id=worker";
  const ids = await jsonRequest(app, "GET", `${route}&ids_only=1`, undefined, headers);
  const state = await jsonRequest(app, "GET", `${route}&ids_only=1&include_job_state=1`, undefined, headers);
  const full = await jsonRequest(app, "GET", `${route}&include_job_state=1`, undefined, headers);
  assert.deepEqual(ids.value.messages, [{ id: "msg" }]);
  assert.deepEqual(state.value.messages, ids.value.messages);
  assert.deepEqual(ids.value.jobs, [{ id: "queued-job" }, { id: "running-job" }]);
  assert.deepEqual(state.value.jobs, [
    { id: "queued-job", status: "queued", attempts: 0 },
    { id: "running-job", status: "running", attempts: 1 }
  ]);
  assert.deepEqual(full.value.jobs.find(({ id }) => id === "running-job"), claim.value.job);
});

test("pending pages advance independently across tied records and stop at their original horizon", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host", kind: "probe", capabilities: ["network.probe"] });
  const addMessage = (id) => app.store.createMessage({ id, sender: "operator", recipient: "worker" });
  const addJob = (id, requiredCapability = "network.probe") => app.store.createJob({
    id, kind: "network.probe", requestedBy: "operator", targetAgent: "worker", requiredCapability
  });
  addJob("unsupported", "agent.task");
  ["m1", "m2", "m3"].forEach(addMessage);
  for (const id of ["j1", "j2", "j3", "j4", "j5"]) addJob(id);

  const route = "/v1/pending?agent_id=worker&paged=1&ids_only=1&supported_jobs_only=1&limit=2";
  const pending = async (next = {}) => {
    const query = new URLSearchParams();
    if (next.messages) query.set("messages_after", next.messages);
    if (next.jobs) query.set("jobs_after", next.jobs);
    const { response, value } = await jsonRequest(app, "GET", `${route}&${query}`, undefined, { "x-agent-id": "worker" });
    assert.equal(response.status, 200);
    return value;
  };
  const first = await pending();
  const ids = (page) => page.map(({ id }) => id);
  assert.deepEqual(ids(first.messages), ["m1", "m2"]);
  assert.deepEqual(ids(first.jobs), ["j1", "j2"]);
  assert.equal(first.next.messages, first.messages.at(-1).cursor);
  assert.equal(first.next.jobs, first.jobs.at(-1).cursor);

  app.store.acknowledgeMessage("m1");
  app.store.acknowledgeMessage("m2");
  for (const id of ["j1", "j2"]) {
    app.store.claimJob(id, "worker");
    app.store.completeJob(id, {});
  }
  addMessage("m4");
  addJob("j6");

  const second = await pending(first.next);
  assert.deepEqual(ids(second.messages), ["m3"]);
  assert.deepEqual(ids(second.jobs), ["j3", "j4"]);
  assert.equal(second.next.messages, null);
  assert.equal(typeof second.next.jobs, "string");
  const third = await pending(second.next);
  assert.deepEqual(ids(third.messages), ["m3", "m4"]);
  assert.deepEqual(ids(third.jobs), ["j5"]);
  assert.equal(typeof third.jobs[0].cursor, "string");
  assert.deepEqual(third.next, { messages: null, jobs: null });

  for (const cursor of ["malformed", "3.2", "1.9999999999999999999"]) {
    const { response, value } = await jsonRequest(app, "GET", `${route}&jobs_after=${cursor}`, undefined, { "x-agent-id": "worker" });
    assert.equal(response.status, 400);
    assert.equal(value.error, "invalid pending replay cursor");
  }
});

test("untargeted jobs replay for their claimant and recover when the claimant goes offline", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
  t.after(() => app.close());
  for (const id of ["expiring", "online"]) {
    app.store.registerAgent({ id, hostId: "host", kind: "probe", capabilities: ["network.probe"] });
  }
  for (const [id, agent, maxAttempts] of [["retry", "expiring", 2], ["exhausted", "expiring", 1], ["active", "online", 2]]) {
    app.store.createJob({ id, kind: "network.probe", requestedBy: "operator", requiredCapability: "network.probe", maxAttempts });
    const { response, value } = await jsonRequest(app, "POST", `/v1/jobs/${id}/claim`, {
      agent_id: agent, claim_token_version: 1
    }, { "x-agent-id": agent });
    assert.equal(response.status, 200);
    assert.equal(value.job.claimed_by, agent);
    assert.equal(value.job.target_agent, null);
  }
  const pending = async (agent) => {
    const { response, value } = await jsonRequest(app, "GET",
      `/v1/pending?agent_id=${agent}&ids_only=1&supported_jobs_only=1`, undefined, { "x-agent-id": agent });
    assert.equal(response.status, 200);
    return value.jobs.map(({ id }) => id).sort();
  };

  await t.test("running claims replay for their owner", async () => {
    assert.deepEqual(await pending("expiring"), ["exhausted", "retry"]);
    assert.deepEqual(await pending("online"), ["active"]);
  });

  await t.test("stale claims requeue or fail according to the attempt limit", async () => {
    const expired = app.store.getJob("retry");
    t.mock.timers.tick(45_000);
    const heartbeat = await jsonRequest(app, "POST", "/v1/agents/online/heartbeat", undefined, { "x-agent-id": "online" });
    assert.equal(heartbeat.response.status, 200);
    t.mock.timers.tick(1);
    assert.deepEqual(app.store.refreshStaleJobs().map(({ id, status }) => [id, status]).sort(), [
      ["exhausted", "failed"], ["retry", "queued"]
    ]);
    assert.deepEqual(await pending("expiring"), ["retry"]);
    assert.deepEqual(await pending("online"), ["active"]);
    const queued = app.store.getJob("retry");
    assert.equal(queued.retry_agent, "expiring");
    assert.equal(queued.claimed_by, null);
    assert.equal(queued.claim_token, null);
    assert.equal(queued.target_agent, null);
    assert.equal(app.store.getJob("exhausted").retry_agent, undefined);
    const formerClaimant = { "x-agent-id": "expiring" };
    assert.equal((await jsonRequest(app, "POST", "/v1/jobs/retry/cancel", {}, formerClaimant)).response.status, 403);
    assert.equal((await jsonRequest(app, "POST", "/v1/jobs/retry/complete", {
      claim_token: expired.claim_token, result: { stale: true }
    }, formerClaimant)).response.status, 403);
    const retry = await jsonRequest(app, "POST", "/v1/jobs/retry/claim", {
      agent_id: "online", claim_token_version: 1
    }, { "x-agent-id": "online" });
    assert.equal(retry.response.status, 200);
    assert.equal(retry.value.job.attempts, 2);
    assert.notEqual(retry.value.job.claim_token, expired.claim_token);
    assert.equal(retry.value.job.retry_agent, undefined);
    assert.deepEqual(await pending("expiring"), []);
  });
});

test("late worker requests recover expired claims before scheduled maintenance", async (t) => {
  for (const action of ["heartbeat", "register", "MCP register", "complete", "fail"]) await t.test(action, async (t) => {
    t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
    const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
    t.after(() => app.close());
    const headers = { "x-agent-id": "worker" };
    const registration = { host_id: "host", kind: "probe", capabilities: ["network.probe"] };
    const request = (route, body) => jsonRequest(app, "POST", route, body, headers);
    await request("/v1/agents/register", { id: "worker", ...registration });
    for (const [id, maxAttempts] of [["retry", 2], ["exhausted", 1]]) {
      app.store.createJob({ id, kind: "network.probe", requestedBy: "operator", maxAttempts });
    }
    const old = (await request("/v1/jobs/retry/claim", { agent_id: "worker", claim_token_version: 1 })).value.job;
    await request("/v1/jobs/exhausted/claim", { agent_id: "worker", claim_token_version: 1 });
    const frames = [];
    const stream = Object.assign(new EventEmitter(), requestFor("GET", "/v1/events?agent_id=worker&compact=1", undefined, headers));
    app.server.emit("request", stream, Object.assign(new EventEmitter(), {
      writeHead(status) { assert.equal(status, 200); },
      write(frame) { frames.push(frame); return true; },
      end() { this.emit("close"); }
    }));

    t.mock.timers.tick(45_001);
    if (action === "register") assert.equal((await request("/v1/agents/register", { id: "worker", ...registration })).response.status, 200);
    else if (action === "heartbeat") assert.equal((await request("/v1/agents/worker/heartbeat")).response.status, 200);
    else if (action === "MCP register") {
      const { value } = await request("/mcp", {
        jsonrpc: "2.0", method: "tools/call", id: 1,
        params: { name: "register_agent", arguments: { agent_id: "worker", ...registration } }
      });
      assert.ok(value.result);
      assert.equal(value.result.isError, undefined);
    } else {
      const { response } = await request(`/v1/jobs/retry/${action}`, {
        claim_token: old.claim_token, error: "late failure", result: { late: true }
      });
      assert.equal(response.status, 409);
      await request("/v1/agents/worker/heartbeat");
    }

    const queued = app.store.getJob("retry");
    assert.equal(queued.status, "queued");
    assert.equal(queued.claim_token, null);
    assert.equal(queued.retry_agent, "worker");
    assert.equal(app.store.getJob("exhausted").status, "failed");
    assert.deepEqual(frames.slice(1).map((frame) => JSON.parse(frame.split("\ndata: ")[1]).status).sort(), ["failed", "queued"]);

    const { value: next } = await request("/v1/jobs/retry/claim", { agent_id: "worker", claim_token_version: 1 });
    assert.equal(next.job.attempts, 2);
    assert.notEqual(next.job.claim_token, old.claim_token);
    const stale = await request("/v1/jobs/retry/complete", { claim_token: old.claim_token, result: { late: true } });
    assert.equal(stale.response.status, 409);
    const accepted = await request("/v1/jobs/retry/complete", { claim_token: next.job.claim_token, result: { ok: true } });
    assert.equal(accepted.response.status, 200);
    t.mock.timers.tick(45_001);
    const receipt = await request("/v1/jobs/retry/complete", { claim_token: next.job.claim_token, result: { duplicate: true } });
    assert.deepEqual(receipt.value, accepted.value);
  });
});

test("cancelling an untargeted job notifies its claimant", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host" });
  app.store.createJob({ id: "job", kind: "network.probe", requestedBy: "operator" });
  const claim = await jsonRequest(app, "POST", "/v1/jobs/job/claim", {
    agent_id: "worker", claim_token_version: 1
  }, { "x-agent-id": "worker" });
  assert.equal(claim.response.status, 200);

  const frames = [];
  const request = Object.assign(new EventEmitter(), requestFor("GET", "/v1/events?agent_id=worker&compact=1", undefined, { "x-agent-id": "worker" }));
  const response = Object.assign(new EventEmitter(), {
    writeHead(status) { assert.equal(status, 200); },
    write(frame) { frames.push(frame); },
    end() { this.emit("close"); }
  });
  app.server.emit("request", request, response);
  const cancellation = await jsonRequest(app, "POST", "/v1/jobs/job/cancel", {}, { "x-agent-id": "operator" });
  assert.equal(cancellation.response.status, 200);
  assert.deepEqual(frames, [
    'event: ready\ndata: {"agent_id":"worker"}\n\n',
    'event: job.cancelled\ndata: {"id":"job","target_agent":null,"status":"cancelled","attempts":1}\n\n'
  ]);
});

test("scheduled recovery notifies the former claimant of an untargeted job", async (t) => {
  for (const cause of ["expired registration", "missing registration"]) await t.test(cause, async (t) => {
    t.mock.timers.enable({ apis: ["Date", "setInterval"], now: Date.UTC(2026, 9, 23) });
    const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
    t.after(() => app.close());
    for (const id of ["worker", "other"]) app.store.registerAgent({ id, hostId: "host" });
    for (const [id, owner, maxAttempts] of [["exhausted", "worker", 1], ["retry", "worker", 2], ["live", "other", 1]]) {
      app.store.createJob({ id, kind: "network.probe", requestedBy: "operator", maxAttempts });
      const claim = await jsonRequest(app, "POST", `/v1/jobs/${id}/claim`, { agent_id: owner, claim_token_version: 1 }, { "x-agent-id": owner });
      assert.equal(claim.response.status, 200);
    }
    const subscribe = (id, compact) => {
      const frames = [];
      const request = Object.assign(new EventEmitter(), requestFor("GET", `/v1/events?agent_id=${id}&compact=${compact ? 1 : 0}`, undefined, { "x-agent-id": id }));
      const response = Object.assign(new EventEmitter(), {
        writeHead(status) { assert.equal(status, 200); },
        write(frame) { if (frame.startsWith("event: job.")) frames.push(frame); },
        end() { this.emit("close"); }
      });
      app.server.emit("request", request, response);
      return frames;
    };
    const claimant = subscribe("worker", true);
    const operator = subscribe("operator", false);
    const other = subscribe("other", false);
    if (cause === "missing registration") app.store.db.prepare("DELETE FROM agents WHERE id = ?").run("worker");
    else app.store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run("2000-01-01T00:00:00.000Z", "worker");
    t.mock.timers.tick(15_000);

    assert.equal(app.store.getJob("exhausted").status, "failed");
    assert.equal(app.store.getJob("retry").status, "queued");
    assert.equal(app.store.getJob("live").status, "running");
    assert.deepEqual(claimant.slice().sort(), [
      'event: job.created\ndata: {"id":"retry","target_agent":null,"status":"queued","attempts":1,"retry_agent":"worker"}\n\n',
      'event: job.failed\ndata: {"id":"exhausted","target_agent":null,"status":"failed","attempts":1}\n\n'
    ]);
    const failed = operator.find((frame) => frame.startsWith("event: job.failed\n"));
    assert.deepEqual(JSON.parse(failed.split("\n")[1].slice("data: ".length)), app.store.getJob("exhausted"));
    assert.deepEqual(other, []);
    t.mock.timers.tick(15_000);
    assert.equal(claimant.length, 2);
    assert.equal(operator.length, 2);
  });
});

test("coordinator accepts both rotation credentials and rejects the previous one after revocation", async (t) => {
  const overlapping = createServer({ dbPath: ":memory:", token: "new-token", previousToken: "old-token" });
  const revoked = createServer({ dbPath: ":memory:", token: "new-token", previousToken: "" });
  t.after(() => { overlapping.close(); revoked.close(); });
  for (const credential of ["new-token", "old-token", "wrong-token", "", null]) {
    const headers = credential === null ? {} : { authorization: `Bearer ${credential}` };
    const overlap = await jsonRequest(overlapping, "GET", "/healthz", undefined, headers);
    assert.equal(overlap.response.status, ["new-token", "old-token"].includes(credential) ? 200 : 401);
    const single = await jsonRequest(revoked, "GET", "/healthz", undefined, headers);
    assert.equal(single.response.status, credential === "new-token" ? 200 : 401);
  }
  const malformed = await jsonRequest(overlapping, "GET", "/healthz", undefined, { authorization: ["Bearer new-token"] });
  assert.equal(malformed.response.status, 401);
});

test("previous credentials cannot silently disable coordinator authentication", () => {
  assert.throws(() => createServer({ dbPath: ":memory:", token: "", previousToken: "old-token" }), /requires AGENT_RELAY_TOKEN/);
  assert.throws(() => createServer({ dbPath: ":memory:", token: null, previousToken: "" }), /must be strings/);
  assert.throws(() => createServer({ dbPath: ":memory:", token: "new-token", previousToken: true }), /must be strings/);
});

test("dispatch selects an agent with the requested capability", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());

  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "claude@mini",
    host_id: "mini",
    kind: "claude",
    capabilities: ["agent.task"]
  });
  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "probe@mini",
    host_id: "mini",
    kind: "probe",
    capabilities: ["network.probe"]
  });

  const { response, value } = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "agent.task",
    requested_by: "service-monitor",
    source_host: "mini",
    payload: { prompt: "check the service" }
  });

  assert.equal(response.status, 201);
  assert.equal(value.job.target_agent, "claude@mini");
  assert.equal(value.job.required_capability, "agent.task");

  const incompatibleTarget = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "network.probe",
    requested_by: "service-monitor",
    target_agent: "claude@mini",
    payload: { checks: [{ type: "dns", name: "localhost" }] }
  });
  assert.equal(incompatibleTarget.response.status, 409);

  const workflowOnClaude = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "agent.task",
    requested_by: "service-monitor",
    target_agent: "claude@mini",
    payload: { workflow: "review", execution_mode: "read_only", prompt: "inspect" }
  });
  assert.equal(workflowOnClaude.response.status, 409);

  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "codex@mini",
    host_id: "mini",
    kind: "codex",
    capabilities: ["agent.task"]
  });

  const writeWorkflow = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "agent.task",
    requested_by: "service-monitor",
    target_agent: "codex@mini",
    payload: { workflow: "implement", execution_mode: "write", prompt: "edit" }
  });
  assert.equal(writeWorkflow.response.status, 409);

  const bypassedWriteWorkflow = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "agent.task",
    capability: "agent.task",
    requested_by: "service-monitor",
    target_agent: "codex@mini",
    payload: { workflow: "implement", execution_mode: "write", prompt: "edit" }
  });
  assert.equal(bypassedWriteWorkflow.response.status, 409);
});

test("host dispatch skips legacy agent IDs that cannot be addressed", async (t) => {
  const cases = [
    ["truncates to a worker on another host", Buffer.from("outside\0legacy")],
    ["truncates to a missing worker", Buffer.from("missing\0legacy")],
    ["contains invalid UTF-8", Buffer.from([0x80])]
  ];
  for (const [name, legacyId] of cases) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
    t.after(() => app.close());
    const probe = { kind: "probe", capabilities: ["network.probe"] };
    app.store.registerAgent({ id: "healthy", hostId: "source", ...probe });
    app.store.registerAgent({ id: "outside", hostId: "unrelated", ...probe });
    app.store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = 'healthy'").run(new Date(Date.now() - 1000).toISOString());
    const timestamp = new Date().toISOString();
    app.store.db.prepare(`
      INSERT INTO agents (id, host_id, kind, capabilities, last_seen, created_at)
      VALUES (CAST(? AS TEXT), 'source', 'probe', '["network.probe"]', ?, ?)
    `).run(legacyId, timestamp, timestamp);

    const routing = { requested_by: "operator", source_host: "source" };
    const http = await jsonRequest(app, "POST", "/v1/jobs", {
      kind: "network.probe", payload: { checks: [] }, ...routing
    });
    assert.equal(http.response.status, 201);
    assert.equal(http.value.job.target_agent, "healthy");
    const mcp = await jsonRequest(app, "POST", "/mcp", {
      jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "run_probe", arguments: { checks: [], ...routing } }
    });
    assert.equal(mcp.response.status, 200);
    assert.equal(mcp.value.result.structuredContent.target_agent, "healthy");
  });
});

test("host dispatch chooses a compatible Codex worker before rejecting a workflow", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "codex", hostId: "shared", kind: "codex", capabilities: ["agent.task", "agent.task.write"] });
  app.store.registerAgent({ id: "claude", hostId: "shared", kind: "claude", capabilities: ["agent.task", "agent.task.write"] });
  app.store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run(new Date(Date.now() - 1000).toISOString(), "codex");

  for (const payload of [{ workflow: "review" }, { execution_mode: "read_only" }, { execution_mode: "write" }]) {
    const { response, value } = await jsonRequest(app, "POST", "/v1/jobs", {
      kind: "agent.task", requested_by: "operator", source_host: "shared", payload: { prompt: "work", ...payload }
    });
    assert.equal(response.status, 201, JSON.stringify(value));
    assert.equal(value.job.target_agent, "codex");
  }

  const ordinary = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "agent.task", requested_by: "operator", source_host: "shared", payload: { prompt: "plain task" }
  });
  assert.equal(ordinary.value.job.target_agent, "claude");
  const explicit = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "agent.task", requested_by: "operator", target_agent: "claude", payload: { prompt: "work", workflow: "review" }
  });
  assert.equal(explicit.response.status, 409);
  app.store.db.prepare("UPDATE agents SET status = 'offline' WHERE id = ?").run("codex");
  const unavailable = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "agent.task", requested_by: "operator", source_host: "shared", payload: { prompt: "work", workflow: "review" }
  });
  assert.equal(unavailable.response.status, 409);
});

test("probe metadata does not affect worker selection, replay, or claims", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "probe", hostId: "mini", kind: "probe", capabilities: ["network.probe"] });
  const headers = { "x-agent-id": "probe" };

  for (const [id, target] of [["host-probe", { source_host: "mini" }], ["targeted-probe", { target_agent: "probe" }]]) {
    const payload = { checks: [], workflow: "uptime", execution_mode: "read_only" };
    const { response, value } = await jsonRequest(app, "POST", "/v1/jobs", {
      id, kind: "network.probe", requested_by: "operator", payload, ...target
    });
    assert.equal(response.status, 201, JSON.stringify(value));
    assert.equal(value.job.target_agent, "probe");
    assert.equal(value.job.payload.workflow, "uptime");
    assert.equal(value.job.payload.execution_mode, "read_only");

    const pending = await jsonRequest(app, "GET", "/v1/pending?agent_id=probe&ids_only=1&supported_jobs_only=1", undefined, headers);
    assert.equal(pending.response.status, 200);
    assert.ok(pending.value.jobs.some((job) => job.id === id));
    const claimed = await jsonRequest(app, "POST", `/v1/jobs/${id}/claim`, { agent_id: "probe", claim_token_version: 1 }, headers);
    assert.equal(claimed.response.status, 200, JSON.stringify(claimed.value));
    assert.equal(claimed.value.job.status, "running");
  }
});

test("a worker can claim and complete a replayed job with a deeply nested legacy payload", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  t.mock.method(console, "error", () => {});
  app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  app.store.createJob({ id: "legacy", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", requiredCapability: "agent.task" });
  const depth = 6400;
  const leaf = { text: '\\"雪\n', values: [null, false, 42] };
  const context = "[".repeat(depth) + JSON.stringify(leaf) + "]".repeat(depth);
  app.store.db.prepare("UPDATE jobs SET payload = ? WHERE id = ?")
    .run(`{"prompt":"inspect","context":${context},"workflow":"review"}`, "legacy");
  const headers = { "x-agent-id": "worker" };

  const pending = await jsonRequest(app, "GET", "/v1/pending?agent_id=worker&ids_only=1&supported_jobs_only=1", undefined, headers);
  assert.equal(pending.response.status, 200);
  assert.deepEqual(pending.value.jobs, [{ id: "legacy" }]);

  const claim = await jsonRequest(app, "POST", "/v1/jobs/legacy/claim", { agent_id: "worker", claim_token_version: 1 }, headers);
  assert.equal(claim.response.status, 200);
  assert.equal(claim.value.job.status, "running");
  const payload = claim.value.job.payload;
  assert.equal(payload.prompt, "inspect");
  assert.equal(payload.workflow, "review");
  let storedLeaf = payload.context;
  for (let level = 0; level < depth; level += 1) {
    assert.ok(Array.isArray(storedLeaf) && storedLeaf.length === 1);
    storedLeaf = storedLeaf[0];
  }
  assert.deepEqual(storedLeaf, leaf);

  const complete = await jsonRequest(app, "POST", "/v1/jobs/legacy/complete", {
    result: { ok: true }, claim_token: claim.value.job.claim_token
  }, headers);
  assert.equal(complete.response.status, 200);
  assert.equal(complete.value.job.status, "completed");
  assert.deepEqual(complete.value.job.result, { ok: true });
});

test("workflow claims check the current agent kind and preserve earlier results", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  const register = async (kind) => {
    const { response } = await jsonRequest(app, "POST", "/v1/agents/register", {
      id: "worker", host_id: "host", kind, capabilities: ["agent.task"]
    });
    assert.equal(response.status, 200);
  };
  const headers = { "x-agent-id": "worker" };
  const claim = (id) => jsonRequest(app, "POST", `/v1/jobs/${id}/claim`, {
    agent_id: "worker", claim_token_version: 1
  }, headers);

  await register("codex");
  for (const id of ["running", "queued"]) {
    const { response } = await jsonRequest(app, "POST", "/v1/jobs", {
      id, kind: "agent.task", requested_by: "operator", target_agent: "worker",
      payload: { workflow: "review", prompt: "inspect" }
    });
    assert.equal(response.status, 201);
  }
  const earlier = await claim("running");
  assert.equal(earlier.response.status, 200);
  const token = earlier.value.job.claim_token;

  await register("claude");
  for (const id of ["running", "queued"]) {
    const rejected = await claim(id);
    assert.equal(rejected.response.status, 403);
    assert.match(rejected.value.error, /require a codex agent/);
  }
  assert.equal(app.store.getJob("queued").status, "queued");
  assert.equal(app.store.getJob("queued").attempts, 0);

  const complete = await jsonRequest(app, "POST", "/v1/jobs/running/complete", {
    result: { ok: true }, claim_token: token
  }, headers);
  assert.equal(complete.response.status, 200);
  assert.equal(complete.value.job.status, "completed");

  await register("codex");
  const resumed = await claim("queued");
  assert.equal(resumed.response.status, 200);
  assert.equal(resumed.value.job.attempts, 1);
});

test("readiness reports the relay is available", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());

  const { response, value } = await jsonRequest(app, "GET", "/readyz");
  assert.equal(response.status, 200);
  assert.deepEqual(value, { ok: true, service: "agent-relay" });
});

test("worker actions require the matching authenticated agent", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "secret" });
  t.after(() => app.close());
  const auth = { authorization: "Bearer secret" };

  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "probe@mini",
    host_id: "mini",
    kind: "probe",
    capabilities: ["network.probe"]
  }, auth);
  const { value: createdMessage } = await jsonRequest(app, "POST", "/v1/messages", {
    sender: "claude@book",
    recipient: "probe@mini",
    payload: { body: "hello" }
  }, auth);

  const missingIdentity = await jsonRequest(
    app,
    "POST",
    `/v1/messages/${encodeURIComponent(createdMessage.message.id)}/deliver`,
    undefined,
    auth
  );
  assert.equal(missingIdentity.response.status, 401);

  const wrongIdentity = await jsonRequest(
    app,
    "POST",
    `/v1/messages/${encodeURIComponent(createdMessage.message.id)}/deliver`,
    undefined,
    { ...auth, "x-agent-id": "claude@book" }
  );
  assert.equal(wrongIdentity.response.status, 403);

  const delivered = await jsonRequest(
    app,
    "POST",
    `/v1/messages/${encodeURIComponent(createdMessage.message.id)}/deliver`,
    undefined,
    { ...auth, "x-agent-id": "probe@mini" }
  );
  assert.equal(delivered.response.status, 200);

  const { value: createdJob } = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "network.probe",
    max_attempts: 2,
    requested_by: "claude@book",
    target_agent: "probe@mini",
    payload: { checks: [{ type: "dns", name: "localhost" }] }
  }, auth);
  const wrongClaim = await jsonRequest(
    app,
    "POST",
    `/v1/jobs/${encodeURIComponent(createdJob.job.id)}/claim`,
    { agent_id: "claude@book" },
    { ...auth, "x-agent-id": "claude@book" }
  );
  assert.equal(wrongClaim.response.status, 403);

  const claimed = await jsonRequest(
    app,
    "POST",
    `/v1/jobs/${encodeURIComponent(createdJob.job.id)}/claim`,
    { agent_id: "probe@mini" },
    { ...auth, "x-agent-id": "probe@mini" }
  );
  assert.equal(claimed.response.status, 200);

  const wrongCompletion = await jsonRequest(
    app,
    "POST",
    `/v1/jobs/${encodeURIComponent(createdJob.job.id)}/complete`,
    { result: { ok: false } },
    { ...auth, "x-agent-id": "claude@book" }
  );
  assert.equal(wrongCompletion.response.status, 403);

  const retried = await jsonRequest(
    app,
    "POST",
    `/v1/jobs/${encodeURIComponent(createdJob.job.id)}/fail`,
    { error: "first attempt failed", claim_token: claimed.value.job.claim_token },
    { ...auth, "x-agent-id": "probe@mini" }
  );
  assert.equal(retried.response.status, 200);
  assert.equal(retried.value.job.status, "queued");
  assert.equal(retried.value.job.attempts, 1);

  const secondClaim = await jsonRequest(
    app,
    "POST",
    `/v1/jobs/${encodeURIComponent(createdJob.job.id)}/claim`,
    { agent_id: "probe@mini" },
    { ...auth, "x-agent-id": "probe@mini" }
  );
  const deadLetter = await jsonRequest(
    app,
    "POST",
    `/v1/jobs/${encodeURIComponent(createdJob.job.id)}/fail`,
    { error: "second attempt failed", claim_token: secondClaim.value.job.claim_token },
    { ...auth, "x-agent-id": "probe@mini" }
  );
  assert.equal(deadLetter.value.job.status, "failed");
  assert.equal(deadLetter.value.job.attempts, 2);
});

test("rejects capability bypasses and malformed JSON bodies", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "probe@mini",
    host_id: "mini",
    kind: "probe",
    capabilities: null
  });

  const bypass = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "network.probe",
    capability: "network.probe",
    requested_by: "service-monitor",
    target_agent: "probe@mini",
    payload: { checks: [] }
  });
  assert.equal(bypass.response.status, 409);

  const invalidRequest = requestFor("POST", "/v1/messages", undefined);
  invalidRequest[Symbol.asyncIterator] = async function* () { yield Buffer.from("not-json"); };
  const invalid = await new Promise((resolve) => app.server.emit("request", invalidRequest, responseFor(resolve)));
  assert.equal(invalid.status, 400);
  assert.match(JSON.parse(invalid.body).error, /valid JSON/);

  const oversizedRequest = requestFor("POST", "/v1/messages", "x", { "content-length": "2000000" });
  const oversized = await new Promise((resolve) => app.server.emit("request", oversizedRequest, responseFor(resolve)));
  assert.equal(oversized.status, 413);
  assert.match(JSON.parse(oversized.body).error, /exceeds/);
});

test("a retry wakes the target worker instead of only the requester", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "probe@mini",
    host_id: "mini",
    kind: "probe",
    capabilities: ["network.probe"]
  });

  const events = [];
  let resolveRetry;
  const retryEvent = new Promise((resolve) => { resolveRetry = resolve; });
  const eventRequest = { ...requestFor("GET", "/v1/events?agent_id=probe%40mini", undefined, { "x-agent-id": "probe@mini" }), on() {} };
  let closeResponse;
  const eventResponse = {
    writeHead() {},
    write(chunk) {
      events.push(String(chunk));
      if (events.length === 2) resolveRetry(events[1]);
    },
    end() { closeResponse?.(); },
    on(event, handler) { if (event === "close") closeResponse = handler; }
  };
  app.server.emit("request", eventRequest, eventResponse);
  await new Promise((resolve) => setImmediate(resolve));

  const { value: created } = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "network.probe",
    requested_by: "service-monitor",
    target_agent: "probe@mini",
    payload: { checks: [] }
  });
  const claimed = await jsonRequest(app, "POST", `/v1/jobs/${created.job.id}/claim`, { agent_id: "probe@mini" }, { "x-agent-id": "probe@mini" });
  const failed = await jsonRequest(app, "POST", `/v1/jobs/${created.job.id}/fail`, { error: "retry me", claim_token: claimed.value.job.claim_token }, { "x-agent-id": "probe@mini" });
  assert.equal(failed.response.status, 200);

  const event = await Promise.race([
    retryEvent,
    new Promise((_, reject) => setTimeout(() => reject(new Error("retry event timed out")), 1000))
  ]);
  assert.match(event, /event: job\.created/);
  assert.match(event, new RegExp(created.job.id));
});

test("HTTP results require the current claim token while legacy claims still work", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host", capabilities: ["network.probe"] });
  const headers = { "x-agent-id": "worker" };
  for (const tokenVersion of [1, undefined]) {
    const { value: { job } } = await jsonRequest(app, "POST", "/v1/jobs", {
      kind: "network.probe", requested_by: "operator", target_agent: "worker", payload: { checks: [] }
    });
    const claim = await jsonRequest(app, "POST", `/v1/jobs/${job.id}/claim`, { agent_id: "worker", claim_token_version: tokenVersion }, headers);
    if (tokenVersion) {
      assert.ok(claim.value.job.claim_token);
      const stale = await jsonRequest(app, "POST", `/v1/jobs/${job.id}/complete`, { result: {} }, headers);
      assert.equal(stale.response.status, 409);
      assert.equal(app.store.getJob(job.id).status, "running");
    } else assert.equal(claim.value.job.claim_token, null);
    const completed = await jsonRequest(app, "POST", `/v1/jobs/${job.id}/complete`, {
      result: { ok: true }, claim_token: claim.value.job.claim_token
    }, headers);
    assert.equal(completed.response.status, 200);
    assert.equal(completed.value.job.status, "completed");
  }
});

test("HTTP claims use the worker registration current at write time", async (t) => {
  const cases = [
    { name: "expires before a first claim", delay: 45_001, error: "agent is offline or lacks the required capability" },
    { name: "expires before a claim retry", delay: 45_001, retry: true, error: "agent is offline or lacks the required capability" },
    { name: "loses its capability", update: { capabilities: [] }, error: "agent is offline or lacks the required capability" },
    { name: "changes worker kind", update: { kind: "claude" }, error: "workflow tasks require a codex agent" },
    { name: "reaches exactly the stale boundary", delay: 45_000 }
  ];
  for (const { name, delay, retry, update, error } of cases) await t.test(name, async (t) => {
    t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-claim-admission-"));
    const dbPath = path.join(root, "relay.db");
    const app = createServer({ dbPath, token: "", previousToken: "" });
    const other = new Store(dbPath);
    t.after(async () => { other.close(); app.close(); await rm(root, { recursive: true, force: true }); });
    const registration = { id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] };
    app.store.registerAgent(registration);
    const job = app.store.createJob({
      kind: "agent.task", requestedBy: "operator", targetAgent: "worker", requiredCapability: "agent.task",
      payload: { prompt: "review", workflow: "review" }
    });
    if (retry) app.store.claimJob(job.id, "worker");

    const reachedWrite = beforeFirstWrite(t, app.store.db, "SET status = 'running'", () => {
      if (delay) t.mock.timers.tick(delay);
      if (update) other.registerAgent({ ...registration, ...update });
    });

    const { response, value } = await jsonRequest(app, "POST", `/v1/jobs/${job.id}/claim`, {
      agent_id: "worker", claim_token_version: 1
    }, { "x-agent-id": "worker" });
    assert.equal(reachedWrite(), true);
    if (error) {
      assert.equal(response.status, 403);
      assert.equal(value.error, error);
      const current = other.getJob(job.id);
      assert.equal(current.status, "queued");
      assert.equal(current.attempts, retry ? 1 : 0);
      assert.equal(current.claim_token, null);
    } else {
      assert.equal(response.status, 200);
      assert.equal(value.job.attempts, 1);
      assert.ok(value.job.claim_token);
    }
  });
});

test("dispatch uses the target registration current at write time", async (t) => {
  const cases = [
    { name: "explicit target expires", delay: 45_001 },
    { name: "explicit target loses its capability", update: { capabilities: [] } },
    { name: "MCP host dispatch falls back after a kind change", update: { kind: "claude" }, mcp: true },
    { name: "another writer creates the stable ID", replay: true }
  ];
  for (const { name, delay, update, mcp, replay } of cases) await t.test(name, async (t) => {
    t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-dispatch-admission-"));
    const dbPath = path.join(root, "relay.db");
    const app = createServer({ dbPath, token: "", previousToken: "" });
    const other = new Store(dbPath);
    t.after(async () => { other.close(); app.close(); await rm(root, { recursive: true, force: true }); });
    const registration = { hostId: "host", kind: "codex", capabilities: ["agent.task"] };
    app.store.registerAgent({ id: "fallback", ...registration });
    t.mock.timers.tick(1);
    app.store.registerAgent({ id: "preferred", ...registration });
    const delivered = [];
    for (const id of ["preferred", "fallback"]) {
      const stream = Object.assign(new EventEmitter(), requestFor("GET", `/v1/events?agent_id=${id}`, undefined, { "x-agent-id": id }));
      const response = Object.assign(new EventEmitter(), {
        writeHead(status) { assert.equal(status, 200); },
        write(frame) {
          if (frame.startsWith("event: job.created\n")) delivered.push([id, other.getJob("stable")?.target_agent]);
          return true;
        },
        end() { this.emit("close"); }
      });
      app.server.emit("request", stream, response);
    }
    let original;
    const reachedWrite = beforeFirstWrite(t, app.store.db, "INSERT INTO jobs", () => {
      if (delay) t.mock.timers.tick(delay);
      if (update) other.registerAgent({ id: "preferred", ...registration, ...update });
      if (replay) original = other.createJob({ id: "stable", kind: "agent.task", requestedBy: "operator", targetAgent: "fallback" });
    });
    const input = {
      id: "stable", kind: "agent.task", requested_by: "operator", payload: { prompt: "work", workflow: "review" },
      ...(mcp ? { source_host: "host" } : { target_agent: "preferred" })
    };
    if (mcp) {
      const { response, value } = await jsonRequest(app, "POST", "/mcp", {
        jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "dispatch_job", arguments: input }
      });
      assert.equal(response.status, 200);
      assert.equal(value.result.isError, undefined);
      assert.equal(JSON.parse(value.result.content[0].text).target_agent, "fallback");
      assert.deepEqual(delivered, [["fallback", "fallback"]]);
    } else {
      const { response, value } = await jsonRequest(app, "POST", "/v1/jobs", input);
      if (replay) {
        assert.equal(response.status, 201);
        assert.deepEqual(value.job, original);
      } else {
        assert.equal(response.status, 409);
        assert.equal(value.error, "target agent does not provide the required capability");
        assert.equal(other.getJob("stable"), null);
      }
      assert.deepEqual(delivered, []);
    }
    assert.equal(reachedWrite(), true);
  });
});

test("dispatch preserves the SQLite error when a full database rolls back automatically", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  const { page_count: pageCount } = app.store.db.prepare("PRAGMA page_count").get();
  app.store.db.exec(`PRAGMA max_page_count = ${pageCount}`);
  const input = {
    id: "space-retry", kind: "agent.task", requested_by: "operator", target_agent: "worker",
    payload: { prompt: "x".repeat(80_000) }
  };
  const { value } = await jsonRequest(app, "POST", "/mcp", {
    jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "dispatch_job", arguments: input }
  });
  assert.equal(value.result.isError, true);
  assert.match(value.result.content[0].text, /database or disk is full/);
  assert.equal(app.store.getJob(input.id), null);

  app.store.db.exec(`PRAGMA max_page_count = ${pageCount + 64}`);
  const retry = await jsonRequest(app, "POST", "/v1/jobs", input);
  assert.equal(retry.response.status, 201);
  assert.equal(retry.value.job.id, input.id);
});

test("job requests reject malformed options and workflow permission bypasses", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  const base = { kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "inspect" } };
  for (const extra of [
    { max_attempts: 1.5 }, { max_attempts: "3" }, { max_attempts: 11 }, { target_agent: {} }, { payload: [] },
    { payload: { prompt: "inspect", execution_mode: "surprise" } },
    { payload: { prompt: "inspect", workflow: "implement", execution_mode: "default" } },
    { payload: { prompt: "inspect", workflow: "toString" } },
    { payload: { prompt: "inspect", task_timeout_ms: 0 } }
  ]) {
    const result = await jsonRequest(app, "POST", "/v1/jobs", { ...base, ...extra });
    assert.equal(result.response.status, 400, JSON.stringify(extra));
  }
  const implementation = await jsonRequest(app, "POST", "/v1/jobs", {
    ...base, capability: "agent.task", payload: { prompt: "edit", workflow: "implement" }
  });
  assert.equal(implementation.response.status, 409);
  assert.equal(app.store.db.prepare("SELECT count(*) AS count FROM jobs").get().count, 0);
});

test("SSE tolerates ordinary backpressure and disconnects only an excessive queue", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  const request = Object.assign(new EventEmitter(), requestFor("GET", "/v1/events?agent_id=worker", undefined, { "x-agent-id": "worker" }));
  const response = new EventEmitter();
  const chunks = [];
  Object.assign(response, {
    writableLength: 0, destroyed: false,
    writeHead() {},
    write(chunk) { chunks.push(chunk); this.writableLength += Buffer.byteLength(chunk); return false; },
    destroy() { this.destroyed = true; this.emit("close"); },
    end() { this.emit("close"); }
  });
  app.server.emit("request", request, response);
  await jsonRequest(app, "POST", "/v1/messages", { sender: "operator", recipient: "worker", payload: { body: "x".repeat(128_000) } });
  assert.equal(response.destroyed, false);
  assert.equal(chunks.length, 2);
  response.writableLength = 2_097_152;
  await jsonRequest(app, "POST", "/v1/messages", { sender: "operator", recipient: "worker", payload: { body: "more" } });
  assert.equal(response.destroyed, true);
  assert.equal(chunks.length, 2);
});

test("full SSE events keep deeply nested legacy job data", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
  app.store.createJob({ id: "legacy-event", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const claim = app.store.claimJob("legacy-event", "worker");
  const depth = 6_400;
  const context = `${"[".repeat(depth)}"client context"${"]".repeat(depth)}`;
  app.store.db.prepare("UPDATE jobs SET payload = ? WHERE id = ?").run(`{"prompt":"inspect","context":${context}}`, claim.id);

  const request = Object.assign(new EventEmitter(), requestFor("GET", "/v1/events?agent_id=worker", undefined, { "x-agent-id": "worker" }));
  const chunks = [];
  const response = Object.assign(new EventEmitter(), {
    writeHead() {},
    write(chunk) { chunks.push(chunk); return true; },
    end() { this.emit("close"); }
  });
  app.server.emit("request", request, response);

  const terminal = await jsonRequest(app, "POST", `/v1/jobs/${claim.id}/complete`, {
    result: { ok: true }, claim_token: claim.claim_token
  }, { "x-agent-id": "worker" });

  assert.equal(chunks.length, 2);
  assert.match(chunks[1], /^event: job\.completed\n/);
  assert.equal(terminal.response.status, 200);
  const event = JSON.parse(chunks[1].split("\n")[1].slice("data: ".length));
  assert.equal(event.id, claim.id);
  let nested = event.payload.context;
  for (let level = 0; level < depth; level += 1) nested = nested[0];
  assert.equal(nested, "client context");
});
