import test from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { setImmediate as nextTurn } from "node:timers/promises";
import { Store } from "../src/store.js";
import { createMcpHandler } from "../src/mcp.js";
import { createServer } from "../src/server.js";

function requestFor(body, headers = {}) {
  return requestForJson(JSON.stringify(body), headers);
}

function requestForJson(text, headers = {}) {
  return {
    headers,
    async *[Symbol.asyncIterator]() { yield Buffer.from(text); }
  };
}

test("MCP negotiates its supported version and rejects unsupported transport versions", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const handler = createMcpHandler({ store, publish() {} });
  for (const version of ["2025-06-18", "2099-01-01"]) {
    const response = responseFor();
    await handler(requestFor({ jsonrpc: "2.0", id: 1, method: "initialize", params: { protocolVersion: version } }), response);
    assert.equal(JSON.parse(response.body).result.protocolVersion, "2025-06-18");
    assert.equal(response.headers["MCP-Protocol-Version"], "2025-06-18");
  }
  for (const version of ["2099-01-01", "", ["2025-06-18"]]) {
    const response = responseFor();
    await handler(requestFor({ jsonrpc: "2.0", id: 2, method: "tools/call", params: {
      name: "send_message", arguments: { sender: "operator", recipient: "worker", body: "must not be sent" }
    } }, { "mcp-protocol-version": version }), response);
    assert.equal(response.status, 400);
    assert.deepEqual(JSON.parse(response.body).error.data.supported, ["2025-06-18"]);
  }
  assert.equal(store.db.prepare("SELECT count(*) AS count FROM messages").get().count, 0);
  const ping = responseFor();
  await handler(requestFor({ jsonrpc: "2.0", id: 3, method: "ping" }, { "mcp-protocol-version": "2025-06-18" }), ping);
  assert.equal(ping.status, 200);
  assert.deepEqual(JSON.parse(ping.body).result, {});
});

function responseFor() {
  return Object.assign(new EventEmitter(), {
    headers: {},
    setHeader(name, value) { this.headers[name] = value; },
    writeHead(status, headers = {}) { this.status = status; this.headers = { ...this.headers, ...headers }; },
    end(body = "") { this.body = body; }
  });
}

test("MCP exposes tools and routes a message", async () => {
  const store = new Store(":memory:");
  store.registerAgent({ id: "codex@mini", hostId: "mini", kind: "codex" });
  store.registerAgent({ id: "claude@book", hostId: "book", kind: "claude", capabilities: ["agent.task"] });
  const published = [];
  const handler = createMcpHandler({ store, publish: (...args) => published.push(args) });

  const listResponse = responseFor();
  await handler(requestFor({ jsonrpc: "2.0", id: 1, method: "tools/list" }), listResponse);
  const tools = JSON.parse(listResponse.body).result.tools.map((tool) => tool.name);
  assert.ok(tools.includes("register_agent"));
  assert.ok(tools.includes("send_message"));
  assert.ok(tools.includes("run_probe"));

  const messageResponse = responseFor();
  await handler(requestFor({
    jsonrpc: "2.0",
    id: 2,
    method: "tools/call",
    params: { name: "send_message", arguments: { sender: "claude@book", recipient: "codex@mini", body: "hello" } }
  }), messageResponse);
  assert.equal(JSON.parse(messageResponse.body).result.structuredContent.recipient, "codex@mini");
  assert.equal(published[0][0], "codex@mini");

  const jobResponse = responseFor();
  await handler(requestFor({
    jsonrpc: "2.0",
    id: 3,
    method: "tools/call",
    params: {
      name: "dispatch_job",
      arguments: {
        requested_by: "codex@mini",
        kind: "agent.task",
        source_host: "book",
        payload: { prompt: "check the service" }
      }
    }
  }), jobResponse);
  const job = JSON.parse(jobResponse.body).result.structuredContent;
  assert.equal(job.target_agent, "claude@book");
  assert.equal(job.required_capability, "agent.task");
  store.close();
});

test("MCP rejects malformed methods and tool arguments without throwing", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const handler = createMcpHandler({ store, publish() {} });
  for (const method of [123, {}, null]) {
    const response = responseFor();
    await handler(requestFor({ jsonrpc: "2.0", id: 1, method }), response);
    assert.equal(JSON.parse(response.body).error.code, -32600);
  }
  for (const args of [[], "bad", { sender: "worker" }, { sender: "worker", recipient: {}, body: "hi" }]) {
    const response = responseFor();
    await handler(requestFor({ jsonrpc: "2.0", id: 2, method: "tools/call", params: { name: "send_message", arguments: args } }), response);
    assert.equal(JSON.parse(response.body).error.code, -32602);
  }
  assert.equal(store.db.prepare("SELECT count(*) AS count FROM messages").get().count, 0);
});

test("MCP message retries return the original receipt and publish only on creation", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const published = [];
  const handler = createMcpHandler({ store, publish: (...args) => published.push(args) });
  const receipts = [];
  for (const recipient of ["original", "other"]) {
    const response = responseFor();
    await handler(requestFor({ jsonrpc: "2.0", id: 1, method: "tools/call", params: {
      name: "send_message", arguments: { id: "stable", sender: "sender", recipient, body: "hi" }
    } }), response);
    receipts.push(JSON.parse(response.body).result.structuredContent);
  }
  assert.equal(receipts[0].recipient, "original");
  assert.deepEqual(receipts[1], receipts[0]);
  assert.deepEqual(published, [["original", "message.created", receipts[0]]]);
});

test("MCP array and null tool results remain valid text-only results", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const handler = createMcpHandler({ store, publish() {} });
  for (const [name, args, expected] of [
    ["list_agents", {}, []], ["get_inbox", { agent_id: "worker" }, []],
    ["wait_for_message", { agent_id: "worker", timeout_ms: 100 }, null]
  ]) {
    const response = responseFor();
    await handler(requestFor({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }), response);
    const result = JSON.parse(response.body).result;
    assert.equal(Object.hasOwn(result, "structuredContent"), false);
    assert.deepEqual(JSON.parse(result.content[0].text), expected);
  }
});

test("MCP preserves the text and structured forms of a deeply nested legacy job", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  store.createJob({ id: "legacy", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const depth = 6_400;
  const context = `${"[".repeat(depth)}"client context"${"]".repeat(depth)}`;
  store.db.prepare("UPDATE jobs SET payload = ? WHERE id = ?").run(`{"prompt":"inspect","context":${context}}`, "legacy");
  const handler = createMcpHandler({ store, publish() {} });
  const response = responseFor();

  await handler(requestFor({
    jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "get_job", arguments: { job_id: "legacy" } }
  }), response);

  assert.equal(response.status, 200);
  const { result } = JSON.parse(response.body);
  assert.equal(result.isError, undefined, result.content[0].text);
  for (const job of [result.structuredContent, JSON.parse(result.content[0].text)]) {
    assert.equal(job.id, "legacy");
    let nested = job.payload.context;
    for (let level = 0; level < depth; level += 1) nested = nested[0];
    assert.equal(nested, "client context");
  }
});

test("MCP returns a message that arrives during the last polling interval", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const { promise: polled, resolve: markPolled } = Promise.withResolvers();
  const read = store.getPendingMessages.bind(store);
  t.mock.method(store, "getPendingMessages", (...args) => {
    const messages = read(...args);
    markPolled();
    return messages;
  });
  const handler = createMcpHandler({ store, publish() {} });
  const request = requestFor({ jsonrpc: "2.0", id: 1, method: "tools/call", params: {
    name: "wait_for_message", arguments: { agent_id: "worker", timeout_ms: 100 }
  } });
  const response = responseFor();
  const handled = handler(request, response);
  await polled;
  const message = store.createMessage({ sender: "operator", recipient: "worker", payload: { body: "arrived" } });
  await handled;
  assert.deepEqual(JSON.parse(response.body).result.structuredContent, message);
});

test("MCP wait replays delivered messages until acknowledgement", async (t) => {
  t.mock.timers.enable({ apis: ["Date"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
  t.after(() => app.close());
  const [handleRequest] = app.server.listeners("request");
  const post = async (url, body, headers) => {
    const response = responseFor();
    await handleRequest({ ...requestFor(body, headers), method: "POST", url }, response);
    assert.ok(response.status === 200 || response.status === 201);
    return JSON.parse(response.body);
  };
  const create = async (id) => {
    const { message } = await post("/v1/messages", { id, sender: "operator", recipient: "worker", body: id });
    return message;
  };
  const call = async (name, args) => {
    const { result } = await post("/mcp", { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } });
    assert.equal(result.isError, undefined, result.content[0].text);
    return result.structuredContent;
  };
  const wait = () => call("wait_for_message", { agent_id: "worker", timeout_ms: 100 });

  const acknowledged = await create("older-acknowledged");
  await call("ack_message", { message_id: acknowledged.id });
  await create("delivered");
  const { message: delivered } = await post("/v1/messages/delivered/deliver", {}, { "x-agent-id": "worker" });
  assert.equal(delivered.status, "delivered");
  const queued = await create("later-queued");
  assert.equal(queued.created_at, delivered.created_at);

  assert.deepEqual(await wait(), delivered);
  assert.equal((await call("ack_message", { message_id: delivered.id })).status, "acknowledged");
  assert.deepEqual(await wait(), queued);
});

test("MCP stops polling when the client disconnects", async (t) => {
  const lockError = Object.assign(new Error("database is locked"), { code: "ERR_SQLITE_ERROR", errcode: 5 });
  for (const [name, args, storeMethod, pending] of [
    ["wait_for_job", { job_id: "job" }, "getJob", { status: "queued" }],
    ["wait_for_message", { agent_id: "worker" }, "getPendingMessages", []],
    ["wait_for_job", { job_id: "job" }, "getJob", lockError]
  ]) {
    await t.test(pending === lockError ? `${name} during a lock` : name, { timeout: 1500 }, async () => {
      const response = responseFor();
      let markPolled;
      const polled = new Promise((resolve) => { markPolled = resolve; });
      let reads = 0;
      const store = { [storeMethod]() {
        reads += 1;
        markPolled();
        if (pending === lockError) throw lockError;
        return pending;
      } };
      const request = requestFor({ jsonrpc: "2.0", id: 1, method: "tools/call", params: {
        name, arguments: { ...args, timeout_ms: 2000 }
      } });
      const handled = createMcpHandler({ store, publish() {} })(request, response);
      await polled;
      response.destroyed = true;
      response.emit("close");
      await handled;
      assert.equal(reads, 1);
      assert.equal(response.body, undefined);
      assert.equal(response.listenerCount("close"), 0);
    });
  }
});

test("MCP waits retry short SQLite locks without blocking the coordinator", async (t) => {
  for (const [name, method, args, table] of [
    ["wait_for_job", "getJob", { job_id: "job" }, "jobs"],
    ["wait_for_message", "getPendingMessages", { agent_id: "worker" }, "messages"]
  ]) await t.test(name, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-mcp-wait-"));
    const filename = path.join(root, "relay.db");
    const store = new Store(filename);
    // A rollback-journal exclusive transaction blocks readers on the other connection.
    store.db.exec("PRAGMA journal_mode = DELETE; PRAGMA busy_timeout = 150");
    const job = store.createJob({ id: "job", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
    store.claimJob(job.id, "worker");
    const completed = store.completeJob(job.id, { stdout: "done" });
    const message = store.createMessage({ sender: "operator", recipient: "worker" });
    const writer = new DatabaseSync(filename);
    t.after(async () => { writer.close(); store.close(); await rm(root, { recursive: true, force: true }); });
    writer.exec("BEGIN EXCLUSIVE");

    const firstRead = Promise.withResolvers();
    const read = store[method].bind(store);
    t.mock.method(store, method, (...params) => {
      try { return read(...params); }
      finally { firstRead.resolve(); }
    });
    const waits = [];
    const prepare = store.db.prepare.bind(store.db);
    t.mock.method(store.db, "prepare", (sql) => {
      if (sql.includes(`FROM ${table}`)) waits.push(prepare("PRAGMA busy_timeout").get().timeout);
      return prepare(sql);
    });
    const response = responseFor();
    const waiting = createMcpHandler({ store, publish() {} })(requestFor({
      jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: { ...args, timeout_ms: 1500 } }
    }), response);
    await firstRead.promise;
    assert.equal(prepare("PRAGMA busy_timeout").get().timeout, 150);
    writer.exec("ROLLBACK");
    await waiting;

    const { result } = JSON.parse(response.body);
    assert.equal(result.isError, undefined, result.content[0].text);
    assert.deepEqual(result.structuredContent, method === "getJob" ? completed : message);
    assert.deepEqual(waits, [0, 0]);
    assert.equal(prepare("PRAGMA busy_timeout").get().timeout, 150);
  });
});

test("MCP waits report a lock at the deadline and other SQLite errors immediately", async (t) => {
  for (const [errcode, retries] of [[517, true], [262, true], [1, false]]) await t.test(String(errcode), async (t) => {
    t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: 0 });
    t.mock.method(performance, "now", () => Date.now());
    const failure = Object.assign(new Error("read failed"), { code: "ERR_SQLITE_ERROR", errcode });
    let reads = 0;
    const store = { getJob() { reads += 1; throw failure; } };
    const response = responseFor();
    const waiting = createMcpHandler({ store, publish() {} })(requestFor({
      jsonrpc: "2.0", id: 1, method: "tools/call", params: {
        name: "wait_for_job", arguments: { job_id: "job", timeout_ms: 100 }
      }
    }), response);
    await nextTurn();
    assert.equal(reads, 1);
    if (retries) {
      t.mock.timers.tick(99);
      await nextTurn();
      assert.equal(response.body, undefined);
      t.mock.timers.tick(1);
    }
    await waiting;
    assert.equal(reads, retries ? 2 : 1);
    assert.deepEqual(JSON.parse(response.body).result, { isError: true, content: [{ type: "text", text: "read failed" }] });
  });
});

test("MCP returns an execution error when a valid dispatch has no target", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const response = responseFor();
  await createMcpHandler({ store, publish() {} })(requestFor({ jsonrpc: "2.0", id: 1, method: "tools/call", params: {
    name: "dispatch_job", arguments: { kind: "agent.task", requested_by: "operator", target_agent: "missing", payload: { prompt: "inspect" } }
  } }), response);
  const value = JSON.parse(response.body);
  assert.equal(value.result.isError, true);
  assert.match(value.result.content[0].text, /capability/);
});

test("MCP rejects deep metadata before persistence and counts its request envelope", async (t) => {
  const store = new Store(":memory:");
  t.after(() => store.close());
  const original = store.registerAgent({ id: "existing", hostId: "original", metadata: { keep: true } });
  const register = t.mock.method(store, "registerAgent");
  const published = [];
  const handler = createMcpHandler({ store, publish: (...args) => published.push(args) });
  const registration = (id, depth) => '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"register_agent","arguments":{"agent_id":'
    + JSON.stringify(id) + ',"host_id":"changed","metadata":' + '{"n":'.repeat(depth) + "null" + "}".repeat(depth) + "}}}";

  for (const metadataDepth of [126, 5845]) {
    const response = responseFor();
    await handler(requestForJson(registration("existing", metadataDepth)), response);
    assert.equal(response.status, 400);
    assert.deepEqual(JSON.parse(response.body), {
      jsonrpc: "2.0", id: null,
      error: { code: -32700, message: "request body exceeds 128 levels of nesting" }
    });
    assert.equal(register.mock.callCount(), 0);
    assert.deepEqual(store.getAgent("existing"), original);
    assert.deepEqual(published, []);
  }
  const response = responseFor();
  await handler(requestForJson(registration("boundary", 125)), response);
  assert.equal(response.status, 200);
  const result = JSON.parse(response.body).result;
  assert.equal(result.structuredContent.id, "boundary");
  assert.equal(result.content[0].text, JSON.stringify(result.structuredContent));
  assert.deepEqual(store.getAgent("boundary"), result.structuredContent);
  assert.equal(register.mock.callCount(), 1);
  assert.equal(store.db.prepare("SELECT count(*) AS count FROM agents").get().count, 2);
});

test("MCP text stays compact as stored result depth grows and preserves result shapes", async () => {
  const sizes = new Map();
  for (const depth of [128, 256, 1024]) {
    const metadata = JSON.parse('{"n":'.repeat(depth) + '"line 1\\nline 2 😀"' + "}".repeat(depth));
    const record = { id: "stored", metadata };
    const store = { getJob: () => record, listAgents: () => [record] };
    const handler = createMcpHandler({ store, publish() {} });
    for (const [name, args, expected] of [
      ["get_job", { job_id: "stored" }, record], ["list_agents", {}, [record]]
    ]) {
      const response = responseFor();
      await handler(requestFor({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }), response);
      assert.equal(response.status, 200);
      const result = JSON.parse(response.body).result;
      const compact = JSON.stringify(expected);
      const text = result.content[0].text;
      assert.equal(result.isError, undefined);
      assert.equal(result.content[0].type, "text");
      assert.equal(text.length, compact.length);
      assert.equal(text, compact);
      assert.equal(JSON.stringify(JSON.parse(text)), compact);
      assert.equal(Object.hasOwn(result, "structuredContent"), name === "get_job");
      if (name === "get_job") assert.equal(JSON.stringify(result.structuredContent), compact);
      sizes.set(`${name}:${depth}`, text.length);
    }
  }
  for (const name of ["get_job", "list_agents"]) {
    assert.ok(sizes.get(`${name}:256`) <= 2 * sizes.get(`${name}:128`));
    assert.ok(sizes.get(`${name}:1024`) <= 4 * sizes.get(`${name}:256`));
  }
});
