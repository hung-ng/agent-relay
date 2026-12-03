import test from "node:test";
import assert from "node:assert/strict";
import { EventEmitter } from "node:events";
import { setImmediate as nextTurn } from "node:timers/promises";
import { createServer } from "../src/server.js";
import { Worker } from "../src/worker.js";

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
  return {
    headers: {},
    writeHead(status, headers = {}) {
      this.status = status;
      this.headers = { ...this.headers, ...headers };
    },
    end(body = "") {
      this.body = body;
      resolve(this);
    }
  };
}

async function jsonRequest(app, method, url, body, headers = {}) {
  const response = await new Promise((resolve) => {
    app.server.emit("request", requestFor(method, url, body, headers), responseFor(resolve));
  });
  const value = response.body ? JSON.parse(response.body) : null;
  assert.ok(response.status >= 200 && response.status < 300, JSON.stringify(value));
  return value;
}

function mockTransport(t, app, responseDelay = () => 0, dropRequest = () => false) {
  const requests = [];
  t.mock.method(globalThis, "fetch", (url, options = {}) => {
    const { origin, pathname, search } = new URL(url);
    assert.equal(origin, "http://bus");
    requests.push({ path: pathname, time: Date.now() });
    return new Promise((resolve, reject) => {
      const request = Object.assign(new EventEmitter(), requestFor(
        options.method ?? "GET", pathname + search,
        options.body === undefined ? undefined : JSON.parse(options.body), options.headers
      ));
      let timer;
      let closeStream;
      const cleanup = () => {
        clearTimeout(timer);
        options.signal?.removeEventListener("abort", onAbort);
      };
      const onAbort = () => {
        cleanup();
        closeStream?.(options.signal.reason);
        reject(options.signal.reason);
      };
      if (options.signal?.aborted) return onAbort();
      options.signal?.addEventListener("abort", onAbort, { once: true });
      if (dropRequest(pathname)) return;
      let response;
      if (pathname === "/v1/events") {
        let controller;
        const body = new ReadableStream({
          start(value) { controller = value; },
          cancel() { cleanup(); request.emit("close"); }
        });
        closeStream = (error) => { controller.error(error); request.emit("close"); };
        response = Object.assign(new EventEmitter(), {
          writeHead(status) { resolve({ ok: status === 200, status, body }); },
          write(chunk) { controller.enqueue(Buffer.from(chunk)); return true; },
          end() { cleanup(); controller.close(); request.emit("close"); }
        });
      } else {
        response = responseFor((value) => {
          const finish = () => {
            cleanup();
            resolve({ ok: value.status >= 200 && value.status < 300, status: value.status,
              async json() { return value.body ? JSON.parse(value.body) : null; } });
          };
          const wait = responseDelay(pathname);
          if (wait === Infinity) return;
          if (wait > 0) timer = setTimeout(finish, wait);
          else finish();
        });
      }
      app.server.emit("request", request, response);
    });
  });
  return requests;
}

async function advanceTime(t, milliseconds) {
  for (let elapsed = 0; elapsed < milliseconds; elapsed += 1000) {
    t.mock.timers.tick(Math.min(1000, milliseconds - elapsed));
    await nextTurn();
  }
}

function enableRegistrationTimers(t, start) {
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: start });
  t.mock.method(performance, "now", () => new Date().getTime() - start);
}

test("worker startup retries registration and replays work when the relay recovers", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  enableRegistrationTimers(t, start);
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const registrations = [];
  t.mock.method(globalThis, "fetch", async (url, options) => {
    if (new URL(url).pathname === "/v1/agents/register") {
      registrations.push(Date.now() - start);
      if (registrations.length === 1) return Response.json({ error: "relay starting" }, { status: 503 });
      if (registrations.length === 2) return Response.json({}, { status: 429, headers: { "Retry-After": "3" } });
    }
    return relayFetch(url, options);
  });
  worker.runAgentTask = async ({ prompt }) => ({ stdout: prompt });
  const job = app.store.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "resume" } });

  const starting = worker.start().then(() => "started", (error) => error);
  await nextTurn();
  await advanceTime(t, 999);
  assert.deepEqual(registrations, [0]);
  await advanceTime(t, 1);
  assert.deepEqual(registrations, [0, 1000]);
  await advanceTime(t, 2999);
  assert.deepEqual(registrations, [0, 1000]);
  await advanceTime(t, 1);
  assert.equal(await starting, "started");
  await worker.drainPromise;

  assert.deepEqual(registrations, [0, 1000, 4000]);
  assert.equal(app.store.getJob(job.id).status, "completed");
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 1);
  await advanceTime(t, 15_000);
  assert.equal(requests.filter(({ path }) => path.endsWith("/heartbeat")).length, 1);
});

test("worker startup retries an unconfirmed registration before listening for work", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  enableRegistrationTimers(t, start);
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const unconfirmed = [
    Response.json({}),
    Response.json({ agent: { id: "elsewhere", host_id: "host" } }),
    Response.json({ agent: { id: "worker", host_id: "elsewhere" } }),
    new Response("<html>relay starting</html>")
  ];
  const registrations = [];
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/agents/register") {
      registrations.push(performance.now());
      if (unconfirmed.length > 0) return unconfirmed.shift();
    }
    return relayFetch(url, options);
  });
  worker.runAgentTask = async ({ prompt }) => ({ stdout: prompt });
  const job = app.store.createJob({
    id: "waiting", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "recover" }
  });

  const starting = worker.start();
  starting.catch(() => {});
  await nextTurn();
  await advanceTime(t, 14_999);
  assert.deepEqual(registrations, [0, 1000, 3000, 7000]);
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 0);
  assert.equal(app.store.getAgent("worker"), null);

  await advanceTime(t, 1);
  await starting;
  await worker.drainPromise;
  assert.deepEqual(registrations, [0, 1000, 3000, 7000, 15_000]);
  assert.equal(app.store.getJob(job.id).status, "completed");
});

test("stop interrupts startup registration backoff", { timeout: 2000 }, async (t) => {
  t.mock.timers.enable({ apis: ["setInterval", "setTimeout"] });
  const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host", logger: { error() {} } });
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({}, { status: 503 }));
  const starting = worker.start().then(() => "stopped", (error) => error);
  await nextTurn();

  await worker.stop();
  assert.equal(await starting, "stopped");
  await advanceTime(t, 30_000);
  assert.equal(fetch.mock.callCount(), 1);
});

test("worker startup reports rejected credentials without retrying", async (t) => {
  t.mock.timers.enable({ apis: ["setInterval", "setTimeout"] });
  const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host" });
  t.after(() => worker.stop());
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ error: "unauthorized" }, { status: 401 }));

  await assert.rejects(worker.start(), { status: 401, message: "unauthorized" });
  await advanceTime(t, 30_000);
  assert.equal(fetch.mock.callCount(), 1);
});

test("worker reconnect and heartbeat honor bounded retry delays from registration", async (t) => {
  for (const [retryAfter, delayMs] of [[3, 3000], [600, 300_000]]) {
    await t.test(`Retry-After: ${retryAfter}`, async (t) => {
      const start = Date.UTC(2026, 9, 23);
      enableRegistrationTimers(t, start);
      const app = createServer({ dbPath: ":memory:", token: "" });
      const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host", logger: { error() {} } });
      t.after(async () => { await worker.stop(); app.close(); });
      const requests = mockTransport(t, app);
      const relayFetch = globalThis.fetch;
      const registrations = [];
      let eventConnections = 0;
      t.mock.method(globalThis, "fetch", async (url, options) => {
        const { pathname } = new URL(url);
        if (pathname === "/v1/agents/register") {
          registrations.push(Date.now() - start);
          if (registrations.length === 2) {
            return Response.json({}, { status: 429, headers: { "Retry-After": String(retryAfter) } });
          }
        }
        if (pathname === "/v1/events" && ++eventConnections === 1) {
          app.store.db.exec("DELETE FROM agents");
          return new Response("");
        }
        return relayFetch(url, options);
      });

      await worker.start();
      await nextTurn();
      await advanceTime(t, 1000);
      assert.deepEqual(registrations, [0, 1000]);
      await advanceTime(t, delayMs - 1);
      assert.deepEqual(registrations, [0, 1000]);
      assert.equal(eventConnections, 1);
      assert.equal(app.store.getAgent("worker"), null);
      assert.equal(requests.filter(({ path }) => path.endsWith("/heartbeat")).length, Math.floor((999 + delayMs) / 15_000));
      await advanceTime(t, 1);
      assert.deepEqual(registrations, [0, 1000, 1000 + delayMs]);
      assert.equal(eventConnections, 2);
      assert.equal(app.store.getAgent("worker").status, "online");
    });
  }
});

test("brief successful event responses keep backing off until a stream stays open", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  enableRegistrationTimers(t, start);
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host", logger: { error() {} } });
  t.after(async () => { await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const connections = [];
  let stable;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/events") {
      connections.push(performance.now());
      if (connections.length <= 3) return new Response("");
      if (connections.length === 4) {
        return new Response(new ReadableStream({ start(controller) { stable = controller; } }));
      }
    }
    return relayFetch(url, options);
  });

  await worker.start();
  await nextTurn();
  await advanceTime(t, 1000);
  await advanceTime(t, 1999);
  assert.deepEqual(connections, [0, 1000]);
  await advanceTime(t, 1);
  await advanceTime(t, 3999);
  assert.deepEqual(connections, [0, 1000, 3000]);
  await advanceTime(t, 1);
  assert.deepEqual(connections, [0, 1000, 3000, 7000]);

  await advanceTime(t, 15_000);
  stable.close();
  await nextTurn();
  await advanceTime(t, 999);
  assert.deepEqual(connections, [0, 1000, 3000, 7000]);
  await advanceTime(t, 1);
  assert.deepEqual(connections, [0, 1000, 3000, 7000, 23_000]);
});

test("event reconnect honors Retry-After and releases the failed response before waiting", async (t) => {
  for (const [status, retryAfter, delayMs] of [[429, 3, 3000], [503, 600, 300_000], [403, 3, 1000]]) {
    await t.test(`HTTP ${status} with Retry-After ${retryAfter}`, async (t) => {
      const start = Date.UTC(2026, 9, 23);
      enableRegistrationTimers(t, start);
      const app = createServer({ dbPath: ":memory:", token: "" });
      const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host", logger: { error() {} } });
      t.after(async () => { await worker.stop(); app.close(); });
      const requests = mockTransport(t, app);
      const relayFetch = globalThis.fetch;
      const connections = [];
      let failedBodyCancelled = false;
      t.mock.method(globalThis, "fetch", (url, options) => {
        if (new URL(url).pathname === "/v1/events") {
          connections.push(performance.now());
          if (connections.length === 1) {
            const body = new ReadableStream({ cancel() { failedBodyCancelled = true; } });
            return new Response(body, { status, headers: { "Retry-After": String(retryAfter) } });
          }
        }
        return relayFetch(url, options);
      });

      await worker.start();
      await nextTurn();
      await advanceTime(t, delayMs - 1);
      assert.deepEqual(connections, [0]);
      assert.equal(failedBodyCancelled, true);
      assert.equal(requests.filter(({ path }) => path.endsWith("/heartbeat")).length, Math.floor((delayMs - 1) / 15_000));
      await advanceTime(t, 1);
      assert.deepEqual(connections, [0, delayMs]);
    });
  }
});

test("a worker replays durable jobs when the first event connection is refused", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  enableRegistrationTimers(t, start);
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/events") return new Response(null, { status: 405 });
    return relayFetch(url, options);
  });
  worker.runAgentTask = async ({ prompt }) => ({ stdout: prompt });
  const job = app.store.createJob({
    id: "pending", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "recover" }
  });

  await worker.start();
  await nextTurn();
  await worker.drainPromise;

  assert.equal(app.store.getJob(job.id).status, "completed");
  assert.equal(requests.filter(({ path }) => path === "/v1/pending").length, 1);
  assert.equal(requests.filter(({ path }) => path.endsWith("/heartbeat")).length, 0);
});

test("reconnection refreshes pending work after a pre-connection read finishes", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  enableRegistrationTimers(t, start);
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  let pendingReads = 0;
  const requests = mockTransport(t, app, (route) => route === "/v1/pending" && ++pendingReads === 1 ? 3000 : 0);
  const relayFetch = globalThis.fetch;
  let connections = 0;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/events" && ++connections === 1) return new Response("");
    return relayFetch(url, options);
  });
  worker.runAgentTask = async ({ prompt }) => ({ stdout: prompt });

  await worker.start();
  await nextTurn();
  assert.equal(pendingReads, 1);
  const job = app.store.createJob({
    id: "missed", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "recover" }
  });
  await advanceTime(t, 1000);
  assert.equal(connections, 2);
  assert.equal(pendingReads, 1);
  await advanceTime(t, 2000);
  await worker.drainPromise;

  assert.equal(app.store.getJob(job.id).status, "completed");
  assert.deepEqual(requests.filter(({ path }) => path === "/v1/pending").map(({ time }) => time - start), [0, 3000]);
});

test("incomplete event traffic does not postpone reconnect and pending replay", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  enableRegistrationTimers(t, start);
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const connections = [];
  const cancellations = [];
  let stalled;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/events") {
      connections.push(Date.now() - start);
      if (connections.length === 1) {
        const body = new ReadableStream({
          start(controller) { stalled = controller; },
          cancel() { cancellations.push(Date.now() - start); }
        });
        return new Response(body, { headers: { "content-type": "text/event-stream" } });
      }
    }
    return relayFetch(url, options);
  });
  const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "replayed" }));
  await worker.start();
  await nextTurn();
  const encode = new TextEncoder();
  stalled.enqueue(encode.encode("event: job.created\ndata: "));
  for (let i = 0; i < 4; i += 1) {
    await advanceTime(t, 10_000);
    stalled.enqueue(encode.encode(" "));
    await nextTurn();
  }
  await advanceTime(t, 5_000);
  assert.deepEqual(cancellations, [45_000]);
  assert.deepEqual(connections, [0]);

  const job = app.store.createJob({
    id: "missed", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
  });
  await advanceTime(t, 1_000);
  await worker.drainPromise;
  assert.deepEqual(connections, [0, 46_000]);
  assert.equal(execute.mock.callCount(), 1);
  assert.deepEqual(app.store.getJob(job.id).result, { stdout: "replayed" });
});

test("pending replay honors Retry-After across reconnects and heartbeats", async (t) => {
  for (const [status, retryAfter, deadline, nextPass] of [
    [429, "20", 20_000, 30_000], [503, "600", 300_000, 300_000]
  ]) await t.test(`HTTP ${status}`, async (t) => {
    const start = Date.UTC(2026, 9, 23);
    enableRegistrationTimers(t, start);
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    const requests = mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    const pendingReads = [];
    let connections = 0;
    t.mock.method(globalThis, "fetch", (url, options) => {
      const { pathname } = new URL(url);
      if (pathname === "/v1/events" && ++connections === 1) return new Response(null, { status: 503 });
      if (pathname === "/v1/pending") {
        pendingReads.push(performance.now());
        if (pendingReads.length === 1) return new Response(null, { status, headers: { "Retry-After": retryAfter } });
      }
      return relayFetch(url, options);
    });
    worker.runAgentTask = async ({ prompt }) => ({ stdout: prompt });
    const missed = app.store.createJob({
      id: "missed", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "replay" }
    });

    await worker.start();
    await nextTurn();
    assert.deepEqual(pendingReads, [0]);
    await advanceTime(t, 15_000);
    assert.equal(connections, 2);
    assert.equal(requests.filter(({ path }) => path.endsWith("/heartbeat")).length, 1);
    assert.deepEqual(pendingReads, [0]);

    const { job: live } = await jsonRequest(app, "POST", "/v1/jobs", {
      id: "live", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "live" }
    });
    await nextTurn();
    await worker.drainPromise;
    assert.equal(app.store.getJob(live.id).status, "completed");
    assert.equal(app.store.getJob(missed.id).status, "queued");

    await advanceTime(t, deadline - 15_000 - 1);
    await worker.replayPending();
    assert.deepEqual(pendingReads, [0]);
    await advanceTime(t, nextPass - deadline + 1);
    await worker.drainPromise;
    assert.deepEqual(pendingReads, [0, nextPass]);
    assert.equal(app.store.getJob(missed.id).status, "completed");
  });
});

test("heartbeat registration delays carry over when the event stream disconnects", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  enableRegistrationTimers(t, start);
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host", logger: { error() {} } });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const registrations = [];
  let firstStream;
  t.mock.method(globalThis, "fetch", async (url, options) => {
    const { pathname } = new URL(url);
    if (pathname === "/v1/agents/register") {
      registrations.push(Date.now() - start);
      if (registrations.length === 2) {
        return Response.json({}, { status: 503, headers: { "Retry-After": "3" } });
      }
    }
    if (pathname === "/v1/events" && !firstStream) {
      return new Response(new ReadableStream({ start(controller) { firstStream = controller; } }));
    }
    return relayFetch(url, options);
  });

  await worker.start();
  app.store.db.exec("DELETE FROM agents");
  await assert.rejects(worker.sendHeartbeat(), { status: 503 });
  firstStream.close();
  await nextTurn();

  await advanceTime(t, 2999);
  assert.deepEqual(registrations, [0, 0]);
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 0);
  await advanceTime(t, 1);
  assert.deepEqual(registrations, [0, 0, 3000]);
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 1);
  assert.equal(app.store.getAgent("worker").status, "online");
});

test("ambiguous heartbeat responses leave registration alone and recovery running", async (t) => {
  const cases = [
    ["proxy 404", new Response("<h1>Not found</h1>", { status: 404 }), { status: 404 }],
    ["route 404", Response.json({ error: "not found" }, { status: 404 }), { status: 404 }],
    ["missing heartbeat receipt", Response.json({}), { code: "EINVALIDJSON" }],
    ["different agent", Response.json({ agent: { id: "other", host_id: "host" } }), { code: "EINVALIDJSON" }],
    ["different host", Response.json({ agent: { id: "worker", host_id: "other" } }), { code: "EINVALIDJSON" }]
  ];
  for (const [name, response, error] of cases) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
    });
    t.after(async () => { await worker.stop(); app.close(); });
    const requests = mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    let replaceHeartbeat = true;
    t.mock.method(globalThis, "fetch", (url, options) => {
      if (new URL(url).pathname === "/v1/agents/worker/heartbeat" && replaceHeartbeat) {
        replaceHeartbeat = false;
        return response;
      }
      return relayFetch(url, options);
    });
    worker.runAgentTask = async ({ prompt }) => ({ stdout: prompt });
    await worker.register();
    const job = app.store.createJob({
      id: "missed", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "recover" }
    });

    await assert.rejects(worker.heartbeat(), error);
    await worker.drainPromise;
    assert.equal(requests.filter(({ path }) => path === "/v1/agents/register").length, 1);
    assert.equal(app.store.getJob(job.id).status, "completed");
    await worker.heartbeat();
  });
});

test("wall-clock changes do not shorten or extend a registration cooldown", async (t) => {
  for (const shift of [-3_600_000, 3_600_000]) {
    await t.test(shift > 0 ? "clock moves forward" : "clock moves backward", async (t) => {
      const start = Date.UTC(2026, 9, 23);
      enableRegistrationTimers(t, start);
      let wallOffset = 0;
      t.mock.method(Date, "now", () => new Date().getTime() + wallOffset);
      const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host" });
      t.after(() => worker.stop());
      const registrations = [];
      t.mock.method(globalThis, "fetch", async () => {
        registrations.push(performance.now());
        if (registrations.length === 1) {
          return Response.json({}, { status: 429, headers: { "Retry-After": "3" } });
        }
        return Response.json({ agent: { id: worker.agentId, host_id: worker.hostId } });
      });

      await assert.rejects(worker.register(), { status: 429 });
      wallOffset = shift;
      const registered = worker.register().then(() => true, () => false);

      await advanceTime(t, 2999);
      assert.deepEqual(registrations, [0]);
      await advanceTime(t, 1);
      assert.deepEqual(registrations, [0, 3000]);
      assert.equal(await registered, true);
    });
  }
});

test("scheduled heartbeats keep a running claim alive during slow reconciliation", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: start });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  let pendingReads = 0;
  const requests = mockTransport(t, app, (route) => {
    if (route === "/v1/pending") return pendingReads++ === 0 ? 0 : 29_000;
    if (route === "/v1/jobs/slow") return 29_000;
    return 0;
  });
  let executions = 0;
  worker.runAgentTask = async (payload, { signal }) => {
    executions += 1;
    await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
    throw new Error("task aborted");
  };
  await advanceTime(t, 5000);
  await worker.start();
  await nextTurn();
  const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
    id: "slow", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "wait" }
  });
  await nextTurn();
  const claim = app.store.getJob(job.id).claim_token;
  assert.ok(claim);

  await advanceTime(t, 190_000);

  assert.equal(app.store.getAgent("worker").status, "online");
  assert.equal(app.store.getJob(job.id).status, "running");
  assert.equal(app.store.getJob(job.id).claim_token, claim);
  assert.equal(app.store.getJob(job.id).attempts, 1);
  assert.equal(executions, 1);
  assert.deepEqual(requests.filter(({ path }) => path.endsWith("/heartbeat")).map(({ time }) => time - start),
    [20_000, 35_000, 50_000, 65_000, 80_000, 95_000, 110_000, 125_000, 140_000, 155_000, 170_000, 185_000]);
  assert.deepEqual(requests.filter(({ path }) => path === "/v1/jobs/slow").map(({ time }) => time - start),
    [20_000, 50_000, 80_000, 110_000, 140_000, 170_000]);
});

test("scheduled pending replay keeps running while an active job status read stalls", { timeout: 3000 }, async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { error() {} }
  });
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  t.after(async () => { release.resolve(); await worker.stop(); app.close(); });
  const requests = mockTransport(t, app, (route) => route === "/v1/jobs/slow" ? Infinity : 0);
  worker.runAgentTask = async ({ prompt }) => {
    if (prompt === "slow") {
      started.resolve();
      await release.promise;
    }
    return { stdout: prompt };
  };

  await worker.start();
  await nextTurn();
  await jsonRequest(app, "POST", "/v1/jobs", {
    id: "slow", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "slow" }
  });
  await started.promise;
  await advanceTime(t, 15_000);
  assert.equal(requests.filter(({ path }) => path === "/v1/jobs/slow").length, 1);
  release.resolve();
  await worker.drainPromise;

  const missed = app.store.createJob({
    id: "missed", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "missed" }
  });
  await advanceTime(t, 15_000);
  await worker.drainPromise;

  assert.equal(app.store.getJob(missed.id).status, "completed");
  assert.equal(requests.filter(({ path }) => path === "/v1/jobs/slow").length, 1);
  assert.equal(requests.filter(({ path }) => path === "/v1/pending").length, 3);
});

test("a heartbeat lost before arrival cannot expire a healthy running claim", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: start });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  let dropped = false;
  const requests = mockTransport(t, app, () => 0, (route) => {
    if (!route.endsWith("/heartbeat") || dropped) return false;
    dropped = true;
    return true;
  });
  let executions = 0;
  worker.runAgentTask = async (_, { signal }) => {
    executions += 1;
    await new Promise(resolve => signal.addEventListener("abort", resolve, { once: true }));
    throw signal.reason;
  };
  await advanceTime(t, 5000);
  await worker.start();
  await nextTurn();
  const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
    id: "slow", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "wait" }
  });
  await nextTurn();
  const claim = app.store.getJob(job.id).claim_token;
  await advanceTime(t, 60_000);
  assert.equal(dropped, true);
  assert.equal(app.store.getAgent("worker").status, "online");
  assert.equal(app.store.getJob(job.id).status, "running");
  assert.equal(app.store.getJob(job.id).claim_token, claim);
  assert.equal(app.store.getJob(job.id).attempts, 1);
  assert.equal(executions, 1);
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 1);
});

test("pending timeouts preserve a healthy event stream and retry missed work", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: start });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const errors = [];
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error(error) { errors.push(String(error)); } }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  let blocked = true;
  const requests = mockTransport(t, app, (route) => route === "/v1/pending" && blocked ? Infinity : 0);
  const dispatch = (id) => jsonRequest(app, "POST", "/v1/jobs", {
    id, kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: id }
  });
  const executions = [];
  let active = 0;
  let maxActive = 0;
  worker.runAgentTask = async ({ prompt }) => {
    active += 1;
    maxActive = Math.max(maxActive, active);
    executions.push(prompt);
    try { await nextTurn(); return { stdout: prompt }; }
    finally { active -= 1; }
  };
  await worker.register();
  await dispatch("missed");
  await worker.start();
  await nextTurn();
  await dispatch("live-1");
  await dispatch("live-2");
  await nextTurn();
  assert.ok(executions.includes("live-1"), "SSE work must start before pending replay times out");

  await advanceTime(t, 130_000);

  assert.deepEqual(executions, ["live-1", "live-2"]);
  assert.equal(maxActive, 1);
  assert.equal(app.store.getJob("live-1").status, "completed");
  assert.equal(app.store.getJob("live-2").status, "completed");
  assert.equal(app.store.getJob("missed").status, "queued");
  assert.equal(app.store.getAgent("worker").status, "online");
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 1);
  assert.deepEqual(requests.filter(({ path }) => path === "/v1/pending").map(({ time }) => time - start),
    [0, 45_000, 90_000]);
  assert.ok(errors.some((error) => error.includes("timed out after 30000ms")));
  assert.ok(errors.every((error) => !error.includes("connection lost")));

  blocked = false;
  await advanceTime(t, 45_000);

  assert.deepEqual(executions, ["live-1", "live-2", "missed"]);
  assert.equal(app.store.getJob("missed").status, "completed");
  assert.equal(app.store.getJob("missed").attempts, 1);
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 1);
});

test("failed job status reads still replay cached replies and pending work", async (t) => {
  const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host" });
  t.after(() => worker.stop());
  const controller = new AbortController();
  const outcome = { claimToken: "cached-claim", attempts: 1 };
  worker.jobControllers.set("running", { controller, claimToken: "active-claim", attempts: 1 });
  worker.jobOutcomes.set("cached-job", outcome);
  worker.messageReplies.set("cached-message", { id: "reply:cached-message" });

  const checkedJobs = [];
  const replayed = [];
  worker.request = async (route) => {
    if (route.startsWith("/v1/pending?")) return { jobs: [{ id: "missed-job" }] };
    checkedJobs.push(route);
    throw Object.assign(new Error("job status unavailable"), { status: 503 });
  };
  worker.handleMessage = async ({ id }) => { replayed.push(id); };
  worker.handleJob = async ({ id }) => { replayed.push(id); };

  const reconciliation = worker.reconcileWork();
  const cacheCleanup = worker.reconcileCachedJobOutcomes();
  const activeCheck = worker.reconcileActiveJobs();
  assert.equal(worker.reconcileActiveJobs(), activeCheck);
  assert.equal(worker.reconcileCachedJobOutcomes(), cacheCleanup);
  await Promise.all([
    assert.rejects(reconciliation, /job status unavailable/),
    assert.rejects(cacheCleanup, /job status unavailable/)
  ]);
  await worker.drainPromise;

  assert.deepEqual(replayed, ["cached-message", "missed-job"]);
  assert.deepEqual(checkedJobs, ["/v1/jobs/running", "/v1/jobs/cached-job"]);
  assert.equal(controller.signal.aborted, false);
  assert.equal(worker.jobOutcomes.get("cached-job"), outcome);
});

test("a malformed pending page preserves its cursor while the other page replays", async (t) => {
  for (const { name, field, items, next } of [
    { name: "a string instead of a message page", field: "messages", items: "maintenance" },
    { name: "an object instead of a job page", field: "jobs", items: { id: "7" } },
    { name: "a numeric job ID", field: "jobs", items: [{ id: 7 }] },
    { name: "a dot ID with a page cursor", field: "jobs", items: [{ id: ".", cursor: "7.18" }] },
    { name: "a dot ID on the last page", field: "jobs", items: [{ id: "." }], next: null },
    { name: "a non-string item cursor", field: "jobs", items: [{ id: "7", cursor: 123 }] },
    { name: "a non-string next cursor", field: "messages", items: [{ id: "pending-message" }], next: 123 }
  ]) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { log() {}, error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    const message = app.store.createMessage({ id: "pending-message", sender: "operator", recipient: "worker", type: "notice" });
    const job = app.store.createJob({
      id: "7", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
    });
    const pending = { messages: [{ id: message.id }], jobs: [{ id: job.id }] };
    const cursors = { messages: "1.3", jobs: "4.6" };
    const requestedCursors = [];
    t.mock.method(globalThis, "fetch", (url, options) => {
      const request = new URL(url);
      if (request.pathname === "/v1/pending") {
        requestedCursors.push(request.searchParams.get(`${field}_after`));
        return Response.json(requestedCursors.length === 1 ? { ...pending, [field]: items, next: { [field]: next } } : pending);
      }
      return relayFetch(url, options);
    });
    const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "ran once" }));
    await worker.register();
    worker.pendingCursors = { ...cursors };
    worker.replayJobsFirst = field === "jobs";

    await assert.rejects(worker.replayPending(), new RegExp(`invalid pending ${field} page`));
    await worker.drainPromise;
    assert.equal(worker.pendingCursors[field], cursors[field]);
    assert.equal(app.store.getMessage(message.id).status, field === "messages" ? "queued" : "acknowledged");
    assert.equal(app.store.getJob(job.id).status, field === "jobs" ? "queued" : "completed");

    await worker.replayPending();
    await worker.drainPromise;
    assert.deepEqual(requestedCursors, [cursors[field], cursors[field]]);
    assert.equal(app.store.getMessage(message.id).status, "acknowledged");
    assert.deepEqual(app.store.getJob(job.id).result, { stdout: "ran once" });
    assert.equal(execute.mock.callCount(), 1);
  });
});

test("legacy pending pages preserve an omitted lane and accept opaque continuations", async (t) => {
  const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host" });
  t.after(() => worker.stop());
  worker.pendingCursors.messages = "saved message cursor";
  const replyId = `reply:${"x".repeat(4096)}`;
  const legacyId = "y".repeat(4200);
  const executed = [];
  const continuations = [];
  worker.handleJob = async ({ id }) => { executed.push(id); };
  worker.handleMessage = async ({ id }) => { executed.push(id); };
  worker.request = async (route) => {
    const url = new URL(route, "http://bus");
    continuations.push(url.searchParams.get("jobs_after"));
    if (continuations.length === 1) return { jobs: [{ id: "first" }], next: { jobs: "opaque next" } };
    if (continuations.length === 2) return { jobs: [{ id: "second" }] };
    return {
      messages: [{ id: "." }, { id: replyId }, { id: legacyId }],
      jobs: [{ id: ".." }, { id: "third" }]
    };
  };

  await worker.replayPending();
  await worker.drainPromise;
  assert.deepEqual(worker.pendingCursors, { messages: "saved message cursor", jobs: "opaque next" });
  await worker.replayPending();
  await worker.drainPromise;
  assert.deepEqual(worker.pendingCursors, { messages: "saved message cursor", jobs: null });
  assert.deepEqual(continuations, [null, "opaque next"]);
  assert.deepEqual(executed, ["first", "second"]);
  await worker.replayPending();
  await worker.drainPromise;
  assert.equal(worker.pendingCursors.messages, null);
  assert.deepEqual(executed, ["first", "second", replyId, legacyId, "third"]);
});

test("a malformed pending response cannot reset either replay cursor", async (t) => {
  const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host" });
  t.after(() => worker.stop());
  const cursors = { messages: "1.10", jobs: "2.10" };
  worker.pendingCursors = { ...cursors };
  for (const response of [[], { messages: [], jobs: [], next: [] }]) {
    worker.request = async () => response;
    await assert.rejects(worker.replayPending(), /invalid pending work response/);
    assert.deepEqual(worker.pendingCursors, cursors);
  }
});

test("job status recovery honors Retry-After without delaying other jobs", async (t) => {
  for (const mode of ["cached result", "missed cancellation", "live cancellation"]) await t.test(mode, async (t) => {
    enableRegistrationTimers(t, Date.UTC(2026, 9, 23));
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({ serverUrl: "http://bus", agentId: "worker", hostId: "host" });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    const attempts = [];
    const cached = mode === "cached result";
    const status = cached ? 503 : 429;
    t.mock.method(globalThis, "fetch", (url, options) => {
      if (new URL(url).pathname === "/v1/jobs/review") {
        attempts.push(performance.now());
        if (attempts.length === 1) return new Response(null, { status, headers: { "Retry-After": "10" } });
      }
      return relayFetch(url, options);
    });
    await worker.register();

    const trackClaim = (id) => {
      app.store.createJob({ id, kind: "network.probe", requestedBy: "operator", targetAgent: worker.agentId });
      const { claim_token: claimToken, attempts } = app.store.claimJob(id, worker.agentId);
      if (cached) {
        worker.jobOutcomes.set(id, { attempts, claimToken, action: "complete", body: { result: { id }, claim_token: claimToken } });
        return;
      }
      const controller = new AbortController();
      worker.jobControllers.set(id, { attempts, claimToken, controller });
      return controller.signal;
    };
    const review = trackClaim("review");
    const other = trackClaim("other");
    if (!cached) app.store.cancelJob("other");
    const reconcile = () => cached ? worker.reconcileCachedJobOutcomes() : worker.reconcileActiveJobs();
    await assert.rejects(reconcile(), { status });
    if (cached) assert.deepEqual(app.store.getJob("other").result, { id: "other" });
    else assert.equal(other.aborted, true);

    if (mode === "missed cancellation") app.store.cancelJob("review");
    await reconcile();
    assert.deepEqual(attempts, [0]);
    t.mock.timers.tick(9_999);
    await reconcile();
    assert.deepEqual(attempts, [0]);
    if (cached) assert.equal(worker.jobOutcomes.has("review"), true);
    else assert.equal(review.aborted, false);

    if (mode === "live cancellation") {
      worker.handleEvent({ event: "job.cancelled", data: app.store.cancelJob("review") });
      assert.equal(review.aborted, true);
    }
    t.mock.timers.tick(1);
    await reconcile();
    assert.deepEqual(attempts, mode === "live cancellation" ? [0] : [0, 10_000]);
    if (cached) {
      assert.deepEqual(app.store.getJob("review").result, { id: "review" });
      assert.equal(worker.jobOutcomes.has("review"), false);
    } else {
      assert.equal(review.aborted, true);
    }
  });
});

test("workers discard results when status polling cancels a claim", { timeout: 3000 }, async (t) => {
  for (const phase of ["execution", "upload"]) await t.test(`during ${phase}`, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    const reachedPhase = Promise.withResolvers();
    const completeRoute = "/v1/jobs/review/complete";
    const requests = mockTransport(t, app, () => 0, (route) => {
      if (phase !== "upload" || route !== completeRoute) return false;
      reachedPhase.resolve();
      return true;
    });
    worker.runAgentTask = async (_payload, { signal }) => {
      if (phase === "execution") {
        await new Promise((resolve) => {
          signal.addEventListener("abort", resolve, { once: true });
          reachedPhase.resolve();
        });
      }
      return { stdout: "result" };
    };
    await worker.register();
    const job = app.store.createJob({ id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
    worker.enqueueWork("job", job);
    await reachedPhase.promise;

    app.store.cancelJob(job.id);
    await worker.reconcileActiveJobs();
    await worker.drainPromise;

    assert.equal(app.store.getJob(job.id).status, "cancelled");
    assert.equal(worker.jobOutcomes.has(job.id), false);
    assert.equal(requests.filter(({ path }) => path === completeRoute).length, phase === "upload" ? 1 : 0);
  });
});

test("a recovery pass replays missed work while new jobs replace the current job", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  const liveIds = ["live-0", "live-1", "live-2"];
  const tasks = liveIds.map(() => ({ started: Promise.withResolvers(), finished: Promise.withResolvers() }));
  t.after(async () => {
    for (const task of tasks) task.finished.resolve();
    await worker.stop();
    app.close();
  });
  const create = (id) => app.store.createJob({
    id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: id }
  });
  create("missed");
  liveIds.forEach(create);
  worker.runAgentTask = async ({ prompt }) => {
    const task = tasks[liveIds.indexOf(prompt)];
    if (task) {
      task.started.resolve();
      await task.finished.promise;
    }
    return { stdout: prompt };
  };
  const requests = mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const statusPaths = liveIds.map((id) => `/v1/jobs/${id}`);
  t.mock.method(globalThis, "fetch", async (url, options) => {
    const current = statusPaths.indexOf(new URL(url).pathname);
    const response = await relayFetch(url, options);
    if (current >= 0 && current + 1 < tasks.length) {
      worker.enqueueWork("job", { id: liveIds[current + 1] });
      tasks[current].finished.resolve();
      await tasks[current + 1].started.promise;
    }
    return response;
  });

  await worker.register();
  worker.enqueueWork("job", { id: liveIds[0] });
  await tasks[0].started.promise;
  await worker.reconcileWork();

  assert.deepEqual(requests.map(({ path }) => path).filter((path) => path === "/v1/pending" || statusPaths.includes(path)),
    [statusPaths[0], "/v1/pending"]);
  for (const task of tasks) task.finished.resolve();
  await worker.drainPromise;
  assert.equal(app.store.getJob("missed").status, "completed");
});

test("an invalid job status response does not interrupt the running attempt", { timeout: 2000 }, async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  const running = Promise.withResolvers();
  const finish = Promise.withResolvers();
  t.after(async () => { finish.resolve(); await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const invalid = [
    null,
    { id: "other", status: "cancelled" },
    { status: "unknown" },
    { attempts: 0 },
    { claim_token: 17 }
  ];
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/jobs/review" && invalid.length > 0) {
      const receipt = invalid.shift();
      return Response.json(receipt === null ? null : { job: { ...app.store.getJob("review"), ...receipt } });
    }
    return relayFetch(url, options);
  });
  const execute = t.mock.method(worker, "runAgentTask", async (_payload, { signal }) => {
    running.resolve(signal);
    await finish.promise;
    return { stdout: "result" };
  });
  await worker.register();
  const job = app.store.createJob({
    id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
  });
  worker.enqueueWork("job", job);
  const signal = await running.promise;
  const count = invalid.length;
  for (let i = 0; i < count; i += 1) {
    const error = await worker.reconcileWork().then(() => null, (error) => error);
    assert.equal(signal.aborted, false);
    assert.match(error?.message ?? "", /job (status|claim token)/);
  }

  await worker.reconcileWork();
  finish.resolve();
  await worker.drainPromise;
  assert.equal(execute.mock.callCount(), 1);
  assert.equal(app.store.getJob(job.id).status, "completed");
});

test("stalled cached outcome reads leave successive recovery passes free to replay work", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app, (route) => route === "/v1/jobs/stalled" ? Infinity : 0);
  const executions = [];
  worker.runAgentTask = async ({ prompt }) => { executions.push(prompt); return { stdout: prompt }; };
  await worker.start();
  await nextTurn();
  worker.jobOutcomes.set("stalled", { claimToken: "first", attempts: 1 });
  worker.jobOutcomes.set("next-cached", { claimToken: "second", attempts: 1 });

  const message = app.store.createMessage({ sender: "operator", recipient: "worker", payload: { body: "done" } });
  app.store.acknowledgeMessage(message.id);
  worker.messageReplies.set(message.id, { id: `reply:${message.id}` });
  const addMissedJob = (id) => app.store.createJob({
    id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: id }
  });

  addMissedJob("first");
  await advanceTime(t, 15_000);
  assert.equal(app.store.getJob("first").status, "completed");
  assert.equal(worker.messageReplies.has(message.id), false);

  addMissedJob("second");
  await advanceTime(t, 15_000);
  assert.equal(app.store.getJob("second").status, "completed");
  assert.deepEqual(executions, ["first", "second"]);
  assert.equal(requests.filter(({ path }) => path.endsWith("/heartbeat")).length, 2);
  assert.equal(requests.filter(({ path }) => path === "/v1/pending").length, 3);
  assert.equal(requests.filter(({ path }) => path === "/v1/jobs/stalled").length, 1);
  assert.equal(requests.filter(({ path }) => path === "/v1/jobs/next-cached").length, 0);
});

test("cached replies leave waiting slots for pending messages and jobs", { timeout: 5000 }, async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  const release = Promise.withResolvers();
  const running = Promise.withResolvers();
  t.after(async () => { release.resolve(); await worker.stop(); app.close(); });
  let stallCachedDelivery = false;
  const requests = mockTransport(t, app, () => 0, (route) => stallCachedDelivery && route === "/v1/messages/cached-0/deliver");
  const relayFetch = globalThis.fetch;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/messages") {
      return Response.json({ error: "reply delivery unavailable" }, { status: 503 });
    }
    return relayFetch(url, options);
  });
  const execute = t.mock.method(worker, "runAgentTask", async ({ prompt }) => {
    if (prompt === "running") {
      running.resolve();
      await release.promise;
    }
    return { stdout: prompt };
  });
  await worker.start();
  await nextTurn();
  const cached = app.store.createMessage({ id: "cached-0", sender: "operator", recipient: "worker", type: "request" });
  await assert.rejects(worker.handleMessage(cached), /reply delivery unavailable/);
  assert.equal(worker.messageReplies.has(cached.id), true);
  stallCachedDelivery = true;
  const runningJob = app.store.createJob({
    id: "running", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "running" }
  });
  worker.enqueueWork("job", runningJob);
  await running.promise;
  for (let index = 1; index < 400; index += 1) {
    worker.messageReplies.set(`cached-${index}`, { id: `reply:cached-${index}` });
  }
  const message = app.store.createMessage({ id: "missed", sender: "operator", recipient: "worker", type: "notice" });
  const job = app.store.createJob({
    id: "missed", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "missed" }
  });

  await advanceTime(t, 15_000);

  assert.deepEqual([...worker.pendingWork.keys()], [`message:${message.id}`, `job:${job.id}`]);
  assert.equal(requests.filter(({ path }) => path === "/v1/messages/cached-0/deliver").length, 2);
  release.resolve();
  await worker.drainPromise;
  assert.equal(app.store.getMessage(message.id).status, "acknowledged");
  assert.equal(app.store.getJob(job.id).status, "completed");
  assert.equal(execute.mock.callCount(), 3);
});

test("scheduled heartbeat POSTs time out before the next interval when responses are slow", async (t) => {
  const start = Date.UTC(2026, 9, 23);
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: start });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app, (route) => route.endsWith("/heartbeat") ? 29_000 : 0);
  await worker.start();
  await nextTurn();

  await advanceTime(t, 80_000);

  assert.deepEqual(requests.filter(({ path }) => path.endsWith("/heartbeat")).map(({ time }) => time - start),
    [15_000, 30_000, 45_000, 60_000, 75_000]);
  assert.equal(app.store.getAgent("worker").status, "online");
  assert.equal(requests.filter(({ path }) => path === "/v1/events").length, 1);
});

test("stop aborts heartbeat, reconciliation, replay, and execution without waiting for their timeouts", { timeout: 2000 }, async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app, (route) =>
    route.endsWith("/heartbeat") || route === "/v1/jobs/slow" || route === "/v1/pending" ? Infinity : 0);
  const executions = [];
  let aborted = false;
  worker.runAgentTask = async ({ prompt }, { signal }) => {
    executions.push(prompt);
    await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
    aborted = signal.aborted;
    throw new Error("task aborted");
  };
  await worker.start();
  await nextTurn();
  for (const id of ["slow", "queued"]) {
    await jsonRequest(app, "POST", "/v1/jobs", {
      id, kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: id }
    });
  }
  await advanceTime(t, 20_000);
  assert.equal(requests.filter(({ path }) => path.endsWith("/heartbeat")).length, 1);
  assert.equal(requests.filter(({ path }) => path === "/v1/jobs/slow").length, 1);
  assert.equal(requests.filter(({ path }) => path === "/v1/pending").length, 1);

  let stopped = false;
  const stopping = worker.stop().then(() => { stopped = true; });
  await nextTurn();
  assert.equal(stopped, true, "shutdown must finish before fake time advances");
  await stopping;

  assert.equal(aborted, true);
  assert.deepEqual(executions, ["slow"]);
  const count = requests.length;
  await advanceTime(t, 60_000);
  assert.equal(requests.length, count);
});

test("worker replays unfinished work after reconnecting", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  t.after(() => app.close());

  const registration = await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "probe@mini", host_id: "mini", kind: "probe", capabilities: ["network.probe"]
  });
  const message = await jsonRequest(app, "POST", "/v1/messages", { sender: "claude@book", recipient: "probe@mini", payload: { body: "hello" } });
  const job = await jsonRequest(app, "POST", "/v1/jobs", {
    kind: "network.probe",
    requested_by: "claude@book",
    target_agent: "probe@mini",
    payload: { source_host: "mini", checks: [{ type: "dns", name: "localhost" }] }
  });
  const pending = await jsonRequest(app, "GET", "/v1/pending?agent_id=probe%40mini", undefined, { "x-agent-id": "probe@mini" });

  const worker = new Worker({
    serverUrl: "http://bus",
    agentId: "probe@mini",
    hostId: "mini",
    kind: "probe",
    logger: { log() {}, error() {} }
  });
  const replayedMessages = [];
  const replayedJobs = [];
  worker.request = async (path) => {
    if (path.startsWith("/v1/agents/")) return registration;
    if (path.startsWith("/v1/pending")) return pending;
    throw new Error(`unexpected request: ${path}`);
  };
  worker.handleMessage = async (value) => replayedMessages.push(value.id);
  worker.handleJob = async (value) => replayedJobs.push(value.id);

  await worker.register();
  await worker.replayPending();
  await worker.drainPromise;

  assert.deepEqual(replayedMessages, [message.message.id]);
  assert.deepEqual(replayedJobs, [job.job.id]);

  const workerHeaders = { "x-agent-id": "probe@mini" };
  await jsonRequest(app, "POST", `/v1/messages/${encodeURIComponent(message.message.id)}/ack`, undefined, workerHeaders);
  const claimed = await jsonRequest(app, "POST", `/v1/jobs/${encodeURIComponent(job.job.id)}/claim`, { agent_id: "probe@mini" }, workerHeaders);
  await jsonRequest(app, "POST", `/v1/jobs/${encodeURIComponent(job.job.id)}/complete`, { result: { ok: true }, claim_token: claimed.job.claim_token }, workerHeaders);
  assert.deepEqual(
    await jsonRequest(app, "GET", "/v1/pending?agent_id=probe%40mini", undefined, { "x-agent-id": "probe@mini" }),
    { messages: [], jobs: [] }
  );
});

test("pending replay reaches work past a full page of records that fail delivery", { timeout: 5000 }, async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname.includes("/blocked-")) return Response.json({ error: "delivery blocked" }, { status: 503 });
    return relayFetch(url, options);
  });
  const execute = t.mock.method(worker, "runAgentTask", async ({ prompt }) => ({ stdout: prompt }));
  for (let index = 0; index < 205; index += 1) {
    const id = `blocked-${index}`;
    app.store.createMessage({ id, sender: "operator", recipient: "worker", type: "notice" });
    app.store.createJob({ id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  }
  const latestMessage = app.store.createMessage({ id: "latest", sender: "operator", recipient: "worker", type: "notice" });
  const latestJob = app.store.createJob({
    id: "latest", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "finish" }
  });

  await worker.register();
  for (let pass = 0; pass < 2; pass += 1) {
    await worker.replayPending();
    await worker.drainPromise;
  }

  assert.equal(app.store.getMessage(latestMessage.id).status, "acknowledged");
  assert.equal(app.store.getJob(latestJob.id).status, "completed");
  assert.equal(execute.mock.callCount(), 1);
  assert.equal(app.store.getMessage("blocked-0").status, "queued");
  assert.equal(app.store.getJob("blocked-0").status, "queued");
});

test("pending replay resumes after the last admitted record when the queue is full", { timeout: 5000 }, async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  const release = Promise.withResolvers();
  t.after(async () => { release.resolve(); await worker.stop(); app.close(); });
  mockTransport(t, app);
  worker.handleMessage = async () => release.promise;
  await worker.register();
  for (let index = 0; index < 202; index += 1) {
    const id = `pending-${index}`;
    app.store.createMessage({ id, sender: "operator", recipient: "worker", type: "notice" });
    app.store.createJob({ id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  }

  worker.enqueueWork("message", { id: "in-flight" });
  await worker.replayPending();
  assert.equal(worker.pendingWork.size, 400);
  const cursorsBeforeFullRead = { ...worker.pendingCursors };
  await worker.replayPending();
  assert.deepEqual(worker.pendingCursors, cursorsBeforeFullRead);
  assert.equal(worker.pendingWork.size, 400);

  for (const key of ["message:pending-200", "job:pending-200", "message:pending-201", "job:pending-201"]) {
    // One queued delivery was attempted and failed, so it is still pending in SQLite.
    assert.ok(worker.takePendingWork());
    await worker.replayPending();
    assert.equal(worker.pendingWork.has(key), true, key);
    assert.equal(worker.pendingWork.size, 400);
  }
  assert.deepEqual(worker.pendingCursors, { messages: null, jobs: null });
});

test("a burst of live jobs stays bounded and its overflow replays from SQLite", { timeout: 5000 }, async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  t.after(async () => { release.resolve(); await worker.stop(); app.close(); });
  mockTransport(t, app);
  const executions = [];
  worker.runAgentTask = async ({ prompt }) => {
    executions.push(prompt);
    if (prompt === "running") {
      started.resolve();
      await release.promise;
    }
    return { stdout: prompt };
  };
  const submit = (id) => jsonRequest(app, "POST", "/v1/jobs", {
    id, kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: id }
  });

  await worker.start();
  await nextTurn();
  await submit("running");
  await started.promise;
  const missed = app.store.createJob({
    id: "missed", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "missed" }
  });
  const ids = Array.from({ length: 450 }, (_, index) => `burst-${index}`);
  for (const id of ids) await submit(id);
  await nextTurn();

  assert.equal(worker.pendingWork.size, 400);
  assert.equal(app.store.getJob(ids.at(-1)).status, "queued");
  await worker.replayPending();
  assert.equal(worker.pendingWork.size, 400);
  assert.equal(worker.pendingWork.has(`job:${missed.id}`), true);
  release.resolve();
  await worker.drainPromise;
  assert.equal(executions.length, 401);

  await worker.reconcileWork();
  await worker.drainPromise;
  assert.deepEqual(new Set(executions), new Set(["running", "missed", ...ids]));
  assert.equal(executions.length, 452);
  assert.equal(app.store.getJob(missed.id).status, "completed");
  assert.ok(ids.every((id) => app.store.getJob(id).status === "completed"));
});

test("a worker recovers from a reply ID collision and a lost reply receipt", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex",
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  let posts = 0;
  mockTransport(t, app, (route) => route === "/v1/messages" && ++posts === 2 ? Infinity : 0);
  let executions = 0;
  worker.runAgentTask = async () => {
    executions += 1;
    return { stdout: "review result" };
  };
  const collision = app.store.createMessage({ id: "reply:review-42", sender: "operator", recipient: "other" });
  const message = app.store.createMessage({
    id: "review-42", sender: "operator", recipient: "worker", type: "request",
    conversationId: "review", payload: { body: "review this" }
  });

  const completion = worker.handleMessage(message).then(() => null, (error) => error);
  await nextTurn();
  await advanceTime(t, 30_000);
  assert.match((await completion)?.message ?? "", /request timed out/);

  assert.equal(app.store.getMessage(message.id).status, "delivered");
  const [reply] = app.store.getMessages("operator");
  assert.match(reply.id, /^reply-sha256:[a-f0-9]{64}$/);
  assert.equal(reply.payload.body, "review result");
  assert.equal(reply.conversation_id, "review");
  assert.equal(worker.messageReplies.get(message.id).id, reply.id);

  await worker.handleMessage(message);

  assert.equal(app.store.getMessage(message.id).status, "acknowledged");
  assert.deepEqual(app.store.getMessages("operator"), [reply]);
  assert.deepEqual(app.store.getMessage(collision.id), collision);
  assert.equal(executions, 1);
  assert.equal(posts, 2);
  assert.equal(worker.messageReplies.size, 0);
});

test("a worker checks which request owns an existing reply on the same route", async (t) => {
  const cases = [
    { name: "unrelated reply", payload: { body: "old result" }, reuse: false, executions: 1 },
    { name: "reply to a different request", payload: { body: "result", in_reply_to: "another-request" }, reuse: false, executions: 1 },
    { name: "linked reply in another conversation", payload: { body: "result", in_reply_to: "request" },
      conversationId: "other", reuse: false, executions: 1 },
    { name: "linked reply from a prior run", payload: { body: "old result", in_reply_to: "request" }, reuse: true, executions: 0 },
    { name: "matching legacy reply", payload: { body: "result", result: { stdout: "result" } }, reuse: true, executions: 1 }
  ];
  for (const { name, payload, conversationId, reuse, executions } of cases) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", logger: { log() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "result" }));
    const existing = app.store.createMessage({
      id: "reply:request", sender: "worker", recipient: "operator", type: "reply", conversationId, payload
    });
    const request = app.store.createMessage({ id: "request", sender: "operator", recipient: "worker", type: "request", payload: { body: "work" } });

    await worker.handleMessage(request);

    assert.equal(execute.mock.callCount(), executions);
    assert.equal(app.store.getMessage(request.id).status, "acknowledged");
    const replies = app.store.getMessages("operator");
    assert.equal(replies.length, reuse ? 1 : 2);
    assert.deepEqual(app.store.getMessage(existing.id), existing);
    if (!reuse) {
      const alternate = replies.find((reply) => reply.id !== existing.id);
      assert.match(alternate.id, /^reply-sha256:[a-f0-9]{64}$/);
      assert.equal(alternate.payload.in_reply_to, request.id);
      assert.equal(alternate.payload.body, "result");
    }
  });
});

test("a restarted worker acknowledges a durable reply without rerunning the request", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const options = { serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", logger: { log() {} } };
  const worker = new Worker(options);
  const restarted = new Worker(options);
  t.after(async () => { await worker.stop(); await restarted.stop(); app.close(); });
  const requests = mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  const route = "/v1/messages/restart-review";
  let dropAck = true;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (dropAck && new URL(url).pathname === `${route}/ack`) {
      dropAck = false;
      throw new TypeError("connection lost before acknowledgement");
    }
    return relayFetch(url, options);
  });
  t.mock.method(worker, "runAgentTask", async () => ({ stdout: "review result" }));
  const execute = t.mock.method(restarted, "runAgentTask", async () => ({ stdout: "duplicate result" }));
  const collision = app.store.createMessage({ id: "reply:restart-review", sender: "operator", recipient: "other" });
  const request = app.store.createMessage({
    id: "restart-review", sender: "operator", recipient: "worker", type: "request",
    conversationId: "reviews", payload: { body: "review this" }
  });

  await assert.rejects(worker.handleMessage(request), /connection lost before acknowledgement/);
  await worker.stop();
  assert.equal(app.store.getMessage(request.id).status, "delivered");
  const [reply] = app.store.getMessages("operator");
  assert.match(reply.id, /^reply-sha256:[a-f0-9]{64}$/);
  assert.equal(reply.payload.body, "review result");

  await restarted.start();
  await restarted.replayPending();
  await restarted.drainPromise;

  assert.equal(execute.mock.callCount(), 0);
  assert.equal(app.store.getMessage(request.id).status, "acknowledged");
  assert.deepEqual(app.store.getMessages("operator"), [reply]);
  assert.deepEqual(app.store.getMessage(collision.id), collision);
  assert.equal(requests.filter(({ path }) => path === "/v1/messages").length, 2);
});

test("an unconfirmed acknowledgement keeps the reply cached for an older coordinator", async (t) => {
  const cases = [
    ["missing receipt", {}],
    ["different message", { message: { id: "other", recipient: "worker", status: "acknowledged" } }],
    ["different recipient", { message: { id: "review", recipient: "other", status: "acknowledged" } }],
    ["still delivered", { message: { id: "review", recipient: "worker", status: "delivered" } }]
  ];
  for (const [name, receipt] of cases) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", logger: { log() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    let acknowledgements = 0;
    t.mock.method(globalThis, "fetch", (url, options) => {
      const endpoint = new URL(url);
      if (endpoint.pathname === "/v1/messages/review/ack" && ++acknowledgements === 1) return Response.json(receipt);
      endpoint.searchParams.delete("include_reply_status");
      return relayFetch(endpoint, options);
    });
    const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "result" }));
    const message = app.store.createMessage({
      id: "review", sender: "operator", recipient: "worker", type: "request", payload: { body: "work" }
    });

    const error = await worker.handleMessage(message).then(() => null, (error) => error);
    assert.equal(app.store.getMessage(message.id).status, "delivered");
    await worker.reconcileWork();
    await worker.drainPromise;

    assert.equal(execute.mock.callCount(), 1);
    assert.match(error?.message ?? "", /relay did not confirm the message acknowledgement/);
    assert.equal(app.store.getMessage(message.id).status, "acknowledged");
    assert.equal(acknowledgements, 2);
    assert.equal(worker.messageReplies.size, 0);
  });
});

test("a worker can use deeply nested legacy message JSON as the prompt", async (t) => {
  for (const field of ["context", "body"]) await t.test(`nested ${field}`, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", logger: { log() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const message = app.store.createMessage({ sender: "operator", recipient: "worker", type: "request" });
    const depth = 6_400;
    const context = `${"[".repeat(depth)}"client context"${"]".repeat(depth)}`;
    app.store.db.prepare("UPDATE messages SET payload = ? WHERE id = ?").run(`{"${field}":${context}}`, message.id);
    let prompt;
    worker.runAgentTask = async (input) => { prompt = input.prompt; return { stdout: "result" }; };

    await worker.handleMessage(message);

    assert.equal(app.store.getMessage(message.id).status, "acknowledged");
    assert.equal(app.store.getMessages("operator")[0].payload.body, "result");
    if (field === "body" && prompt === "client context") return;
    const decoded = JSON.parse(prompt);
    let nested = field === "body" ? decoded : decoded.context;
    for (let level = 0; level < depth; level += 1) nested = nested[0];
    assert.equal(nested, "client context");
  });
});

test("worker replay skips jobs for capabilities it no longer advertises", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus",
    agentId: "worker",
    hostId: "host",
    kind: "codex",
    capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app);
  const executed = [];
  worker.runAgentTask = async ({ prompt }) => { executed.push(prompt); return { stdout: prompt }; };

  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "worker",
    host_id: "host",
    kind: "codex",
    capabilities: ["agent.task", "retired-capability"]
  });
  const dispatch = (id, capability) => jsonRequest(app, "POST", "/v1/jobs", {
    id, kind: "agent.task", requested_by: "operator", target_agent: "worker",
    capability, payload: { prompt: id }
  });
  for (let i = 0; i < 201; i++) await dispatch(`older-${i}`, "retired-capability");
  app.store.db.exec("UPDATE jobs SET created_at = '2000-01-01T00:00:00.000Z'");
  await dispatch("current", "agent.task");

  await worker.start();
  await nextTurn();
  await worker.drainPromise;

  assert.equal(app.store.getJob("current").status, "completed");
  assert.deepEqual(executed, ["current"]);
  assert.deepEqual(requests.filter(({ path }) => path.endsWith("/claim")).map(({ path }) => path), [
    "/v1/jobs/current/claim"
  ]);
  for (let i = 0; i < 201; i++) {
    const job = app.store.getJob(`older-${i}`);
    assert.equal(job.status, "queued");
    assert.equal(job.attempts, 0);
  }
});

test("worker replay keeps incompatible workflows queued after a kind change", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus",
    agentId: "worker",
    hostId: "host",
    kind: "claude",
    capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  const requests = mockTransport(t, app);
  const executed = [];
  worker.runAgentTask = async ({ prompt }) => { executed.push(prompt); return { stdout: prompt }; };

  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "worker", host_id: "host", kind: "codex", capabilities: ["agent.task"]
  });
  const dispatch = (id, mode) => jsonRequest(app, "POST", "/v1/jobs", {
    id, kind: "agent.task", requested_by: "operator", target_agent: "worker",
    payload: { prompt: id, ...mode }
  });
  for (let i = 0; i < 201; i++) {
    await dispatch(`older-${i}`, i % 2 === 0 ? { workflow: "review" } : { execution_mode: "read_only" });
  }
  app.store.db.exec("UPDATE jobs SET created_at = '2000-01-01T00:00:00.000Z'");
  await dispatch("ordinary");

  await worker.start();
  await nextTurn();
  await worker.drainPromise;

  assert.equal(app.store.getJob("ordinary").status, "completed");
  assert.deepEqual(executed, ["ordinary"]);
  assert.deepEqual(requests.filter(({ path }) => path.endsWith("/claim")).map(({ path }) => path), [
    "/v1/jobs/ordinary/claim"
  ]);
  for (let i = 0; i < 201; i++) {
    const job = app.store.getJob(`older-${i}`);
    assert.equal(job.status, "queued");
    assert.equal(job.attempts, 0);
  }
});

test("a worker resends a lost workflow result after its registration changes kind", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  t.after(async () => { await worker.stop(); app.close(); });
  let deliveries = 0;
  const requests = mockTransport(t, app, () => 0, (route) => route.endsWith("/complete") && deliveries++ === 0);
  let executions = 0;
  worker.runAgentTask = async () => { executions += 1; return { stdout: "result" }; };

  await worker.register();
  const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
    id: "workflow", kind: "agent.task", requested_by: "operator", target_agent: "worker",
    payload: { workflow: "review", prompt: "inspect" }
  });
  const route = `/v1/jobs/${job.id}`;
  const lostResult = assert.rejects(worker.handleJob(job), /request timed out/);
  await nextTurn();
  await advanceTime(t, 30_000);
  await lostResult;
  assert.equal((await jsonRequest(app, "GET", route)).job.status, "running");

  await jsonRequest(app, "POST", "/v1/agents/register", {
    id: "worker", host_id: "host", kind: "claude", capabilities: ["agent.task"]
  });
  await worker.heartbeat();
  await worker.drainPromise;

  const completed = (await jsonRequest(app, "GET", route)).job;
  assert.equal(completed.status, "completed");
  assert.deepEqual(completed.result, { stdout: "result" });
  assert.equal(executions, 1);
  assert.equal(deliveries, 2);
  assert.equal(requests.filter(({ path }) => path === `${route}/claim`).length, 1);
});

test("workers retry legacy jobs that have no target", async (t) => {
  for (const cause of ["retryable failure", "worker went offline"]) await t.test(cause, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { log() {}, error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    const requests = mockTransport(t, app);
    const executions = [];
    worker.runAgentTask = async ({ prompt }) => {
      const { attempts } = app.store.getJob("legacy");
      executions.push(attempts);
      if (attempts === 1) throw new Error("try again");
      return { stdout: prompt };
    };
    const job = app.store.createJob({
      id: "legacy", kind: "agent.task", requestedBy: "operator", requiredCapability: "agent.task", payload: { prompt: "work" }
    });

    if (cause === "worker went offline") {
      await worker.register();
      app.store.claimJob(job.id, worker.agentId);
      app.store.db.prepare("UPDATE agents SET status = 'offline' WHERE id = ?").run(worker.agentId);
      const [requeued] = app.store.refreshStaleJobs();
      assert.equal(requeued.status, "queued");
    }

    await worker.start();
    await nextTurn();
    if (cause === "retryable failure") worker.enqueueWork("job", job);
    await worker.drainPromise;

    const completed = app.store.getJob(job.id);
    assert.equal(completed.status, "completed");
    assert.equal(completed.attempts, 2);
    assert.equal(completed.target_agent, null);
    assert.equal(completed.claimed_by, worker.agentId);
    assert.deepEqual(completed.result, { stdout: "work" });
    assert.deepEqual(executions, cause === "retryable failure" ? [1, 2] : [2]);
    assert.equal(requests.filter(({ path }) => path === "/v1/pending").length, 1);
  });
});

test("a worker can resend a completed result while the next task is running", { timeout: 2000 }, async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  const running = Promise.withResolvers();
  const finish = Promise.withResolvers();
  t.after(async () => { finish.resolve(); await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  let deliveries = 0;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/jobs/first/complete" && ++deliveries === 1) {
      return Response.json({ error: "relay temporarily unavailable" }, { status: 503 });
    }
    return relayFetch(url, options);
  });
  const executions = [];
  worker.runAgentTask = async ({ prompt }) => {
    executions.push(prompt);
    if (prompt === "second") {
      running.resolve();
      await finish.promise;
    }
    return { stdout: prompt };
  };
  await worker.register();
  const [first, second] = ["first", "second"].map((id) => app.store.createJob({
    id, kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: id }
  }));

  await assert.rejects(worker.handleJob(first), /relay temporarily unavailable/);
  worker.enqueueWork("job", second);
  await running.promise;
  await worker.reconcileCachedJobOutcomes();

  assert.equal(app.store.getJob(second.id).status, "running");
  assert.equal(app.store.getJob(first.id).status, "completed");
  assert.deepEqual(app.store.getJob(first.id).result, { stdout: "first" });
  assert.deepEqual(executions, ["first", "second"]);
  assert.equal(deliveries, 2);
  finish.resolve();
  await worker.drainPromise;
  assert.equal(app.store.getJob(second.id).status, "completed");
});

test("a missing result route does not discard an outcome for an active claim", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  t.after(async () => { await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  let deliveries = 0;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/jobs/review/complete") {
      if (++deliveries === 1) return Response.json({ error: "relay temporarily unavailable" }, { status: 503 });
      if (deliveries === 2) return Response.json({ error: "result route not found" }, { status: 404 });
    }
    return relayFetch(url, options);
  });
  const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "result" }));
  await worker.register();
  const job = app.store.createJob({
    id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
  });

  await assert.rejects(worker.handleJob(job), { status: 503 });
  const retryError = await worker.reconcileCachedJobOutcomes().then(() => null, (error) => error);
  await worker.reconcileWork();
  await worker.drainPromise;

  assert.equal(execute.mock.callCount(), 1);
  assert.equal(retryError?.status, 404);
  assert.equal(app.store.getJob(job.id).status, "completed");
  assert.equal(deliveries, 3);
});

test("delivery retries retain the original worker output", async (t) => {
  const cases = [
    { name: "proxy 400 on a result", status: 400 },
    { name: "proxy 422 on a reply", status: 422, reply: true },
    { name: "temporary 413 on a reply", status: 413, reply: true, retryAfter: "0" },
    { name: "interrupted 413 on a result", status: 413, interrupted: true },
    { name: "interrupted 413 on a reply", status: 413, interrupted: true, reply: true },
    { name: "undelivered compact result", status: 413, fallbackFails: true },
    { name: "undelivered compact reply", status: 413, fallbackFails: true, reply: true },
    { name: "proxy 409 during pending replay", status: 409 }
  ];
  for (const { name, status, reply, retryAfter, interrupted, fallbackFails } of cases) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { log() {}, error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    const deliveryRoute = reply ? "/v1/messages" : "/v1/jobs/review/complete";
    const fallbackRoute = reply ? deliveryRoute : "/v1/jobs/review/fail";
    let rejected = false;
    let fallbackFailed = false;
    t.mock.method(globalThis, "fetch", async (url, options) => {
      const { pathname } = new URL(url);
      if (!rejected && pathname === deliveryRoute) {
        rejected = true;
        if (status === 409) await worker.replayPending();
        const body = interrupted ? new ReadableStream({
          start(controller) {
            controller.enqueue(new TextEncoder().encode('{"error":"'));
          },
          pull(controller) {
            controller.error(new TypeError("terminated", { cause: { code: "UND_ERR_SOCKET" } }));
          }
        }) : "proxy rejected delivery";
        return new Response(body, {
          status, headers: retryAfter ? { "Retry-After": retryAfter } : undefined
        });
      }
      if (fallbackFails && !fallbackFailed && pathname === fallbackRoute) {
        fallbackFailed = true;
        return Response.json({ error: "relay temporarily unavailable" }, { status: 503 });
      }
      return relayFetch(url, options);
    });
    let executions = 0;
    worker.runAgentTask = async () => ({ stdout: `result ${++executions}` });
    await worker.register();

    if (reply) {
      const message = app.store.createMessage({
        id: "review", sender: "operator", recipient: "worker", type: "request", payload: { body: "work" }
      });
      await assert.rejects(worker.handleMessage(message), { status: fallbackFails ? 503 : status });
      assert.equal(app.store.getMessage(message.id).status, "delivered");
      await worker.reconcileCachedMessageReplies();
      assert.equal(app.store.getMessage(message.id).status, "acknowledged");
      assert.deepEqual(app.store.getMessage("reply:review").payload.result, { stdout: "result 1" });
    } else {
      const job = app.store.createJob({
        id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
      });
      await assert.rejects(worker.handleJob(job), { status: fallbackFails ? 503 : status });
      assert.equal(app.store.getJob(job.id).status, "running");
      await worker.reconcileCachedJobOutcomes();
      const completed = app.store.getJob(job.id);
      assert.equal(completed.status, "completed");
      assert.equal(completed.attempts, 1);
      assert.deepEqual(completed.result, { stdout: "result 1" });
    }
    assert.equal(executions, 1);
  });
});

test("cached worker output waits for Retry-After while other work runs", async (t) => {
  for (const [type, seconds, delayMs] of [
    ["result", 10, 10_000], ["reply", 600, 300_000], ["acknowledgement", 10, 10_000]
  ]) await t.test(type, async (t) => {
    const start = Date.UTC(2026, 9, 23);
    enableRegistrationTimers(t, start);
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { log() {}, error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    const route = {
      result: "/v1/jobs/review/complete", reply: "/v1/messages", acknowledgement: "/v1/messages/review/ack"
    }[type];
    const attempts = [];
    t.mock.method(globalThis, "fetch", (url, options) => {
      if (new URL(url).pathname === route) {
        attempts.push(Date.now() - start);
        if (attempts.length === 1) {
          return Response.json({ error: "try again later" }, { status: 429, headers: { "Retry-After": String(seconds) } });
        }
      }
      return relayFetch(url, options);
    });
    const executions = [];
    worker.runAgentTask = async ({ prompt }) => { executions.push(prompt); return { stdout: prompt }; };
    await worker.register();

    if (type === "result") {
      const job = app.store.createJob({
        id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "review" }
      });
      await assert.rejects(worker.handleJob(job), { status: 429 });
    } else {
      const message = app.store.createMessage({
        id: "review", sender: "operator", recipient: "worker", type: "request", payload: { body: "review" }
      });
      await assert.rejects(worker.handleMessage(message), { status: 429 });
    }

    const unrelated = app.store.createJob({
      id: "other", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "other" }
    });
    const reconcile = () => type === "result" ? worker.reconcileCachedJobOutcomes() : worker.reconcileCachedMessageReplies();
    await worker.replayPending();
    await worker.drainPromise;
    await reconcile();
    assert.equal(app.store.getJob(unrelated.id).status, "completed");
    assert.deepEqual(attempts, [0]);

    t.mock.timers.tick(delayMs - 1);
    await reconcile();
    assert.deepEqual(attempts, [0]);
    t.mock.timers.tick(1);
    await reconcile();
    assert.deepEqual(attempts, [0, delayMs]);
    assert.deepEqual(executions, ["review", "other"]);
    if (type === "result") {
      assert.deepEqual(app.store.getJob("review").result, { stdout: "review" });
    } else {
      assert.equal(app.store.getMessage("review").status, "acknowledged");
      assert.equal(app.store.getMessage("reply:review").payload.body, "review");
    }
  });
});

test("message replay honors Retry-After without a cached reply", async (t) => {
  for (const { name, action, kind } of [
    { name: "delivery", action: "deliver", kind: "codex" },
    { name: "probe acknowledgment", action: "ack", kind: "probe" },
    { name: "stored reply acknowledgment", action: "ack", kind: "codex" }
  ]) await t.test(name, async (t) => {
    const start = Date.UTC(2026, 9, 23);
    enableRegistrationTimers(t, start);
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind, logger: { log() {}, error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    const attempts = [];
    t.mock.method(globalThis, "fetch", (url, options) => {
      if (new URL(url).pathname === `/v1/messages/review/${action}`) {
        attempts.push(Date.now() - start);
        if (attempts.length === 1) return new Response(null, { status: 429, headers: { "Retry-After": "10" } });
      }
      return relayFetch(url, options);
    });
    const prompts = [];
    worker.runAgentTask = async ({ prompt }) => { prompts.push(prompt); return { stdout: prompt }; };
    await worker.register();
    const message = app.store.createMessage({
      id: "review", sender: "operator", recipient: "worker", type: "request", payload: { body: "review" }
    });
    if (name === "stored reply acknowledgment") {
      app.store.markMessageDeliveredBy(message.id, worker.agentId);
      app.store.createMessage({
        id: "reply:review", sender: worker.agentId, recipient: "operator", type: "reply",
        payload: { body: "previous reply", in_reply_to: message.id }
      });
    }
    await assert.rejects(worker.handleMessage(message), { status: 429 });
    assert.equal(worker.messageReplies.has(message.id), false);

    const unrelated = app.store.createMessage({ id: "notice", sender: "operator", recipient: "worker", type: "reply" });
    const replay = async () => { await worker.replayPending(); await worker.drainPromise; };
    worker.handleEvent({ event: "message.created", data: message });
    await replay();
    assert.equal(app.store.getMessage(unrelated.id).status, "acknowledged");
    assert.deepEqual(attempts, [0]);

    t.mock.timers.tick(9_999);
    await replay();
    assert.deepEqual(attempts, [0]);
    t.mock.timers.tick(1);
    await replay();
    assert.deepEqual(attempts, [0, 10_000]);
    assert.equal(app.store.getMessage(message.id).status, "acknowledged");
    assert.deepEqual(prompts, action === "deliver" ? ["review"] : []);
  });
});

test("deferred results still follow requeues and cancellations", async (t) => {
  for (const action of ["requeue", "cancel"]) await t.test(action, async (t) => {
    enableRegistrationTimers(t, Date.UTC(2026, 9, 23));
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { log() {}, error() {} }
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    let deliveries = 0;
    t.mock.method(globalThis, "fetch", (url, options) => {
      if (new URL(url).pathname.endsWith("/complete") && ++deliveries === 1) {
        return new Response(null, { status: 429, headers: { "Retry-After": "30" } });
      }
      return relayFetch(url, options);
    });
    let executions = 0;
    worker.runAgentTask = async () => ({ stdout: `result ${++executions}` });
    await worker.register();
    const job = app.store.createJob({ id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
    await assert.rejects(worker.handleJob(job), { status: 429 });
    const active = app.store.getJob(job.id);

    if (action === "requeue") {
      app.store.failJobBy(job.id, "retry", worker.agentId, active.claim_token);
      await worker.replayPending();
      await worker.drainPromise;
      assert.equal(app.store.getJob(job.id).attempts, 2);
      assert.deepEqual(app.store.getJob(job.id).result, { stdout: "result 2" });
      assert.equal(deliveries, 2);
    } else {
      app.store.cancelJob(job.id);
      await worker.reconcileCachedJobOutcomes();
      assert.equal(app.store.getJob(job.id).status, "cancelled");
      assert.equal(deliveries, 1);
    }
    assert.equal(worker.jobOutcomes.has(job.id), false);
  });
});

test("worker sends a compact error after the relay rejects nested output", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  mockTransport(t, app);
  const nested = Array.from({ length: 129 }).reduce((value) => ({ nested: value }), null);
  worker.runAgentTask = async () => ({ stdout: "result", nested });
  await worker.register();

  const job = app.store.createJob({ id: "job", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  await worker.handleJob(job);
  const failed = app.store.getJob(job.id);
  assert.equal(failed.status, "failed");
  assert.equal(failed.attempts, 1);
  assert.match(failed.error, /HTTP 400/);

  const message = app.store.createMessage({ id: "review", sender: "operator", recipient: "worker", type: "request" });
  await worker.handleMessage(message);
  assert.equal(app.store.getMessage(message.id).status, "acknowledged");
  assert.match(app.store.getMessage("reply:review").payload.error, /HTTP 400/);
});

test("unconfirmed job routes preserve the result for the same claim", async (t) => {
  const cases = [
    ["status route missing", "", 404, () => new Response("<h1>Not found</h1>", { status: 404 })],
    ["malformed job-missing error", "", 404, () => Response.json({ error: ["job not found"] }, { status: 404 })],
    ["claim route missing", "/claim", 404, () => Response.json({ error: "claim route not found" }, { status: 404 })],
    ["ambiguous claim conflict", "/claim", 409, () => new Response("routing conflict", { status: 409 })],
    ["malformed claim-conflict error", "/claim", 409, () => Response.json({ error: ["job is not available"] }, { status: 409 })]
  ];
  for (const [name, suffix, status, unavailable] of cases) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
    });
    t.after(async () => { await worker.stop(); app.close(); });
    mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    let completions = 0;
    let interrupt = false;
    t.mock.method(globalThis, "fetch", (url, options) => {
      const { pathname } = new URL(url);
      if (pathname === "/v1/jobs/review/complete" && ++completions === 1) {
        return Response.json({ error: "relay temporarily unavailable" }, { status: 503 });
      }
      if (interrupt && pathname === `/v1/jobs/review${suffix}`) {
        interrupt = false;
        return unavailable();
      }
      return relayFetch(url, options);
    });
    let executions = 0;
    worker.runAgentTask = async () => ({ stdout: `result ${++executions}` });
    await worker.register();
    const job = app.store.createJob({
      id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
    });

    await assert.rejects(worker.handleJob(job), { status: 503 });
    const { claim_token: token } = app.store.getJob(job.id);
    interrupt = true;
    const interrupted = suffix ? worker.handleJob(job) : worker.reconcileCachedJobOutcomes();
    const error = await interrupted.catch((error) => error);
    assert.equal(interrupt, false);
    assert.equal(app.store.getJob(job.id).claim_token, token);

    await worker.replayPending();
    await worker.drainPromise;
    const result = app.store.getJob(job.id);
    assert.equal(executions, 1);
    assert.equal(error?.status, status);
    assert.equal(result.attempts, 1);
    assert.equal(result.status, "completed");
    assert.deepEqual(result.result, { stdout: "result 1" });
  });
});

test("the worker stops an active job only after the relay reports it missing", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  const running = Promise.withResolvers();
  const finish = Promise.withResolvers();
  t.after(async () => { finish.resolve(); await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  let missingRoute = true;
  t.mock.method(globalThis, "fetch", (url, options) => {
    if (new URL(url).pathname === "/v1/jobs/review" && missingRoute) {
      missingRoute = false;
      return new Response("<h1>Not found</h1>", { status: 404 });
    }
    return relayFetch(url, options);
  });
  worker.runAgentTask = async (_payload, { signal }) => {
    running.resolve(signal);
    await finish.promise;
    return { stdout: "result" };
  };
  await worker.register();
  const job = app.store.createJob({
    id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
  });
  worker.enqueueWork("job", job);
  const signal = await running.promise;
  const missingRouteError = await worker.reconcileActiveJobs().catch((error) => error);
  assert.equal(signal.aborted, false);
  assert.equal(missingRouteError?.status, 404);

  app.store.db.prepare("DELETE FROM jobs WHERE id = ?").run(job.id);
  worker.jobOutcomes.set("missing", { attempts: 1, claimToken: "lost-claim" });
  await Promise.all([worker.reconcileActiveJobs(), worker.reconcileCachedJobOutcomes()]);
  assert.equal(signal.aborted, true);
  assert.equal(worker.jobOutcomes.has("missing"), false);
  finish.resolve();
  await worker.drainPromise;
});

test("normal replay keeps an outcome when an upgraded coordinator returns a null claim token", async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
  });
  t.after(async () => { await worker.stop(); app.close(); });
  mockTransport(t, app);
  const relayFetch = globalThis.fetch;
  let claims = 0;
  let deliveries = 0;
  t.mock.method(globalThis, "fetch", async (url, options) => {
    const { pathname } = new URL(url);
    if (pathname === "/v1/jobs/review/complete" && ++deliveries === 1) {
      return Response.json({ error: "relay temporarily unavailable" }, { status: 503 });
    }
    const response = await relayFetch(url, options);
    if (pathname !== "/v1/jobs/review/claim" || ++claims !== 1) return response;
    const { job } = await response.json();
    delete job.claim_token;
    return Response.json({ job });
  });
  const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "result" }));
  await worker.register();
  const job = app.store.createJob({
    id: "review", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "work" }
  });
  app.store.claimJob(job.id, worker.agentId, { withToken: false });

  await assert.rejects(worker.handleJob(job), { status: 503 });
  await worker.replayPending();
  await worker.drainPromise;

  assert.equal(execute.mock.callCount(), 1);
  assert.equal(app.store.getJob(job.id).status, "completed");
  assert.equal(app.store.getJob(job.id).attempts, 1);
  assert.equal(claims, 2);
  assert.equal(deliveries, 2);
});

test("a worker keeps its result when a successful HTTP response does not confirm the job outcome", async (t) => {
  const responses = [
    { name: "missing job", receipt: {} },
    { name: "different job", receipt: { job: { id: "other", status: "completed", attempts: 1 } } },
    { name: "different attempt", receipt: { job: { id: "inspect", status: "completed", attempts: 2 } } },
    { name: "different claim", receipt: { job: { id: "inspect", status: "completed", attempts: 1, claim_token: "other" } } },
    { name: "queued with a claim", receipt: { job: { id: "inspect", status: "queued", attempts: 1, claim_token: "other" } } },
    { name: "cancelled under a different claim", receipt: { job: { id: "inspect", status: "cancelled", attempts: 1, claim_token: "other" } } },
    { name: "unfinished job", receipt: { job: { id: "inspect", status: "running", attempts: 1 } } }
  ];
  for (const { name, receipt } of responses) await t.test(name, async (t) => {
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
    });
    t.after(async () => { await worker.stop(); app.close(); });
    const requests = mockTransport(t, app);
    const relayFetch = globalThis.fetch;
    const completePath = "/v1/jobs/inspect/complete";
    let completions = 0;
    t.mock.method(globalThis, "fetch", (url, options) => {
      if (new URL(url).pathname === completePath && ++completions === 1) return Response.json(receipt);
      return relayFetch(url, options);
    });
    const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "result" }));
    await worker.register();
    const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
      id: "inspect", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "inspect" }
    });

    const deliveryError = await worker.handleJob(job).then(() => null, (error) => error);
    assert.equal(app.store.getJob(job.id).status, "running");
    await worker.heartbeat();
    await worker.drainPromise;

    assert.equal(execute.mock.callCount(), 1);
    assert.match(deliveryError?.message ?? "", /relay did not confirm the job outcome/);
    assert.equal(app.store.getJob(job.id).status, "completed");
    assert.deepEqual(app.store.getJob(job.id).result, { stdout: "result" });
    assert.equal(requests.filter(({ path }) => path === completePath).length, 1);
    assert.equal(worker.jobOutcomes.size, 0);
  });
});

test("a worker recovers after a claim response does not confirm its job", async (t) => {
  const cases = [
    ["different job", { id: "other" }],
    ["non-running status", { status: "queued" }],
    ["different worker", { claimed_by: "other-worker" }],
    ["invalid attempt number", { attempts: 0 }],
    ["non-string claim token", { claim_token: 10 }],
    ["claim token containing NUL", { claim_token: "claim\0token" }]
  ];
  for (const [name, invalid] of cases) {
    await t.test(name, async (t) => {
      const app = createServer({ dbPath: ":memory:", token: "" });
      const worker = new Worker({
        serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"]
      });
      t.after(async () => { await worker.stop(); app.close(); });
      mockTransport(t, app);
      const relayFetch = globalThis.fetch;
      let claims = 0;
      t.mock.method(globalThis, "fetch", async (url, options) => {
        const response = await relayFetch(url, options);
        if (new URL(url).pathname !== "/v1/jobs/review/claim" || ++claims !== 1) return response;
        const { job } = await response.json();
        return Response.json({ job: { ...job, ...invalid } });
      });
      const execute = t.mock.method(worker, "runAgentTask", async () => ({ stdout: "result" }));
      await worker.register();
      const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
        id: "review", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "work" }
      });

      const claimError = await worker.handleJob(job).then(() => null, (error) => error);
      assert.equal(execute.mock.callCount(), 0);
      assert.match(claimError?.message ?? "", /job claim/);
      assert.equal(worker.activeJobs.size, 0);
      assert.equal(worker.jobControllers.size, 0);
      assert.equal(app.store.getJob(job.id).status, "running");

      await worker.heartbeat();
      await worker.drainPromise;
      const completed = app.store.getJob(job.id);
      assert.equal(completed.status, "completed");
      assert.equal(completed.attempts, 1);
      assert.equal(execute.mock.callCount(), 1);
      assert.equal(claims, 2);
    });
  }
});

test("resending a cached failure wakes the worker for the next attempt", async (t) => {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: Date.UTC(2026, 9, 23) });
  const app = createServer({ dbPath: ":memory:", token: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  t.after(async () => { await worker.stop(); app.close(); });
  let failures = 0;
  const requests = mockTransport(t, app, () => 0, (route) => route.endsWith("/fail") && failures++ === 0);
  let executions = 0;
  worker.runAgentTask = async () => {
    if (++executions === 1) throw new Error("try again");
    return { stdout: "result" };
  };

  await worker.start();
  await nextTurn();
  const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
    id: "retry", kind: "agent.task", requested_by: "operator", target_agent: "worker",
    payload: { prompt: "work" }
  });
  const route = `/v1/jobs/${job.id}`;
  await nextTurn();
  await advanceTime(t, 30_000);
  await worker.drainPromise;
  assert.equal((await jsonRequest(app, "GET", route)).job.status, "running");

  await worker.reconcileCachedJobOutcomes();
  await nextTurn();
  await worker.drainPromise;

  const completed = (await jsonRequest(app, "GET", route)).job;
  assert.equal(completed.status, "completed");
  assert.equal(completed.attempts, 2);
  assert.deepEqual(requests.map(({ path }) => path).filter((path) => path.startsWith(`${route}/`)), [
    `${route}/claim`, `${route}/fail`, `${route}/fail`, `${route}/claim`, `${route}/complete`
  ]);
});

test("queued events received during a claim preserve the current attempt", async (t) => {
  const cases = [
    { name: "delayed creation", requeue: false, loseResponse: false },
    { name: "requeued attempt", requeue: true, loseResponse: false },
    { name: "lost claim response after requeue", requeue: true, loseResponse: true },
    { name: "lost claim response after creation", requeue: false, loseResponse: true }
  ];
  for (const { name, requeue, loseResponse } of cases) await t.test(name, async (t) => {
    const start = Date.UTC(2026, 9, 23);
    t.mock.timers.enable({ apis: ["Date", "setInterval", "setTimeout"], now: start });
    const app = createServer({ dbPath: ":memory:", token: "" });
    const errors = [];
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { log() {}, error(error) { errors.push(String(error)); } }
    });
    const releaseClaim = Promise.withResolvers();
    const firstClaim = Promise.withResolvers();
    t.after(async () => { releaseClaim.resolve(); await worker.stop(); app.close(); });
    const requests = mockTransport(t, app);
    const route = "/v1/jobs/claim-race";
    let claimResponses = 0;
    const request = worker.request.bind(worker);
    worker.request = async (path, options) => {
      const result = await request(path, options);
      if (path === `${route}/claim` && ++claimResponses === 1) {
        firstClaim.resolve(result.job);
        await releaseClaim.promise;
        if (loseResponse) throw new TypeError("claim response lost");
      }
      return result;
    };
    const executions = [];
    worker.runAgentTask = async ({ prompt }) => {
      const job = app.store.getJob("claim-race");
      executions.push({ attempts: job.attempts, status: job.status });
      return { stdout: prompt };
    };

    await advanceTime(t, 5_000);
    await worker.start();
    await nextTurn();
    const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
      id: "claim-race", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "work" }
    });
    const claimed = await firstClaim.promise;
    assert.equal(claimed.attempts, 1);
    assert.ok(claimed.claim_token);
    if (requeue) {
      app.store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run(new Date(start - 35_001).toISOString(), "worker");
      await advanceTime(t, 10_000);
      assert.equal(app.store.getJob(job.id).status, "queued");
      await worker.sendHeartbeat();
    }

    worker.handleEvent({ event: "job.created", data: job });
    releaseClaim.resolve();
    await worker.drainPromise;

    const attempts = requeue ? 2 : 1;
    const current = app.store.getJob(job.id);
    const jobRequests = requests.filter(({ path }) => path.startsWith(`${route}/`)).map(({ path }) => path);
    const expectedRequests = Array(attempts).fill(`${route}/claim`);
    assert.equal(current.attempts, attempts);
    if (!requeue && loseResponse) {
      assert.deepEqual(executions, []);
      assert.equal(current.status, "running");
    } else {
      assert.deepEqual(executions, [{ attempts, status: "running" }]);
      assert.equal(current.status, "completed");
      expectedRequests.push(`${route}/complete`);
    }
    assert.deepEqual(jobRequests, expectedRequests);
    assert.deepEqual(errors, loseResponse ? ["agent-relay job claim-race: claim response lost"] : []);
  });
});

test("workers recover requeued claims observed during pending replay", async (t) => {
  const cases = [
    { name: "late response", requeue: true },
    { name: "HTTP 500 from the proxy", requeue: true, proxyStatus: 500 },
    { name: "HTTP 502 from the proxy", requeue: true, proxyStatus: 502 },
    { name: "HTTP 503 from the proxy", requeue: true, proxyStatus: 503 },
    { name: "HTTP 503 with Retry-After", requeue: true, proxyStatus: 503, retryAfter: "10" },
    { name: "HTTP 504 from the proxy", requeue: true, proxyStatus: 504 },
    { name: "queued before the first claim reaches the relay", requeue: false }
  ];
  for (const { name, requeue, proxyStatus, retryAfter } of cases) await t.test(name, async (t) => {
    const start = Date.UTC(2026, 9, 23);
    enableRegistrationTimers(t, start);
    const app = createServer({ dbPath: ":memory:", token: "" });
    const worker = new Worker({
      serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
      logger: { log() {}, error() {} }
    });
    const releaseClaim = Promise.withResolvers();
    t.after(async () => { releaseClaim.resolve(); await worker.stop(); app.close(); });
    const route = "/v1/jobs/claim-race";
    const claimRoute = `${route}/claim`;
    let claims = 0;
    mockTransport(t, app, (path) => path === claimRoute && claims === 1 && requeue ? 20_000 : 0);
    const relayFetch = globalThis.fetch;
    t.mock.method(globalThis, "fetch", async (url, options) => {
      if (new URL(url).pathname !== claimRoute || ++claims !== 1) return relayFetch(url, options);
      if (!requeue) await releaseClaim.promise;
      const response = await relayFetch(url, options);
      const headers = retryAfter ? { "Retry-After": retryAfter } : undefined;
      return proxyStatus ? new Response(null, { status: proxyStatus, headers }) : response;
    });
    const executions = [];
    worker.runAgentTask = async ({ prompt }) => {
      const { attempts, status } = app.store.getJob("claim-race");
      if (prompt === "work") executions.push({ attempts, status });
      return { stdout: prompt };
    };

    await advanceTime(t, 5_000);
    await worker.register();
    await jsonRequest(app, "POST", "/v1/jobs", {
      id: "claim-race", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "work" }
    });
    await worker.replayPending();
    await nextTurn();
    if (requeue) {
      assert.equal((await jsonRequest(app, "GET", route)).job.attempts, 1);
      app.store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run(new Date(start - 35_001).toISOString(), "worker");
      await advanceTime(t, 10_000);
    }
    assert.equal((await jsonRequest(app, "GET", route)).job.status, "queued");
    await worker.heartbeat();
    releaseClaim.resolve();
    await advanceTime(t, 10_000);
    await worker.drainPromise;

    if (retryAfter) {
      const other = app.store.createJob({
        id: "other", kind: "agent.task", requestedBy: "operator", targetAgent: "worker", payload: { prompt: "other" }
      });
      worker.handleEvent({ event: "job.queued", data: app.store.getJob("claim-race") });
      await worker.replayPending();
      await worker.drainPromise;
      assert.equal(app.store.getJob(other.id).status, "completed");
      assert.equal(claims, 1);

      await advanceTime(t, Number(retryAfter) * 1000 - 1);
      await worker.replayPending();
      await worker.drainPromise;
      assert.equal(claims, 1);
      await advanceTime(t, 1);
      await worker.replayPending();
      await worker.drainPromise;
    }

    assert.deepEqual(executions, [{ attempts: requeue ? 2 : 1, status: "running" }]);
    assert.equal((await jsonRequest(app, "GET", route)).job.status, "completed");
  });
});

test("pending replay replaces an expired active claim during a stalled status read", { timeout: 5000 }, async (t) => {
  const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
  const worker = new Worker({
    serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
    logger: { log() {}, error() {} }
  });
  const route = "/v1/jobs/expired";
  const claimRoute = `${route}/claim`;
  const requests = mockTransport(t, app, (path) => path === route ? Infinity : 0);
  const releaseClaim = Promise.withResolvers();
  const releaseReplacement = Promise.withResolvers();
  t.after(async () => { releaseClaim.resolve(); releaseReplacement.resolve(); await worker.stop(); app.close(); });
  const replacementClaimed = Promise.withResolvers();
  const originalStarted = Promise.withResolvers();
  const replacementStarted = Promise.withResolvers();
  const request = worker.request.bind(worker);
  let oldPending;
  worker.request = async (path, options) => {
    if (oldPending && path.startsWith("/v1/pending?")) return oldPending;
    const result = await request(path, options);
    if (path === claimRoute && result.job.attempts === 2) {
      replacementClaimed.resolve();
      await releaseClaim.promise;
    }
    return result;
  };
  worker.runAgentTask = async ({ prompt }, { signal }) => {
    if (app.store.getJob("expired").attempts === 1) {
      originalStarted.resolve(signal);
      await new Promise((resolve) => signal.addEventListener("abort", resolve, { once: true }));
      throw signal.reason;
    }
    replacementStarted.resolve(signal);
    await releaseReplacement.promise;
    return { stdout: prompt };
  };

  await worker.register();
  const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
    id: "expired", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "retry" }
  });
  worker.enqueueWork("job", job);
  const original = await originalStarted.promise;
  const statusRead = worker.reconcileActiveJobs();
  statusRead.catch(() => {});
  assert.equal(requests.filter(({ path }) => path === route).length, 1);
  app.store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run("2000-01-01T00:00:00.000Z", "worker");
  assert.deepEqual(app.store.refreshStaleJobs().map(({ status }) => status), ["queued"]);
  await worker.sendHeartbeat();
  const snapshot = await jsonRequest(app, "GET", "/v1/pending?agent_id=worker&ids_only=1&include_job_state=1", undefined,
    { "x-agent-id": "worker" });
  assert.deepEqual(snapshot.jobs, [{ id: job.id, status: "queued", attempts: 1 }]);

  await worker.replayPending();
  assert.equal(original.aborted, true);
  await replacementClaimed.promise;
  oldPending = snapshot;
  await worker.replayPending();
  releaseClaim.resolve();
  const replacement = await replacementStarted.promise;
  await worker.replayPending();
  assert.equal(replacement.aborted, false);
  releaseReplacement.resolve();
  await worker.drainPromise;

  assert.equal(requests.filter(({ path }) => path === claimRoute).length, 2);
  const completed = app.store.getJob(job.id);
  assert.equal(completed.attempts, 2);
  assert.equal(completed.status, "completed");
  assert.deepEqual(completed.result, { stdout: "retry" });
});

test("pending work replays a requeued job while its old result is being retried", async (t) => {
  for (const scenario of [
    "reconciliation sees the requeue",
    "the relay rejects the resend after an ID-only replay",
    "pending replay aborts the resend",
    "a requeue event aborts the resend"
  ]) {
    await t.test(scenario, async (t) => {
      const requeueBeforeRetry = scenario === "reconciliation sees the requeue";
      const legacyPending = scenario === "the relay rejects the resend after an ID-only replay";
      const liveRequeue = scenario === "a requeue event aborts the resend";
      t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: Date.UTC(2026, 9, 23) });
      const app = createServer({ dbPath: ":memory:", token: "" });
      const worker = new Worker({
        serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
        logger: { log() {}, error() {} }
      });
      const releaseMessage = Promise.withResolvers();
      const releaseResend = Promise.withResolvers();
      t.after(async () => { releaseMessage.resolve(); releaseResend.resolve(); await worker.stop(); app.close(); });
      const route = "/v1/jobs/requeued";
      let deliveries = 0;
      const requests = mockTransport(t, app, () => 0, (path) => path === `${route}/complete` && deliveries++ === 0);
      const resendStarted = Promise.withResolvers();
      const request = worker.request.bind(worker);
      worker.request = async (path, options) => {
        if (!requeueBeforeRetry && path === `${route}/complete` && deliveries === 1) {
          resendStarted.resolve();
          await releaseResend.promise;
        }
        const value = await request(path, options);
        if (legacyPending && path.startsWith("/v1/pending?")) {
          return { ...value, jobs: value.jobs.map(({ id }) => ({ id })) };
        }
        return value;
      };
      const messageStarted = Promise.withResolvers();
      let executions = 0;
      worker.runAgentTask = async ({ prompt }) => {
        if (prompt === "hold the work queue") {
          messageStarted.resolve();
          await releaseMessage.promise;
          return { stdout: "reply" };
        }
        return { stdout: `attempt ${++executions}` };
      };

      await worker.register();
      const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
        id: "requeued", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "work" }
      });
      const lostResult = assert.rejects(worker.handleJob(job), /request timed out/);
      await nextTurn();
      await advanceTime(t, 30_000);
      await lostResult;

      const message = app.store.createMessage({
        sender: "operator", recipient: "worker", type: "request", payload: { body: "hold the work queue" }
      });
      worker.enqueueWork("message", message);
      await messageStarted.promise;
      let retry;
      if (!requeueBeforeRetry) {
        retry = worker.reconcileCachedJobOutcomes();
        await resendStarted.promise;
      }
      if (liveRequeue) {
        releaseMessage.resolve();
        await worker.drainPromise;
      }

      app.store.markStale(0);
      const requeued = app.store.requeueStaleJobs();
      assert.deepEqual(requeued.map(({ id }) => id), [job.id]);
      await worker.sendHeartbeat();
      if (liveRequeue) {
        worker.handleEvent({ event: "job.queued", data: requeued[0] });
        assert.equal(worker.pendingWork.has(`job:${job.id}`), true);
      } else {
        if (requeueBeforeRetry) await worker.reconcileCachedJobOutcomes();
        await worker.replayPending();
      }
      releaseResend.resolve();
      await retry;
      releaseMessage.resolve();
      await worker.drainPromise;

      const completed = (await jsonRequest(app, "GET", route)).job;
      assert.equal(completed.status, "completed");
      assert.equal(completed.attempts, 2);
      assert.deepEqual(completed.result, { stdout: "attempt 2" });
      assert.equal(executions, 2);
      assert.equal(deliveries, legacyPending ? 3 : 2);
      assert.equal(requests.filter(({ path }) => path === "/v1/pending").length, liveRequeue ? 0 : 1);
    });
  }
});

test("pending replay preserves a retry while the failure response is in flight", async (t) => {
  const cases = [
    { name: "first submission", resend: false, replay: true },
    { name: "cached failure", resend: true, replay: true },
    { name: "the original hint was consumed by the claim", resend: false, replay: false }
  ];
  for (const { name, resend, replay } of cases) {
    await t.test(name, async (t) => {
      t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: Date.UTC(2026, 9, 23) });
      const app = createServer({ dbPath: ":memory:", token: "" });
      const worker = new Worker({
        serverUrl: "http://bus", agentId: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"],
        logger: { log() {}, error() {} }
      });
      t.after(async () => { await worker.stop(); app.close(); });
      const route = "/v1/jobs/retry";
      let failures = 0;
      const requests = mockTransport(t, app, (path) => path === `${route}/fail` ? 1000 : 0,
        (path) => resend && path === `${route}/fail` && failures++ === 0);
      let executions = 0;
      worker.runAgentTask = async () => {
        if (++executions === 1) throw new Error("try again");
        return { stdout: "result" };
      };

      await worker.register();
      const { job } = await jsonRequest(app, "POST", "/v1/jobs", {
        id: "retry", kind: "agent.task", requested_by: "operator", target_agent: "worker", payload: { prompt: "work" }
      });
      let retry;
      if (resend) {
        const lostFailure = assert.rejects(worker.handleJob(job), /request timed out/);
        await nextTurn();
        await advanceTime(t, 30_000);
        await lostFailure;
        retry = worker.reconcileCachedJobOutcomes();
      } else {
        worker.enqueueWork("job", job);
      }
      await nextTurn();
      assert.equal(app.store.getJob(job.id).status, "queued");
      assert.equal(app.store.getJob(job.id).attempts, 1);
      if (replay) await worker.replayPending();
      await advanceTime(t, 1000);
      await retry;
      await worker.drainPromise;

      const completed = app.store.getJob(job.id);
      if (!replay) {
        assert.equal(completed.status, "queued");
        assert.equal(executions, 1);
        assert.equal(requests.filter(({ path }) => path === `${route}/claim`).length, 1);
        return;
      }
      assert.equal(completed.status, "completed");
      assert.equal(completed.attempts, 2);
      assert.deepEqual(completed.result, { stdout: "result" });
      assert.equal(executions, 2);
      assert.equal(requests.filter(({ path }) => path === "/v1/pending").length, 1);
      assert.equal(requests.filter(({ path }) => path === `${route}/claim`).length, 2);
    });
  }
});
