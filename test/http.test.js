import test from "node:test";
import assert from "node:assert/strict";
import { normalizeRelayBaseUrl, requestJson } from "../src/http.js";

test("relay base URLs preserve local hosts and escaped path delimiters", () => {
  assert.equal(normalizeRelayBaseUrl("http://localhost:8787/"), "http://localhost:8787");
  assert.equal(normalizeRelayBaseUrl("http://[::1]:8787/team%3Fblue%23relay//"), "http://[::1]:8787/team%3Fblue%23relay");
  assert.throws(() => normalizeRelayBaseUrl("/relay"), /must be an HTTP or HTTPS URL/);
  assert.throws(() => normalizeRelayBaseUrl("https://user@example.invalid/relay"), /must not include credentials/);
});

test("requestJson supplies JSON headers and aborts a stalled request", async () => {
  let seen;
  const pendingFetch = (url, options) => {
    seen = { url, options };
    return new Promise((_, reject) => options.signal.addEventListener("abort", () => reject(new Error("aborted")), { once: true }));
  };

  await assert.rejects(
    requestJson("http://relay/v1/jobs", { method: "POST", body: { kind: "test" }, timeoutMs: 10, fetchImpl: pendingFetch }),
    (error) => error.code === "ETIMEDOUT" && /timed out/.test(error.message)
  );
  assert.equal(seen.options.headers["content-type"], "application/json");
  assert.equal(seen.options.body, JSON.stringify({ kind: "test" }));
});

test("requestJson preserves caller cancellation alongside its timeout", async () => {
  const controller = new AbortController();
  const pendingFetch = (url, options) => new Promise((_, reject) => {
    options.signal.addEventListener("abort", () => reject(new Error("caller aborted")), { once: true });
  });
  const pending = requestJson("http://relay/healthz", {
    signal: controller.signal,
    timeoutMs: 1000,
    fetchImpl: pendingFetch
  });
  controller.abort();
  await assert.rejects(pending, /caller aborted/);
});

test("requestJson times out while reading a response body", async () => {
  await assert.rejects(requestJson("http://relay", {
    timeoutMs: 10,
    fetchImpl: async (url, { signal }) => ({
      ok: true, status: 200,
      json: () => new Promise((resolve, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true }))
    })
  }), (error) => error.code === "ETIMEDOUT");
});

test("requestJson rejects malformed success responses and preserves HTTP errors", async () => {
  const json = async () => { throw new SyntaxError("not JSON"); };
  await assert.rejects(requestJson("http://relay", {
    fetchImpl: async () => ({ ok: true, status: 200, json })
  }), (error) => error.code === "EINVALIDJSON");
  await assert.rejects(requestJson("http://relay", {
    fetchImpl: async () => ({ ok: false, status: 502, json })
  }), (error) => error.status === 502);
});

test("requestJson distinguishes an interrupted HTTP error body from an empty one", async (t) => {
  t.mock.method(performance, "now", () => 0);
  const interruption = new TypeError("terminated", { cause: { code: "UND_ERR_SOCKET" } });
  const body = new ReadableStream({ start(controller) { controller.error(interruption); } });
  await assert.rejects(requestJson("http://relay", {
    fetchImpl: async () => new Response(body, { status: 413, headers: { "Retry-After": "2" } })
  }), (error) => {
    assert.equal(error.code, "ERESPONSEBODY");
    assert.equal(error.status, 413);
    assert.equal(error.retryAfterMs, 2000);
    assert.equal(error.cause, interruption);
    return true;
  });

  await assert.rejects(requestJson("http://relay", {
    fetchImpl: async () => new Response(null, { status: 413 })
  }), (error) => error.status === 413 && error.code === undefined && error.message === "request failed: 413");
});

test("requestJson preserves delay seconds and HTTP dates on HTTP errors", async (t) => {
  const now = Date.UTC(2026, 0, 1);
  t.mock.timers.enable({ apis: ["Date"], now });
  t.mock.method(performance, "now", () => 0);
  for (const [header, expected] of [
    ["3", 3000],
    ["Thu, 01 Jan 2026 00:00:03 GMT", 3000],
    ["Thursday, 01-Jan-26 00:00:03 GMT", 3000],
    ["Thu Jan  1 00:00:03 2026", 3000],
    ["Saturday, 01-Jan-50 00:00:00 GMT", Date.UTC(2050, 0, 1) - now],
    ["Friday, 01-Jan-77 00:00:00 GMT", 0],
    ["Thu, 31 Dec 2026 23:59:60 GMT", Date.UTC(2027, 0, 1) - now],
    ["Tue, 31 Feb 2026 00:00:03 GMT", undefined],
    ["2026/03/04 00:00:03", undefined]
  ]) {
    await assert.rejects(requestJson("http://relay/v1/jobs/job", {
      fetchImpl: async () => Response.json({ error: "try again" }, { status: 503, headers: { "Retry-After": header } })
    }), (error) => {
      assert.equal(error.message, "try again");
      assert.equal(error.status, 503);
      assert.equal(error.retryAfterMs, expected);
      return true;
    });
  }
});

test("requestJson retains the remaining retry delay while reading an HTTP error body", async (t) => {
  const start = Date.UTC(2026, 0, 1);
  const cases = [
    { name: "slow error body", header: "2" },
    { name: "body times out", header: "2", stalled: true },
    { name: "wall clock moves forward", header: "2", jump: 3_600_000 },
    { name: "wall clock moves backward", header: new Date(start + 2000).toUTCString(), jump: -3_600_000 }
  ];
  for (const { name, header, stalled = false, jump = 0 } of cases) await t.test(name, async (t) => {
    t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: start });
    t.mock.method(performance, "now", () => new Date().getTime() - start);
    let wallOffset = 0;
    t.mock.method(Date, "now", () => new Date().getTime() + wallOffset);
    const reading = Promise.withResolvers();
    const body = Promise.withResolvers();
    const pending = assert.rejects(requestJson("http://relay/v1/jobs/job", {
      timeoutMs: 500,
      fetchImpl: async (_url, { signal }) => ({
        ok: false,
        status: 503,
        headers: new Headers({ "Retry-After": header }),
        json() {
          signal.addEventListener("abort", () => body.reject(signal.reason), { once: true });
          reading.resolve();
          return body.promise;
        }
      })
    }), (error) => {
      assert.equal(error.status, 503);
      assert.equal(error.retryAfterMs, stalled ? 1500 : 1750);
      assert.equal(error.code, stalled ? "ETIMEDOUT" : undefined);
      return true;
    });

    await reading.promise;
    wallOffset = jump;
    t.mock.timers.tick(stalled ? 500 : 250);
    if (!stalled) body.resolve({ error: "unavailable" });
    await pending;
  });
});
