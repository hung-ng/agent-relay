import test from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { EventEmitter } from "node:events";
import { mkdtemp, rm, symlink } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { setImmediate as flushTimers } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { main, parseArgs, parseWaitMs } from "../src/cli.js";
import { createServer } from "../src/server.js";

test("the CLI runs through an npm bin symlink", async (t) => {
  const directory = await mkdtemp(path.join(os.tmpdir(), "agent-relay-bin-"));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const bin = path.join(directory, "agent-relay");
  await symlink(fileURLToPath(new URL("../src/cli.js", import.meta.url)), bin);

  const { stdout } = await promisify(execFile)(process.execPath, [bin]);
  assert.match(stdout, /^agent-relay\n\nCommands:/);
});

test("the server CLI exits after invalid bind options or a synchronous listener failure", async (t) => {
  const cli = new URL("../src/cli.js", import.meta.url);
  const start = promisify(execFile);
  const failingListener = `
    import net from "node:net";
    net.Server.prototype.listen = () => { throw new Error("listener setup failed"); };
    const { main } = await import(${JSON.stringify(cli.href)});
    await main(["server", "--port", "0", "--host", "127.0.0.1", "--db", ":memory:"]);
  `;
  for (const [name, args, diagnostic] of [
    ["invalid port", [fileURLToPath(cli), "server", "--host", "127.0.0.1", "--port", "65536", "--db", ":memory:"], /port/i],
    ["missing port", [fileURLToPath(cli), "server", "--host", "127.0.0.1", "--db", ":memory:", "--port"], /port/i],
    ["missing host", [fileURLToPath(cli), "server", "--port", "0", "--db", ":memory:", "--host"], /host/i],
    ["listener throws", ["--input-type=module", "-e", failingListener], /listener setup failed/]
  ]) await t.test(name, async () => {
    await assert.rejects(start(process.execPath, args, {
      timeout: 2000,
      env: { ...process.env, AGENT_RELAY_TOKEN: "", AGENT_RELAY_PREVIOUS_TOKEN: "" }
    }), (error) => {
      assert.equal(error.killed, false);
      assert.equal(error.code, 1);
      assert.match(error.stderr, diagnostic);
      return true;
    });
  });
});

test("task wait parsing preserves an explicit zero", () => {
  assert.equal(parseWaitMs(0), 0);
  assert.equal(parseWaitMs("0"), 0);
  assert.equal(parseWaitMs(undefined), 30000);
  assert.equal(parseWaitMs("not-a-number"), 30000);
  assert.equal(parseWaitMs(400000), 300000);
});

test("task creation and polling preserve a reverse-proxy path prefix", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const output = t.mock.method(console, "log", () => {});
  const fetch = t.mock.method(globalThis, "fetch", async (url, { method }) =>
    Response.json({ job: { id: "job", status: method === "POST" ? "queued" : "completed" } })
  );

  await main(["task", "--server", "https://relay.example.invalid/team/edge%23relay///", "--target-agent", "worker", "--prompt", "inspect", "--id", "job"]);

  assert.deepEqual(fetch.mock.calls.map(({ arguments: [url, { method }] }) => [method, url]), [
    ["POST", "https://relay.example.invalid/team/edge%23relay/v1/jobs"],
    ["GET", "https://relay.example.invalid/team/edge%23relay/v1/jobs/job"]
  ]);
  assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), { id: "job", status: "completed" });
});

test("task status rejects relay URL queries and fragments before fetching", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ job: { status: "completed" } }));

  for (const suffix of ["?tenant=team", "#status", "?", "#"]) {
    await main(["task", "status", "--server", `https://relay.example.invalid/team${suffix}`, "--job-id", "job"]);
  }

  assert.equal(fetch.mock.callCount(), 0);
  assert.equal(process.exitCode, 1);
  assert.equal(diagnostics.mock.callCount(), 4);
  for (const { arguments: [message] } of diagnostics.mock.calls) {
    assert.match(message, /must not include a query or fragment/);
  }
});

test("the task wait deadline also stops an in-progress status request", async (t) => {
  for (const action of ["wait", "run"]) {
    await t.test(action, async (t) => {
      const previousExitCode = process.exitCode;
      t.after(() => { process.exitCode = previousExitCode; });
      const output = t.mock.method(console, "log", () => {});
      const diagnostics = t.mock.method(console, "error", () => {});
      const queued = { id: "job", status: "queued" };
      let statusAborted = false;
      t.mock.method(globalThis, "fetch", (url, { method, signal }) => {
        if (method === "POST") return Promise.resolve(Response.json({ job: queued }));
        return new Promise((resolve, reject) => {
          const timer = setTimeout(() => resolve(Response.json({ job: { ...queued, status: "completed" } })), 300);
          signal.addEventListener("abort", () => {
            clearTimeout(timer);
            statusAborted = true;
            reject(signal.reason);
          }, { once: true });
        });
      });

      const args = action === "wait" ? ["wait", "--job-id", "job"] : ["--target-agent", "worker", "--prompt", "inspect", "--id", "job"];
      await main(["task", ...args, "--server", "http://relay", "--wait-ms", "100"]);

      assert.equal(statusAborted, true);
      assert.equal(process.exitCode, 3);
      if (action === "wait") {
        assert.equal(output.mock.callCount(), 0);
        assert.match(diagnostics.mock.calls[0].arguments[0], /timed out.*job/);
      } else {
        assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), queued);
        assert.equal(diagnostics.mock.callCount(), 0);
      }
    });
  }
});

test("task wait continues after temporary relay and transport errors", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const output = t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const running = { id: "job", status: "running" };
  const completed = { ...running, status: "completed" };
  const socketClosed = Object.assign(new Error("socket closed"), { code: "UND_ERR_SOCKET" });
  const reads = [
    () => Response.json({ job: running }),
    () => Response.json({ error: "temporary relay failure" }, { status: 503 }),
    () => { throw new TypeError("fetch failed", { cause: socketClosed }); },
    () => ({ ok: true, json() { throw new TypeError("terminated", { cause: socketClosed }); } }),
    () => Response.json({ job: completed })
  ];
  const fetch = t.mock.method(globalThis, "fetch", async () => reads.shift()());

  await main(["task", "wait", "--server", "http://relay", "--job-id", "job", "--wait-ms", "4000"]);

  assert.equal(fetch.mock.callCount(), 5);
  assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), completed);
  assert.equal(diagnostics.mock.callCount(), 0);
  assert.equal(process.exitCode, previousExitCode);
});

test("task submission resumes polling after a temporary 404 from the proxy", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  enableRetryTimers(t, Date.UTC(2026, 0, 1));
  await flushTimers();
  const output = t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const queued = { id: "job", status: "queued" };
  const completed = { ...queued, status: "completed" };
  let reads = 0;
  const fetch = t.mock.method(globalThis, "fetch", async (_url, { method }) => {
    if (method === "POST") return Response.json({ job: queued });
    if (reads++ === 0) return new Response("<html>Not Found</html>", { status: 404 });
    return Response.json({ job: completed });
  });

  const waiting = main(["task", "--server", "http://relay", "--target-agent", "worker", "--prompt", "inspect", "--id", "job", "--wait-ms", "1500"]);
  await flushTimers();
  t.mock.timers.tick(500);
  await flushTimers();
  t.mock.timers.tick(1000);
  await waiting;

  assert.deepEqual(fetch.mock.calls.map(({ arguments: [, { method }] }) => method), ["POST", "GET", "GET"]);
  assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), completed);
  assert.equal(diagnostics.mock.callCount(), 0);
  assert.equal(process.exitCode, previousExitCode);
});

test("task wait respects Retry-After without retrying too soon", async (t) => {
  const now = Date.UTC(2026, 0, 1);
  const nextSecond = new Date(now + 1000).toUTCString();
  for (const [name, status, header, retryAt] of [
    ["delay seconds", 429, "1", 1000],
    ["missing route delay", 404, "1", 1000],
    ["HTTP date", 503, nextSecond, 1000],
    ["invalid header", 429, "later", 500],
    ["zero delay", 429, "0", 500],
    ["past date", 503, new Date(now - 1000).toUTCString(), 500]
  ]) await t.test(name, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    enableRetryTimers(t, now);
    const output = t.mock.method(console, "log", () => {});
    const completed = { id: "job", status: "completed" };
    const attempts = [];
    t.mock.method(globalThis, "fetch", async () => {
      attempts.push(Date.now() - now);
      return Date.now() < now + retryAt
        ? Response.json({ error: "temporarily unavailable" }, { status, headers: { "Retry-After": header } })
        : Response.json({ job: completed });
    });

    const waiting = main(["task", "wait", "--server", "http://relay", "--job-id", "job", "--wait-ms", "2000"]);
    await flushTimers();
    t.mock.timers.tick(retryAt - 1);
    await flushTimers();
    const attemptsBeforeRetry = attempts.slice();
    t.mock.timers.tick(1);
    await flushTimers();
    t.mock.timers.tick(2000 - retryAt);
    await waiting;

    assert.deepEqual(attemptsBeforeRetry, [0]);
    assert.deepEqual(attempts, [0, retryAt]);
    assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), completed);
    assert.equal(process.exitCode, previousExitCode);
  });
});

test("task wait stops at its deadline when Retry-After runs longer", async (t) => {
  for (const status of [503, 404]) await t.test(`HTTP ${status}`, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const output = t.mock.method(console, "log", () => {});
    const running = { id: "job", status: "running" };
    let attempts = 0;
    const fetch = t.mock.method(globalThis, "fetch", async () => attempts++ === 0
      ? Response.json({ job: running })
      : Response.json({ error: "temporarily unavailable" }, {
        status, headers: { "Retry-After": "999999999999999999999999999999" }
      })
    );

    const waiting = main(["task", "wait", "--server", "http://relay", "--job-id", "job", "--wait-ms", "1500"]);
    await flushTimers();
    t.mock.timers.tick(500);
    await flushTimers();
    t.mock.timers.tick(999);
    await flushTimers();
    t.mock.timers.tick(1);
    await waiting;

    assert.equal(fetch.mock.callCount(), 2);
    assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), running);
    assert.equal(process.exitCode, 3);
  });
});

test("task wait honors Retry-After after an error body times out", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const now = Date.UTC(2026, 0, 1);
  enableRetryTimers(t, now);
  const output = t.mock.method(console, "log", () => {});
  const completed = { id: "job", status: "completed" };
  const attempts = [];
  t.mock.method(globalThis, "fetch", async (_url, { signal }) => {
    attempts.push(Date.now() - now);
    if (attempts.length > 1) return Response.json({ job: completed });
    return {
      ok: false,
      status: 503,
      headers: new Headers({ "Retry-After": "60" }),
      json: () => new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true }))
    };
  });

  const waiting = main(["task", "wait", "--server", "http://relay", "--job-id", "job", "--wait-ms", "90000"]);
  await flushTimers();
  t.mock.timers.tick(30_000);
  await flushTimers();
  t.mock.timers.tick(29_999);
  await flushTimers();
  const beforeRetry = attempts.slice();
  t.mock.timers.tick(1);
  await waiting;

  assert.deepEqual(beforeRetry, [0]);
  assert.deepEqual(attempts, [0, 60_000]);
  assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), completed);
  assert.equal(process.exitCode, previousExitCode);
});

test("task wait prints the last status when transient failures outlast the deadline", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const output = t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const running = { id: "job", status: "running" };
  let attempts = 0;
  const fetch = t.mock.method(globalThis, "fetch", async () => attempts++ === 0
    ? Response.json({ job: running })
    : Response.json({ error: "temporary relay failure" }, { status: 503 })
  );

  await main(["task", "wait", "--server", "http://relay", "--job-id", "job", "--wait-ms", "750"]);

  assert.equal(fetch.mock.callCount(), 2);
  assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), running);
  assert.equal(diagnostics.mock.callCount(), 0);
  assert.equal(process.exitCode, 3);
});

test("permanent job status errors and single-shot requests do not retry", async (t) => {
  const wait = ["wait", "--wait-ms", "1000"];
  const unavailable = () => Response.json({ error: "temporary relay failure" }, {
    status: 503, headers: { "Retry-After": "1" }
  });
  const wrongJob = () => Response.json({ job: { id: "other", status: "completed" } });
  const cases = [
    ["missing job", wait, () => Response.json({ error: "job not found" }, { status: 404 }), /job not found/],
    ["unauthorized", wait, () => Response.json({ error: "unauthorized" }, {
      status: 401, headers: { "Retry-After": "1" }
    }), /unauthorized/],
    ["invalid JSON", wait, () => new Response("not JSON"), /response is not valid JSON/],
    ["invalid job", wait, () => Response.json({ job: { id: "job" } }), /invalid job status/],
    ["different job during wait", wait, wrongJob, /expected job ID job/],
    ["different job on status", ["status"], wrongJob, /expected job ID job/],
    ["missing job ID on zero wait", ["wait", "--wait-ms", "0"], () => Response.json({ job: { status: "completed" } }), /expected job ID job/],
    ["unexpected error", wait, () => { throw new TypeError("unexpected error"); }, /unexpected error/],
    ["status", ["status"], unavailable, /temporary relay failure/],
    ["zero wait", ["wait", "--wait-ms", "0"], unavailable, /temporary relay failure/],
    ["status with a missing route", ["status"], () => new Response("Not Found", { status: 404 }), /request failed: 404/],
    ["zero wait with a missing route", ["wait", "--wait-ms", "0"], () => new Response("Not Found", { status: 404 }), /request failed: 404/]
  ];
  for (const [name, args, read, error] of cases) await t.test(name, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    const output = t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const fetch = t.mock.method(globalThis, "fetch", async () => read());

    await main(["task", ...args, "--server", "http://relay", "--job-id", "job"]);

    assert.equal(fetch.mock.callCount(), 1);
    assert.equal(output.mock.callCount(), 0);
    assert.equal(process.exitCode, 1);
    assert.match(diagnostics.mock.calls[0].arguments[0], error);
  });
});

test("task options without values fail before contacting the relay", async (t) => {
  const cases = [
    ["prompt", ["--target-agent", "worker", "--prompt", "--wait-ms", "0"]],
    ["job-id", ["cancel", "--job-id"]],
    ["id", ["status", "--id"]],
    ["requested-by", ["cancel", "--job-id", "job", "--requested-by"]],
    ["wait-ms", ["wait", "--job-id", "job", "--wait-ms"]],
    ["token", ["status", "--job-id", "job", "--token"]]
  ];
  for (const [flag, args] of cases) await t.test(flag, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    const output = t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ job: { id: "job", status: "completed" } }));

    await main(["task", ...args, "--server", "http://relay"]);

    assert.equal(fetch.mock.callCount(), 0);
    assert.equal(output.mock.callCount(), 0);
    assert.equal(process.exitCode, 2);
    assert.equal(diagnostics.mock.calls[0].arguments[0], `--${flag} requires a value`);
  });
});

test("task status prints deeply nested legacy job JSON", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const output = t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const depth = 6_400;
  const nested = `${"[".repeat(depth)}"client context"${"]".repeat(depth)}`;
  t.mock.method(globalThis, "fetch", async () => new Response(`{"job":{"id":"legacy","status":"completed","payload":{"context":${nested}}}}`));

  await main(["task", "status", "--server", "http://relay", "--job-id", "legacy"]);

  assert.equal(diagnostics.mock.callCount(), 0);
  assert.equal(output.mock.callCount(), 1);
  const text = output.mock.calls[0].arguments[0];
  assert.doesNotMatch(text, /\n/);
  const job = JSON.parse(text);
  assert.equal(job.id, "legacy");
  let context = job.payload.context;
  for (let level = 0; level < depth; level += 1) context = context[0];
  assert.equal(context, "client context");
});

test("task options preserve explicit strings and dash-leading values", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ job: { id: "true", status: "queued" } }));

  await main(["task", "--server=http://relay", "--target-agent=worker", "--id=true", "--prompt=--literal", "--wait-ms=0", "--token="]);

  assert.equal(fetch.mock.callCount(), 1);
  const [, { body, headers }] = fetch.mock.calls[0].arguments;
  assert.equal(JSON.parse(body).id, "true");
  assert.equal(JSON.parse(body).payload.prompt, "--literal");
  assert.equal(headers.authorization, undefined);
  assert.equal(diagnostics.mock.callCount(), 0);
  assert.equal(process.exitCode, previousExitCode);
});

test("task status accepts an explicit empty token override", async (t) => {
  const previousToken = process.env.AGENT_RELAY_TOKEN;
  t.after(() => {
    if (previousToken === undefined) delete process.env.AGENT_RELAY_TOKEN;
    else process.env.AGENT_RELAY_TOKEN = previousToken;
  });
  process.env.AGENT_RELAY_TOKEN = "configured-token";

  for (const token of [["--token="], ["--token", ""]]) await t.test(token.length === 1 ? "inline" : "separate", async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ job: { id: "job", status: "completed" } }));

    await main(["task", "status", "--server", "http://relay", "--job-id", "job", "--token=first", ...token]);

    assert.equal(fetch.mock.callCount(), 1);
    assert.equal(fetch.mock.calls[0].arguments[1].headers.authorization, undefined);
    assert.equal(diagnostics.mock.callCount(), 0);
    assert.equal(process.exitCode, previousExitCode);
  });
});

test("argument parsing does not consume the next flag", () => {
  assert.deepEqual(parseArgs(["--verbose", "--port", "8787", "--host=localhost"]), {
    verbose: true,
    port: "8787",
    host: "localhost"
  });
});

test("inline arguments preserve equals signs in prompts and URLs", () => {
  assert.deepEqual(parseArgs(["--prompt=check x=y=z", "--server=https://relay/?a=b=c"]), {
    prompt: "check x=y=z",
    server: "https://relay/?a=b=c"
  });
});

test("task submission prints the durable job receipt when polling fails", async (t) => {
  const failures = [
    ["job missing", () => Response.json({ error: "job not found" }, { status: 404 }), /job not found/],
    ["different job in the status receipt", () => Response.json({ job: { id: "other", status: "completed" } }), /expected job ID/]
  ];
  for (const [name, read, error] of failures) await t.test(name, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    const output = t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    let submitted;
    const fetch = t.mock.method(globalThis, "fetch", async (_url, { method, body }) => {
      if (method === "POST") {
        submitted = { id: JSON.parse(body).id, status: "queued" };
        return Response.json({ job: submitted }, { status: 201 });
      }
      return read();
    });

    await main(["task", "--server", "http://relay", "--target-agent", "worker", "--prompt", "inspect"]);

    assert.deepEqual(fetch.mock.calls.map(({ arguments: [url, { method }] }) => [method, url]), [
      ["POST", "http://relay/v1/jobs"], ["GET", `http://relay/v1/jobs/${submitted.id}`]
    ]);
    assert.equal(process.exitCode, 1);
    assert.equal(output.mock.callCount(), 1);
    assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), submitted);
    const diagnostic = diagnostics.mock.calls[0].arguments[0];
    assert.match(diagnostic, /was submitted but waiting failed/);
    assert.match(diagnostic, error);
    assert.ok(diagnostic.includes(submitted.id));
  });
});

test("task submission retries an ambiguous POST with the same durable ID", async (t) => {
  const cases = [
    ["closed socket", 500],
    ["bad gateway with a retry delay", 2_000],
    ["stalled receipt body", 30_500],
    ["malformed receipt body", 500],
    ["missing receipt fields", 500]
  ];
  for (const [problem, retryAt] of cases) await t.test(problem, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    const now = Date.UTC(2026, 0, 1);
    enableRetryTimers(t, now);
    await flushTimers();
    const output = t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
    t.after(() => app.close());
    app.store.registerAgent({ id: "worker", hostId: "host", kind: "codex", capabilities: ["agent.task"] });
    const attempts = [];
    const submit = t.mock.method(globalThis, "fetch", async (url, { method, headers, body, signal }) => {
      attempts.push({ time: Date.now() - now, body });
      const response = await dispatchToRelay(app, url, { method, headers, body });
      if (attempts.length !== 1) return response;
      assert.equal(response.status, 201);
      app.store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run("2000-01-01T00:00:00.000Z", "worker");
      switch (problem) {
        case "closed socket":
          throw new TypeError("fetch failed", { cause: Object.assign(new Error("socket closed"), { code: "UND_ERR_SOCKET" }) });
        case "bad gateway with a retry delay":
          return Response.json({ error: "bad gateway" }, { status: 502, headers: { "Retry-After": "2" } });
        case "stalled receipt body":
          return { ok: true, status: 201, json: () => new Promise((_, reject) => {
            signal.addEventListener("abort", () => reject(signal.reason), { once: true });
          }) };
        case "malformed receipt body":
          return new Response("bad receipt", { status: 201 });
        case "missing receipt fields":
          return Response.json({}, { status: 201 });
      }
    });

    const running = main(["task", "--server", "http://relay", "--target-agent", "worker", "--prompt", "inspect", "--wait-ms", "0"]);
    await flushTimers();
    if (problem === "stalled receipt body") {
      t.mock.timers.tick(30_000);
      await flushTimers();
      t.mock.timers.tick(retryAt - 30_000 - 1);
    } else {
      t.mock.timers.tick(retryAt - 1);
    }
    await flushTimers();
    assert.equal(submit.mock.callCount(), 1);
    t.mock.timers.tick(1);
    await running;

    assert.deepEqual(attempts.map(({ time }) => time), [0, retryAt]);
    assert.equal(attempts[0].body, attempts[1].body);
    const id = JSON.parse(attempts[0].body).id;
    assert.match(id, /^[\da-f-]{36}$/);
    assert.equal(app.store.db.prepare("SELECT COUNT(*) AS count FROM jobs").get().count, 1);
    assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), app.store.getJob(id));
    assert.equal(diagnostics.mock.callCount(), 0);
    assert.equal(process.exitCode, previousExitCode);
  });
});

test("task submission bounds unconfirmed retries and reports the caller's ID", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const now = Date.UTC(2026, 0, 1);
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now });
  const output = t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const attempts = [];
  t.mock.method(globalThis, "fetch", async (_url, { body, signal }) => {
    attempts.push([Date.now() - now, JSON.parse(body).id]);
    return new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason), { once: true }));
  });

  const running = main(["task", "--server", "http://relay", "--target-agent", "worker", "--prompt", "inspect", "--id", " kept-id ", "--wait-ms", "0"]);
  await flushTimers();
  t.mock.timers.tick(30_000);
  await flushTimers();
  t.mock.timers.tick(500);
  await flushTimers();
  t.mock.timers.tick(29_500);
  await running;

  assert.deepEqual(attempts, [[0, "kept-id"], [30_500, "kept-id"]]);
  assert.equal(output.mock.callCount(), 0);
  assert.equal(process.exitCode, 1);
  assert.match(diagnostics.mock.calls[0].arguments[0], /could not confirm submission for job kept-id: submission timed out/);
});

test("task submission does not retry a definite HTTP rejection", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const output = t.mock.method(console, "log", () => {});
  const diagnostics = t.mock.method(console, "error", () => {});
  const submit = t.mock.method(globalThis, "fetch", async () => Response.json({ error: "unauthorized" }, { status: 401 }));

  await main(["task", "--server", "http://relay", "--target-agent", "worker", "--prompt", "inspect", "--wait-ms", "0"]);

  assert.equal(submit.mock.callCount(), 1);
  assert.equal(output.mock.callCount(), 0);
  assert.equal(process.exitCode, 1);
  assert.equal(diagnostics.mock.calls[0].arguments[0], "agent-relay task failed: unauthorized");
});

test("task submission does not replay a receipt that names a different job", async (t) => {
  for (const status of ["queued", undefined]) await t.test(status ?? "missing status", async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    const output = t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const submit = t.mock.method(globalThis, "fetch", async () => Response.json({
      job: { id: "unexpected-id", status }
    }, { status: 201 }));

    await main(["task", "--server", "http://relay", "--target-agent", "worker", "--prompt", "inspect", "--id", "expected-id", "--wait-ms", "0"]);

    assert.equal(submit.mock.callCount(), 1);
    assert.equal(output.mock.callCount(), 0);
    assert.equal(process.exitCode, 1);
    assert.match(diagnostics.mock.calls[0].arguments[0], /expected-id.*relay returned a receipt for job unexpected-id/);
  });
});

test("task cancel retries an ambiguous response for the same durable job", async (t) => {
  const cases = [
    ["request lost before the relay", 500],
    ["response lost after cancellation", 500],
    ["gateway response with a retry delay", 2000]
  ];
  for (const [problem, retryAt] of cases) await t.test(problem, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    const now = Date.UTC(2026, 0, 1);
    enableRetryTimers(t, now);
    const output = t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
    t.after(() => app.close());
    const { id } = app.store.createJob({ id: "cancel-job", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
    const attempts = [];
    const socketClosed = new TypeError("fetch failed", { cause: Object.assign(new Error("socket closed"), { code: "UND_ERR_SOCKET" }) });
    let firstCancellation;
    t.mock.method(globalThis, "fetch", async (url, options) => {
      attempts.push([Date.now() - now, url, options.method, options.headers["x-agent-id"], options.body]);
      if (attempts.length === 1 && problem === "request lost before the relay") throw socketClosed;
      const response = await dispatchToRelay(app, url, options);
      if (attempts.length > 1) return response;
      assert.equal(response.status, 200);
      firstCancellation = app.store.getJob(id);
      if (problem === "response lost after cancellation") throw socketClosed;
      return Response.json({ error: "bad gateway" }, { status: 502, headers: { "Retry-After": "2" } });
    });

    const cancelling = main(["task", "cancel", "--server", "http://relay", "--token=", "--job-id", id, "--requested-by", "operator"]);
    await flushTimers();
    t.mock.timers.tick(retryAt - 1);
    await flushTimers();
    assert.equal(attempts.length, 1);
    assert.equal(app.store.getJob(id).status, firstCancellation ? "cancelled" : "queued");
    t.mock.timers.tick(1);
    await cancelling;

    const request = ["http://relay/v1/jobs/cancel-job/cancel", "POST", "operator", "{}"];
    assert.deepEqual(attempts, [[0, ...request], [retryAt, ...request]]);
    const durable = app.store.getJob(id);
    assert.equal(durable.status, "cancelled");
    if (firstCancellation) assert.deepEqual(durable, firstCancellation);
    assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), durable);
    assert.equal(diagnostics.mock.callCount(), 0);
    assert.equal(process.exitCode, previousExitCode);
  });
});

test("task cancel prints an already completed job unchanged", async (t) => {
  const previousExitCode = process.exitCode;
  t.after(() => { process.exitCode = previousExitCode; });
  const output = t.mock.method(console, "log", () => {});
  const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
  t.after(() => app.close());
  app.store.registerAgent({ id: "worker", hostId: "host" });
  const { id } = app.store.createJob({ id: "finished", kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  const claim = app.store.claimJob(id, "worker");
  const completed = app.store.completeJobBy(id, { ok: true }, "worker", claim.claim_token);
  assert.equal(completed.status, "completed");
  const cancel = t.mock.method(globalThis, "fetch", (url, options) => dispatchToRelay(app, url, options));

  await main(["task", "cancel", "--server", "http://relay", "--token=", "--job-id", id, "--requested-by", "operator"]);

  assert.equal(cancel.mock.callCount(), 1);
  assert.deepEqual(JSON.parse(output.mock.calls[0].arguments[0]), completed);
  assert.deepEqual(app.store.getJob(id), completed);
  assert.equal(process.exitCode, previousExitCode);
});

test("task cancel validates the cancellation receipt and reports an unconfirmed job", async (t) => {
  for (const [receipt, attempts, diagnostic] of [
    [{ id: "different-job", status: "cancelled" }, 1, /job cancel-job: relay returned a receipt for job different-job/],
    [{ id: "cancel-job", status: "running" }, 2, /job cancel-job: relay returned an invalid job cancellation receipt/]
  ]) await t.test(receipt.status, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    t.mock.timers.enable({ apis: ["setTimeout"] });
    const output = t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const cancel = t.mock.method(globalThis, "fetch", async () => Response.json({ job: receipt }));

    const cancelling = main(["task", "cancel", "--server", "http://relay", "--job-id", "cancel-job", "--requested-by", "operator"]);
    await flushTimers();
    t.mock.timers.tick(500);
    await cancelling;

    assert.equal(cancel.mock.callCount(), attempts);
    assert.equal(output.mock.callCount(), 0);
    assert.equal(process.exitCode, 1);
    assert.match(diagnostics.mock.calls[0].arguments[0], diagnostic);
  });
});

function dispatchToRelay(app, url, { method, headers, body }) {
  return new Promise((resolve) => {
    const request = {
      method, url: new URL(url).pathname, headers,
      async *[Symbol.asyncIterator]() { if (body !== undefined) yield Buffer.from(body); }
    };
    const reply = Object.assign(new EventEmitter(), {
      writeHead(status, headers) { this.status = status; this.headers = headers; },
      end(text) { resolve(new Response(text, { status: this.status, headers: this.headers })); }
    });
    app.server.emit("request", request, reply);
  });
}

function enableRetryTimers(t, start) {
  t.mock.timers.enable({ apis: ["Date", "setTimeout"], now: start });
  t.mock.method(performance, "now", () => Date.now() - start);
}
