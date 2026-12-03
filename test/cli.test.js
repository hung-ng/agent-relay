import test from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm, symlink } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { main, parseArgs, parseWaitMs } from "../src/cli.js";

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

  await main(["task", "--server", "https://relay.example.invalid/team/edge%23relay///", "--target-agent", "worker", "--prompt", "inspect"]);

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

      const args = action === "wait" ? ["wait", "--job-id", "job"] : ["--target-agent", "worker", "--prompt", "inspect"];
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
  const unavailable = () => Response.json({ error: "temporary relay failure" }, { status: 503 });
  const cases = [
    ["missing job", wait, () => Response.json({ error: "job not found" }, { status: 404 }), /job not found/],
    ["unauthorized", wait, () => Response.json({ error: "unauthorized" }, { status: 401 }), /unauthorized/],
    ["invalid JSON", wait, () => new Response("not JSON"), /response is not valid JSON/],
    ["invalid job", wait, () => Response.json({ job: { id: "job" } }), /invalid job status/],
    ["unexpected error", wait, () => { throw new TypeError("unexpected error"); }, /unexpected error/],
    ["status", ["status"], unavailable, /temporary relay failure/],
    ["zero wait", ["wait", "--wait-ms", "0"], unavailable, /temporary relay failure/]
  ];
  for (const [name, args, read, error] of cases) await t.test(name, async (t) => {
    const previousExitCode = process.exitCode;
    t.after(() => { process.exitCode = previousExitCode; });
    t.mock.method(console, "log", () => {});
    const diagnostics = t.mock.method(console, "error", () => {});
    const fetch = t.mock.method(globalThis, "fetch", async () => read());

    await main(["task", ...args, "--server", "http://relay", "--job-id", "job"]);

    assert.equal(fetch.mock.callCount(), 1);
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
