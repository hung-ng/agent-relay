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

test("task wait parsing preserves an explicit zero", () => {
  assert.equal(parseWaitMs(0), 0);
  assert.equal(parseWaitMs("0"), 0);
  assert.equal(parseWaitMs(undefined), 30000);
  assert.equal(parseWaitMs("not-a-number"), 30000);
  assert.equal(parseWaitMs(400000), 300000);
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
