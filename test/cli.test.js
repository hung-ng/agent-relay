import test from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { mkdtemp, rm, symlink } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { parseArgs, parseWaitMs } from "../src/cli.js";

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
