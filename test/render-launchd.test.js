import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { chmod, link, lstat, mkdir, mkdtemp, readFile, readdir, rm, stat, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { parseArgs } from "../src/cli.js";

const renderer = fileURLToPath(new URL("../scripts/render-launchd.mjs", import.meta.url));
const templateDirectory = fileURLToPath(new URL("../deploy/launchd/", import.meta.url));
const previousPlist = '<?xml version="1.0"?><plist version="1.0"><dict><key>Label</key><string>keep-me</string></dict></plist>\n';

async function fixture(t, projectName = "project") {
  const temporary = await mkdtemp(path.join(os.tmpdir(), "agent-relay-launchd-"));
  t.after(() => rm(temporary, { recursive: true, force: true }));
  const root = path.join(temporary, projectName);
  await mkdir(root);
  return {
    temporary,
    root,
    output: path.join(temporary, "LaunchAgents", "rendered.plist"),
    env: {
      HOME: temporary,
      PATH: "/usr/bin:/bin",
      AGENT_RELAY_ROOT: root,
      AGENT_RELAY_URL: "https://relay.example.invalid",
      AGENT_ID: "probe@test",
      HOST_ID: "test"
    }
  };
}

function render(context, template = "server", overrides = {}, args) {
  const env = { ...context.env, ...overrides };
  for (const [name, value] of Object.entries(env)) if (value === undefined) delete env[name];
  return spawnSync(process.execPath, [renderer, ...(args ?? [path.join(templateDirectory, `${template}.plist.template`), context.output])], {
    cwd: context.root,
    env,
    encoding: "utf8",
    timeout: 5000
  });
}

function succeeded(result) {
  assert.ifError(result.error);
  assert.equal(result.status, 0, result.stderr);
  assert.equal(result.stderr, "");
}

function lintPlist(t, filename) {
  const result = spawnSync("plutil", ["-lint", "--", filename], { encoding: "utf8", timeout: 5000 });
  if (result.error?.code === "ENOENT") {
    t.diagnostic("plutil is unavailable; plist lint skipped");
    return;
  }
  assert.ifError(result.error);
  assert.equal(result.status, 0, `${result.stdout}${result.stderr}`);
}

async function mode(filename) {
  return (await stat(filename)).mode & 0o777;
}

function parseWorkerArguments(content) {
  const programArguments = content.match(/<key>ProgramArguments<\/key>\s*<array>([\s\S]*?)<\/array>/)[1];
  const args = [...programArguments.matchAll(/<string>(.*?)<\/string>/g)].map((match) => match[1]);
  return parseArgs(args.slice(3));
}

for (const template of ["server", "worker", "monitor", "backup"]) {
  test(`CLI renders the ${template} template and prepares private directories`, async (t) => {
    const context = await fixture(t);
    succeeded(render(context, template));
    const content = await readFile(context.output, "utf8");
    assert.doesNotMatch(content, /@@[A-Z0-9_]+@@/);
    assert.ok(content.includes(`<string>${process.execPath}</string>`));
    assert.equal(await mode(context.output), 0o600);
    assert.equal(await mode(path.dirname(context.output)), 0o700);
    assert.equal(await mode(path.join(context.root, "data")), 0o700);
    assert.equal(await mode(path.join(context.root, "data", "logs")), 0o700);
    if (template === "worker") assert.ok(content.includes("<string>/usr/bin:/bin</string>"));
    if (template === "monitor") assert.ok(content.includes(`${context.root}/data/agent-relay.token`));
    if (template === "backup") assert.equal(await mode(path.join(context.root, "data", "backups")), 0o700);
    lintPlist(t, context.output);
  });
}

test("the rendered worker passes flag-like identities, kinds, and capabilities as values", async (t) => {
  const context = await fixture(t);
  succeeded(render(context, "worker", {
    AGENT_ID: "--worker", HOST_ID: "--host-name", AGENT_KIND: "--agent=other", AGENT_CAPABILITIES: "--custom"
  }));
  const parsed = parseWorkerArguments(await readFile(context.output, "utf8"));
  assert.equal(parsed.server, context.env.AGENT_RELAY_URL);
  assert.equal(parsed.agent, "--worker");
  assert.equal(parsed.host, "--host-name");
  assert.equal(parsed.kind, "--agent=other");
  assert.equal(parsed.capabilities, "--custom");
});

test("the rendered worker defaults capabilities for its configured kind", async (t) => {
  const context = await fixture(t);
  for (const [kind, capability] of [["probe", "network.probe"], ["claude", "agent.task"], ["codex", "agent.task"]]) {
    await t.test(kind, async () => {
      succeeded(render(context, "worker", { AGENT_KIND: kind }));
      const parsed = parseWorkerArguments(await readFile(context.output, "utf8"));
      assert.equal(parsed.kind, kind);
      assert.equal(parsed.capabilities, capability);
    });
  }
});

test("an empty launchd capability setting uses the worker default", async (t) => {
  const context = await fixture(t);
  succeeded(render(context, "worker", { AGENT_KIND: "codex", AGENT_CAPABILITIES: "" }));
  const parsed = parseWorkerArguments(await readFile(context.output, "utf8"));
  assert.equal(parsed.capabilities, "agent.task");
});

test("CLI prepares the monitor's data log directory when launchd logs use another directory", async (t) => {
  const context = await fixture(t);
  const data = path.join(context.temporary, "private", "state & data");
  const logs = path.join(context.temporary, "private", "launchd logs");
  succeeded(render(context, "monitor", { AGENT_RELAY_DATA: data, AGENT_RELAY_LOG_DIR: logs }));
  for (const directory of [data, logs, path.join(data, "logs"), path.join(context.temporary, "private")]) {
    assert.equal(await mode(directory), 0o700);
  }
  await assert.rejects(stat(path.join(context.root, "data")), { code: "ENOENT" });
  lintPlist(t, context.output);
});

test("CLI uses the relay bind address and port for the monitor URL unless it is set explicitly", async (t) => {
  const cases = [
    ["default", {}, "http://127.0.0.1:8787"],
    ["custom port", { AGENT_RELAY_PORT: "9188" }, "http://127.0.0.1:9188"],
    ["IPv4 wildcard", { AGENT_RELAY_HOST: "0.0.0.0" }, "http://127.0.0.1:8787"],
    ["explicit IPv4 address", { AGENT_RELAY_HOST: "127.0.0.2", AGENT_RELAY_PORT: "9188" }, "http://127.0.0.2:9188"],
    ["IPv6 wildcard", { AGENT_RELAY_HOST: "::" }, "http://[::1]:8787"],
    ["IPv6 loopback", { AGENT_RELAY_HOST: "::1", AGENT_RELAY_PORT: "9188" }, "http://[::1]:9188"],
    ["explicit IPv6 address", { AGENT_RELAY_HOST: "fd00::8" }, "http://[fd00::8]:8787"],
    ["hostname", { AGENT_RELAY_HOST: "relay.local" }, "http://relay.local:8787"],
    ["explicit URL", {
      AGENT_RELAY_HOST: "unused/host", AGENT_RELAY_PORT: "unused", AGENT_RELAY_MONITOR_URL: "https://relay.example.invalid/prefix"
    }, "https://relay.example.invalid/prefix"]
  ];
  for (const [name, overrides, url] of cases) await t.test(name, async (t) => {
    const context = await fixture(t);
    succeeded(render(context, "monitor", overrides));
    const content = await readFile(context.output, "utf8");
    const rendered = content.match(/<key>AGENT_RELAY_MONITOR_URL<\/key>\s*<string>(.*?)<\/string>/)?.[1];
    assert.equal(rendered, url);
  });
});

test("CLI renders optional previous credentials only for the coordinator", async (t) => {
  const context = await fixture(t);
  succeeded(render(context, "server", { AGENT_RELAY_TOKEN: "new-token", AGENT_RELAY_PREVIOUS_TOKEN: "old-token<&" }));
  const content = await readFile(context.output, "utf8");
  assert.ok(content.includes("<string>old-token&lt;&amp;</string>"));
  const rejected = render(context, "server", { AGENT_RELAY_PREVIOUS_TOKEN: "old-token" });
  assert.notEqual(rejected.status, 0);
  assert.match(rejected.stderr, /requires AGENT_RELAY_TOKEN/);
  assert.equal(await readFile(context.output, "utf8"), content);
  succeeded(render(context, "worker", { AGENT_RELAY_PREVIOUS_TOKEN: "unused-token" }));
  assert.doesNotMatch(await readFile(context.output, "utf8"), /AGENT_RELAY_PREVIOUS_TOKEN|unused-token/);
});

test("CLI replaces template placeholders once and preserves XML and replacement characters in values", async (t) => {
  const context = await fixture(t, "project @@AGENT_RELAY_DATA@@ & <source>");
  const token = `literal @@AGENT_RELAY_LOG_DIR@@ @@AGENT_RELAY_TOKEN@@ @@UNKNOWN@@ $& $' $\x60 <>&\"'\r\n😀`;
  const expected = `literal @@AGENT_RELAY_LOG_DIR@@ @@AGENT_RELAY_TOKEN@@ @@UNKNOWN@@ $&amp; $&apos; $\x60 &lt;&gt;&amp;&quot;&apos;&#13;\n😀`;
  succeeded(render(context, "server", { AGENT_RELAY_TOKEN: token }));
  const content = await readFile(context.output, "utf8");
  assert.ok(content.includes(`<string>${expected}</string>`));
  assert.ok(content.includes("project @@AGENT_RELAY_DATA@@ &amp; &lt;source&gt;/src/cli.js"));
  assert.equal(await mode(path.join(context.root, "data", "logs")), 0o700);
  lintPlist(t, context.output);
});

test("CLI atomically replaces an existing plist with mode 0600", async (t) => {
  const context = await fixture(t);
  await mkdir(path.dirname(context.output));
  await writeFile(context.output, previousPlist, { mode: 0o644 });
  await chmod(context.output, 0o644);
  const oldFile = path.join(context.temporary, "previous.plist");
  await link(context.output, oldFile);
  succeeded(render(context, "server", { AGENT_RELAY_TOKEN: "new-token" }));
  assert.equal(await readFile(oldFile, "utf8"), previousPlist);
  assert.equal(await mode(oldFile), 0o644);
  assert.equal(await mode(context.output), 0o600);
  assert.notEqual((await stat(context.output)).ino, (await stat(oldFile)).ino);
  assert.deepEqual(await readdir(path.dirname(context.output)), ["rendered.plist"]);
  lintPlist(t, context.output);
});

test("CLI replaces an output symlink without changing its target", async (t) => {
  const context = await fixture(t);
  const target = path.join(context.temporary, "target.plist");
  await writeFile(target, previousPlist);
  await mkdir(path.dirname(context.output));
  await symlink(target, context.output);
  succeeded(render(context));
  assert.equal(await readFile(target, "utf8"), previousPlist);
  assert.equal((await lstat(context.output)).isSymbolicLink(), false);
  assert.equal(await mode(context.output), 0o600);
  lintPlist(t, context.output);
});

test("CLI refuses to overwrite an entry used by its input template", async (t) => {
  for (const alias of ["same path", "symlinked parent", "template symlink", "output is a parent symlink", "case alias with multiple links"]) await t.test(alias, async (t) => {
    const context = await fixture(t);
    const contents = await readFile(path.join(templateDirectory, "server.plist.template"), "utf8");
    const original = path.join(context.temporary, "source.template");
    await writeFile(original, contents);
    let template = original;
    let output = original;
    if (alias === "symlinked parent") {
      const directory = path.join(context.root, "alias");
      await symlink(context.temporary, directory, "dir");
      output = path.join(directory, path.basename(original));
    }
    if (alias === "template symlink") {
      template = path.join(context.temporary, "source-link.template");
      await symlink(original, template);
    }
    if (alias === "output is a parent symlink") {
      output = path.join(context.root, "templates");
      await symlink(context.temporary, output, "dir");
      template = path.join(context.temporary, "source-link.template");
      await symlink(path.join(output, path.basename(original)), template);
    }
    if (alias === "case alias with multiple links") {
      output = path.join(context.temporary, "SOURCE.TEMPLATE");
      if (!await stat(output).catch((error) => { if (error.code !== "ENOENT") throw error; })) {
        return t.skip("case-sensitive filesystem");
      }
      await link(original, path.join(context.temporary, "second.template"));
    }

    const result = render(context, "server", {}, [template, output]);
    assert.ifError(result.error);
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /output must differ from the input template/);
    assert.equal(await readFile(template, "utf8"), contents);
    await assert.rejects(stat(path.join(context.root, "data")), { code: "ENOENT" });
  });
});

test("CLI can replace a separate output hard link or symlink to the template", async (t) => {
  for (const linkType of ["hard link", "symlink"]) await t.test(linkType, async (t) => {
    const context = await fixture(t);
    const contents = await readFile(path.join(templateDirectory, "server.plist.template"), "utf8");
    const template = path.join(context.temporary, "source.template");
    await writeFile(template, contents);
    await mkdir(path.dirname(context.output));
    await (linkType === "hard link" ? link : symlink)(template, context.output);

    succeeded(render(context, "server", {}, [template, context.output]));
    assert.equal(await readFile(template, "utf8"), contents);
    lintPlist(t, context.output);
  });
});

test("CLI refuses to publish a monitor plist at its configured token path", async (t) => {
  for (const alias of ["default token path", "token symlink", "dangling token symlink", "case-only missing token", "output is a parent symlink"]) {
    await t.test(alias, async (t) => {
      const context = await fixture(t);
      const template = path.join(templateDirectory, "monitor.plist.template");
      const data = path.join(context.root, "data");
      const output = alias === "default token path" ? path.join(data, "agent-relay.token") : context.output;
      let tokenFile;
      const tokenExists = ["default token path", "token symlink", "output is a parent symlink"].includes(alias);
      if (alias === "default token path" || alias === "token symlink") {
        await mkdir(path.dirname(output));
        await writeFile(output, "synthetic-token\n");
      }
      if (alias.endsWith("symlink")) {
        tokenFile = path.join(context.temporary, "relay.token");
        await symlink(output, tokenFile);
      }
      if (alias === "case-only missing token") tokenFile = path.join(path.dirname(output), "RENDERED.PLIST");
      if (alias === "output is a parent symlink") {
        const tokenDirectory = path.join(context.temporary, "tokens");
        await mkdir(tokenDirectory);
        await mkdir(path.dirname(output));
        await writeFile(path.join(tokenDirectory, "relay.token"), "synthetic-token\n");
        await symlink(tokenDirectory, output, "dir");
        tokenFile = path.join(output, "relay.token");
      }
      const filesBefore = await readdir(context.root);

      const result = render(context, "monitor", { AGENT_RELAY_TOKEN_FILE: tokenFile, AGENT_RELAY_TOKEN: "test-override" }, [template, output]);
      assert.ifError(result.error);
      assert.equal(result.status, 1, result.stderr);
      assert.match(result.stderr, /output must differ from AGENT_RELAY_TOKEN_FILE/);
      if (tokenExists) assert.equal(await readFile(tokenFile ?? output, "utf8"), "synthetic-token\n");
      else await assert.rejects(stat(output), { code: "ENOENT" });
      assert.deepEqual(await readdir(context.root), filesBefore);
      await assert.rejects(stat(path.join(data, "logs")), { code: "ENOENT" });
    });
  }
});

test("CLI refuses to create a directory at the monitor token's path", async (t) => {
  for (const directory of ["output parent", "data directory", "log directory", "through a dangling parent link"]) {
    await t.test(directory, async (t) => {
      const context = await fixture(t);
      const pathToCreate = path.join(context.temporary, "new", "relay.token");
      const overrides = { AGENT_RELAY_TOKEN_FILE: pathToCreate, AGENT_RELAY_TOKEN: "test-override" };
      let output = context.output;
      if (directory === "data directory") overrides.AGENT_RELAY_DATA = path.join(pathToCreate, "data");
      else if (directory === "log directory") overrides.AGENT_RELAY_LOG_DIR = pathToCreate;
      else output = path.join(pathToCreate, "monitor.plist");
      if (directory === "through a dangling parent link") {
        const parentLink = path.join(context.root, "token-directory");
        await symlink(path.dirname(pathToCreate), parentLink, "dir");
        overrides.AGENT_RELAY_TOKEN_FILE = path.join(parentLink, path.basename(pathToCreate));
      }

      const result = render(context, "monitor", overrides, [path.join(templateDirectory, "monitor.plist.template"), output]);
      assert.ifError(result.error);
      assert.equal(result.status, 1, result.stderr);
      assert.match(result.stderr, /directory must differ from AGENT_RELAY_TOKEN_FILE/);
      await assert.rejects(stat(pathToCreate), { code: "ENOENT" });
      await assert.rejects(stat(path.join(context.root, "data")), { code: "ENOENT" });
      await assert.rejects(stat(output), { code: "ENOENT" });
    });
  }
});

test("CLI refuses to send monitor stdout or stderr to its token file", async (t) => {
  for (const alias of ["stdout", "stderr", "hard link", "shared dangling target", "planned log directory"]) {
    await t.test(alias, async (t) => {
      const context = await fixture(t);
      const data = path.join(context.root, "data");
      const logs = path.join(context.temporary, "logs & more");
      const stream = alias === "stderr" ? "stderr" : "stdout";
      const logFile = path.join(logs, `monitor.${stream}.log`);
      await mkdir(path.dirname(context.output));
      await writeFile(context.output, previousPlist);
      let tokenFile;
      if (alias === "planned log directory") {
        await symlink(data, logs, "dir");
        tokenFile = path.join(data, path.basename(logFile));
      } else {
        await mkdir(logs);
        tokenFile = ["stdout", "stderr"].includes(alias) ? logFile : path.join(logs, "relay.token");
        if (alias === "shared dangling target") {
          await symlink("missing", tokenFile);
          await symlink("missing", logFile);
        } else {
          await writeFile(tokenFile, "synthetic-token\n");
          if (alias === "hard link") await link(tokenFile, logFile);
        }
      }

      const result = render(context, "monitor", { AGENT_RELAY_LOG_DIR: logs, AGENT_RELAY_TOKEN_FILE: tokenFile });
      assert.ifError(result.error);
      assert.equal(result.status, 1, result.stderr);
      assert.match(result.stderr, new RegExp(`${stream === "stderr" ? "StandardErrorPath" : "StandardOutPath"}: must differ from AGENT_RELAY_TOKEN_FILE`));
      assert.equal(await readFile(context.output, "utf8"), previousPlist);
      await assert.rejects(stat(data), { code: "ENOENT" });
      if (["shared dangling target", "planned log directory"].includes(alias)) {
        await assert.rejects(stat(tokenFile), { code: "ENOENT" });
      } else {
        assert.equal(await readFile(tokenFile, "utf8"), "synthetic-token\n");
      }
    });
  }
});

test("CLI rechecks the token path immediately before installing a monitor plist", async (t) => {
  const context = await fixture(t);
  const directory = path.dirname(context.output);
  await mkdir(directory);
  await writeFile(context.output, previousPlist);
  const tokenFile = path.join(context.temporary, "relay.token");
  const temporaryPrefix = path.join(directory, `.${path.basename(context.output)}.`);
  const hook = `
    import files from 'node:fs/promises';
    import { syncBuiltinESMExports } from 'node:module';
    const open = files.open;
    files.open = async (filename, ...args) => {
      if (filename.startsWith(${JSON.stringify(temporaryPrefix)})) {
        await files.symlink(${JSON.stringify(context.output)}, ${JSON.stringify(tokenFile)});
      }
      return open(filename, ...args);
    };
    syncBuiltinESMExports();
  `;
  const result = render(context, "monitor", {
    AGENT_RELAY_TOKEN_FILE: tokenFile,
    NODE_OPTIONS: `--import=data:text/javascript,${encodeURIComponent(hook)}`
  });
  assert.ifError(result.error);
  assert.equal(result.status, 1, result.stderr);
  assert.match(result.stderr, /output must differ from AGENT_RELAY_TOKEN_FILE/);
  assert.equal(await readFile(context.output, "utf8"), previousPlist);
  assert.deepEqual(await readdir(directory), ["rendered.plist"]);
});

test("CLI refuses to put its rendered plist at a launchd log path", async (t) => {
  for (const alias of ["stdout", "stderr", "dangling stdout link", "case-only missing output"]) await t.test(alias, async (t) => {
    const context = await fixture(t);
    const template = path.join(templateDirectory, "server.plist.template");
    const logDir = path.join(context.temporary, "logs");
    const filename = alias === "stderr" ? "server.error.log" : "server.log";
    const log = path.join(logDir, filename);
    const output = alias === "dangling stdout link" ? context.output
      : alias === "case-only missing output" ? path.join(logDir, filename.toUpperCase()) : log;
    await mkdir(logDir);
    if (alias === "dangling stdout link") await symlink(output, log);
    const filesBefore = await readdir(logDir);

    const result = render(context, "server", { AGENT_RELAY_LOG_DIR: logDir }, [template, output]);
    assert.ifError(result.error);
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, new RegExp(`output must differ from ${alias === "stderr" ? "StandardErrorPath" : "StandardOutPath"}`));
    assert.deepEqual(await readdir(logDir), filesBefore);
    await assert.rejects(stat(output), { code: "ENOENT" });
    await assert.rejects(stat(path.join(context.root, "data")), { code: "ENOENT" });
  });
});

test("CLI allows launchd logs on a separate entry after plist installation", async (t) => {
  for (const alias of ["old hard link", "output symlink to log"]) await t.test(alias, async (t) => {
    const context = await fixture(t);
    const logDir = path.join(context.temporary, "logs");
    const log = path.join(logDir, "server.log");
    await mkdir(logDir);
    await mkdir(path.dirname(context.output));
    await writeFile(log, "previous log\n");
    await (alias === "old hard link" ? link : symlink)(log, context.output);

    succeeded(render(context, "server", { AGENT_RELAY_LOG_DIR: logDir }));
    assert.equal(await readFile(log, "utf8"), "previous log\n");
    assert.notEqual((await stat(log)).ino, (await stat(context.output)).ino);
    lintPlist(t, context.output);
  });
});

test("CLI keeps launchd logs separate from monitor state, SQLite files, and JSON logs", async (t) => {
  for (const [target, field, alias] of [
    ["monitor-state.json", "StandardOutPath", "case-only absent target"],
    ["logs/monitor.log", "StandardErrorPath", "hard link"],
    ...["", "-journal", "-wal", "-shm"].map((suffix) => [`.monitor-state.json.lock.sqlite${suffix}`, "StandardOutPath", "dangling log link"])
  ]) await t.test(target, async (t) => {
    const context = await fixture(t, "project & test");
    const data = path.join(context.root, "data");
    const logDir = path.join(context.temporary, "logs");
    const log = path.join(logDir, `monitor.${field === "StandardOutPath" ? "stdout" : "stderr"}.log`);
    const targetFile = path.join(data, target);
    await mkdir(logDir);
    if (alias === "hard link") {
      await mkdir(path.dirname(targetFile), { recursive: true });
      await writeFile(targetFile, '{"status":"ok"}\n');
      await link(targetFile, log);
    } else {
      const destination = alias === "case-only absent target" ? targetFile.replace(/monitor-state\.json$/, "MONITOR-STATE.JSON") : targetFile;
      await symlink(path.relative(logDir, destination), log);
    }
    const filesBefore = await readdir(context.root);
    const result = render(context, "monitor", { AGENT_RELAY_LOG_DIR: logDir });
    const description = target.startsWith(".") ? "the monitor SQLite lock files"
      : alias === "hard link" ? "AGENT_RELAY_MONITOR_LOG" : "AGENT_RELAY_MONITOR_STATE";
    assert.ifError(result.error);
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, new RegExp(`${field}: must differ from ${description}`));
    assert.deepEqual(await readdir(context.root), filesBefore);
    if (alias === "hard link") assert.equal(await readFile(targetFile, "utf8"), '{"status":"ok"}\n');
    else await assert.rejects(stat(targetFile), { code: "ENOENT" });
    await assert.rejects(stat(context.output), { code: "ENOENT" });
  });
});

test("CLI refuses to install a plist at a monitor runtime output", async (t) => {
  for (const [target, field] of [["monitor-state.json", "AGENT_RELAY_MONITOR_STATE"], ["logs/monitor.log", "AGENT_RELAY_MONITOR_LOG"]]) {
    await t.test(target, async (t) => {
      const context = await fixture(t);
      const output = path.join(context.root, "data", target);
      const result = render(context, "monitor", {}, [path.join(templateDirectory, "monitor.plist.template"), output]);

      assert.ifError(result.error);
      assert.equal(result.status, 1, result.stderr);
      assert.match(result.stderr, new RegExp(`output must differ from ${field}`));
      assert.deepEqual(await readdir(context.root), []);
    });
  }
});

test("CLI checks custom plist paths as launchd and the monitor will read them", async (t) => {
  for (const spelling of ["relative state", "relative stdout", "CDATA state", "CDATA stdout", "hard link to state with trailing slash"]) {
    await t.test(spelling, async (t) => {
      const context = await fixture(t);
      const template = path.join(context.temporary, "custom.plist.template");
      const state = path.join(context.root, "state & check.json");
      let stateValue = "@@AGENT_RELAY_ROOT@@/state &amp; check.json";
      let logValue = stateValue;
      if (spelling === "relative state") stateValue = "state &amp; check.json";
      if (spelling === "relative stdout") logValue = "state &amp; check.json";
      if (spelling === "CDATA state") stateValue = `<![CDATA[${state}]]>`;
      if (spelling === "CDATA stdout") logValue = `<![CDATA[${state}]]>`;
      if (spelling === "hard link to state with trailing slash") {
        stateValue += path.sep;
        logValue = path.join(context.temporary, "stdout.log");
        await writeFile(state, '{"status":"ok"}\n');
        await link(state, logValue);
      }
      const filesBefore = await readdir(context.root);
      await writeFile(template, `<?xml version="1.0"?>
<plist version="1.0"><dict>
  <key>Label</key><string>com.agent-relay.custom</string>
  <key>WorkingDirectory</key><string>@@AGENT_RELAY_ROOT@@</string>
  <key>EnvironmentVariables</key><dict>
    <key>AGENT_RELAY_MONITOR_STATE</key><string>${stateValue}</string>
  </dict>
  <key>StandardOutPath</key><!-- stdout --><string>${logValue}</string>
</dict></plist>`);

      const result = render(context, "monitor", {}, [template, context.output]);
      assert.ifError(result.error);
      assert.equal(result.status, 1, result.stderr);
      assert.match(result.stderr, /StandardOutPath: must differ from AGENT_RELAY_MONITOR_STATE/);
      assert.deepEqual(await readdir(context.root), filesBefore);
      await assert.rejects(stat(context.output), { code: "ENOENT" });
    });
  }
});

test("CLI leaves planned directories uncreated when they need a file's path", async (t) => {
  for (const alias of ["output plist", "StandardOutPath"]) await t.test(alias, async (t) => {
    const context = await fixture(t);
    const logs = path.join(context.temporary, "logs");
    const output = alias === "output plist" ? logs : path.join(logs, "server.log", "rendered.plist");
    const result = render(context, "server", { AGENT_RELAY_LOG_DIR: logs }, [path.join(templateDirectory, "server.plist.template"), output]);

    assert.ifError(result.error);
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, new RegExp(`directory must differ from ${alias === "output plist" ? "the output plist" : alias}`));
    await assert.rejects(stat(logs), { code: "ENOENT" });
    assert.deepEqual(await readdir(context.root), []);
  });
});

test("CLI rejects missing and unknown placeholders before creating directories", async (t) => {
  const context = await fixture(t);
  const missing = render(context, "worker", { HOST_ID: undefined });
  assert.equal(missing.status, 1);
  assert.match(missing.stderr, /missing value for HOST_ID/);
  const template = path.join(context.temporary, "unknown.template");
  await writeFile(template, "@@AGENT_RELAY_DATA@@ @@UNKNOWN@@");
  const unknown = render(context, "server", {}, [template, context.output]);
  assert.equal(unknown.status, 1);
  assert.match(unknown.stderr, /missing value for UNKNOWN/);
  await assert.rejects(stat(path.join(context.root, "data")), { code: "ENOENT" });
  await assert.rejects(stat(path.dirname(context.output)), { code: "ENOENT" });
});

test("CLI validates inputs before mutations and preserves the installed plist on failure", async (t) => {
  const cases = [
    ["missing root", "server", { AGENT_RELAY_ROOT: undefined }, /missing value for AGENT_RELAY_ROOT/],
    ["relative root", "server", { AGENT_RELAY_ROOT: "relative" }, /AGENT_RELAY_ROOT must be an absolute path/],
    ["relative data", "server", { AGENT_RELAY_DATA: "relative" }, /AGENT_RELAY_DATA must be an absolute path/],
    ["relative logs", "server", { AGENT_RELAY_LOG_DIR: "relative" }, /AGENT_RELAY_LOG_DIR must be an absolute path/],
    ["relative node", "server", { NODE_BIN: "node" }, /NODE_BIN must be an absolute path/],
    ["relative token file", "monitor", { AGENT_RELAY_TOKEN_FILE: "relative.token" }, /AGENT_RELAY_TOKEN_FILE must be an absolute path/],
    ["empty identity", "worker", { AGENT_ID: "" }, /missing value for AGENT_ID/],
    ["identity outside Latin-1", "worker", { AGENT_ID: "worker-😀" }, /AGENT_ID must roundtrip X-Agent-ID/],
    ["identity with trailing space", "worker", { AGENT_ID: "worker " }, /AGENT_ID must roundtrip X-Agent-ID/],
    ["nested log path", "worker", { AGENT_ID: "../outside/worker" }, /AGENT_ID must not contain path separators/],
    ["backslash identity", "worker", { AGENT_ID: "nested\\worker" }, /AGENT_ID must not contain path separators/],
    ["invalid XML", "server", { AGENT_RELAY_TOKEN: "secret\u0001value" }, /invalid XML character in AGENT_RELAY_TOKEN/],
    ["invalid URL", "worker", { AGENT_RELAY_URL: "ftp://relay.example.invalid" }, /AGENT_RELAY_URL must be an HTTP or HTTPS URL/],
    ["invalid monitor URL", "monitor", { AGENT_RELAY_MONITOR_URL: "invalid" }, /AGENT_RELAY_MONITOR_URL must be an HTTP or HTTPS URL/],
    ["worker URL query", "worker", { AGENT_RELAY_URL: "https://relay.example.invalid/team?region=local" }, /AGENT_RELAY_URL must not include a query or fragment/],
    ["monitor URL fragment", "monitor", { AGENT_RELAY_MONITOR_URL: "https://relay.example.invalid/team#status" }, /AGENT_RELAY_MONITOR_URL must not include a query or fragment/],
    ["invalid port", "server", { AGENT_RELAY_PORT: "65536" }, /AGENT_RELAY_PORT must be an integer/],
    ["invalid monitor fallback port", "monitor", { AGENT_RELAY_PORT: "9188/path" }, /AGENT_RELAY_PORT must be an integer/],
    ["monitor fallback host with a path", "monitor", { AGENT_RELAY_HOST: "relay.local/path" }, /AGENT_RELAY_HOST must name a bind address/],
    ["monitor fallback host with credentials", "monitor", { AGENT_RELAY_HOST: "agent@relay.local" }, /AGENT_RELAY_HOST must name a bind address/],
    ["monitor fallback host with a port", "monitor", { AGENT_RELAY_HOST: "relay.local:80" }, /AGENT_RELAY_HOST must name a bind address/],
    ["monitor fallback IPv4 with leading zeros", "monitor", { AGENT_RELAY_HOST: "127.0.0.010" }, /set AGENT_RELAY_MONITOR_URL/],
    ["monitor fallback abbreviated IPv4", "monitor", { AGENT_RELAY_HOST: "127.1" }, /set AGENT_RELAY_MONITOR_URL/],
    ["monitor fallback hexadecimal IPv4", "monitor", { AGENT_RELAY_HOST: "0x7f000001" }, /set AGENT_RELAY_MONITOR_URL/],
    ["monitor fallback scoped IPv6", "monitor", { AGENT_RELAY_HOST: "fe80::1%lo0" }, /set AGENT_RELAY_MONITOR_URL/],
    ["invalid timeout", "worker", { AGENT_RELAY_TASK_TIMEOUT_MS: "0" }, /AGENT_RELAY_TASK_TIMEOUT_MS must be an integer/],
    ["invalid retention", "backup", { AGENT_RELAY_BACKUP_RETENTION: "1.5" }, /AGENT_RELAY_BACKUP_RETENTION must be an integer/]
  ];
  for (const [name, template, overrides, expected] of cases) {
    await t.test(name, async (t) => {
      const context = await fixture(t);
      await mkdir(path.dirname(context.output));
      await writeFile(context.output, previousPlist, { mode: 0o644 });
      await chmod(context.output, 0o644);
      const result = render(context, template, overrides);
      assert.equal(result.status, 1);
      assert.match(result.stderr, expected);
      assert.doesNotMatch(result.stderr, /secret\u0001value/);
      assert.equal(await readFile(context.output, "utf8"), previousPlist);
      assert.equal(await mode(context.output), 0o644);
      assert.deepEqual(await readdir(path.dirname(context.output)), ["rendered.plist"]);
      assert.deepEqual(await readdir(context.root), []);
    });
  }
});

test("CLI checks directory conflicts before creating any data directory", async (t) => {
  const context = await fixture(t);
  const blocked = path.join(context.temporary, "blocked");
  await writeFile(blocked, "keep");
  const result = render(context, "server", { AGENT_RELAY_LOG_DIR: path.join(blocked, "logs") });
  assert.equal(result.status, 1);
  assert.match(result.stderr, /not a directory|ENOTDIR/);
  assert.equal(await readFile(blocked, "utf8"), "keep");
  assert.deepEqual(await readdir(context.root), []);
  await assert.rejects(stat(path.dirname(context.output)), { code: "ENOENT" });
});

test("CLI validates the working directory and executable before creating runtime directories", async (t) => {
  const context = await fixture(t);
  const missing = path.join(context.temporary, "missing");
  const plainFile = path.join(context.temporary, "not-executable");
  await writeFile(plainFile, "not a directory or executable", { mode: 0o600 });
  const cases = [
    [{ AGENT_RELAY_ROOT: missing }, /ENOENT/],
    [{ AGENT_RELAY_ROOT: plainFile }, /AGENT_RELAY_ROOT must be a directory/],
    [{ NODE_BIN: missing }, /ENOENT/],
    [{ NODE_BIN: context.root }, /NODE_BIN must be a file/],
    [{ NODE_BIN: plainFile }, /EACCES/]
  ];
  for (const [overrides, expected] of cases) {
    const result = render(context, "server", overrides);
    assert.equal(result.status, 1);
    assert.match(result.stderr, expected);
    assert.deepEqual(await readdir(context.root), []);
    await assert.rejects(stat(path.dirname(context.output)), { code: "ENOENT" });
  }
});

test("CLI requires the launchd executable to run Node with SQLite", { skip: process.platform === "win32" }, async (t) => {
  const node = `'${process.execPath.replaceAll("'", "'\\''")}'`;
  for (const [name, command] of [
    ["SQLite unavailable", `exec ${node} --no-experimental-sqlite "$@"`],
    ["runtime check times out", "exec sleep 30"]
  ]) await t.test(name, async (t) => {
    const context = await fixture(t);
    const executable = path.join(context.temporary, "node-wrapper");
    await writeFile(executable, `#!/bin/sh\n${command}\n`, { mode: 0o700 });
    await mkdir(path.dirname(context.output));
    await writeFile(context.output, previousPlist, { mode: 0o644 });
    const result = render(context, "backup", { NODE_BIN: executable });
    assert.ifError(result.error);
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stderr, /NODE_BIN must run Node\.js 22\.13\.0 or newer with node:sqlite/);
    assert.equal(await readFile(context.output, "utf8"), previousPlist);
    assert.equal(await mode(context.output), 0o644);
    assert.deepEqual(await readdir(context.root), []);
  });
});

test("CLI preserves a compatible Node wrapper and probes it without relay credentials", { skip: process.platform === "win32" }, async (t) => {
  const context = await fixture(t);
  const executable = path.join(context.temporary, "node-wrapper");
  const node = `'${process.execPath.replaceAll("'", "'\\''")}'`;
  await writeFile(executable, `#!/bin/sh
printf '%s%s\n' "\${AGENT_RELAY_TOKEN+x}" "\${AGENT_RELAY_PREVIOUS_TOKEN+x}" > probe-ran
printf 'setting up wrapper\n'
exec ${node} "$@"
`, { mode: 0o700 });
  const result = render(context, "server", {
    NODE_BIN: executable, AGENT_RELAY_TOKEN: "fixture-token", AGENT_RELAY_PREVIOUS_TOKEN: "fixture-previous"
  });
  succeeded(result);
  assert.equal(result.stdout, `wrote ${context.output}\n`);
  const content = await readFile(context.output, "utf8");
  assert.ok(content.includes(`<string>${executable}</string>`));
  assert.ok(content.includes("<string>fixture-token</string>"));
  assert.ok(content.includes("<string>fixture-previous</string>"));
  assert.equal(await readFile(path.join(context.root, "probe-ran"), "utf8"), "\n");
  lintPlist(t, context.output);
});

test("CLI preserves an installed plist when the temporary write fails", { skip: process.platform === "win32" || process.getuid?.() === 0 }, async (t) => {
  const context = await fixture(t);
  const directory = path.dirname(context.output);
  await mkdir(directory, { mode: 0o700 });
  await writeFile(context.output, previousPlist, { mode: 0o644 });
  await chmod(context.output, 0o644);
  let result;
  try {
    await chmod(directory, 0o500);
    result = render(context);
  } finally {
    await chmod(directory, 0o700);
  }
  assert.equal(result.status, 1);
  assert.match(result.stderr, /EACCES/);
  assert.equal(await readFile(context.output, "utf8"), previousPlist);
  assert.equal(await mode(context.output), 0o644);
  assert.deepEqual(await readdir(directory), ["rendered.plist"]);
});

test("CLI rejects log paths launchd cannot append before replacing its plist", { skip: process.platform === "win32" || process.getuid?.() === 0 }, async (t) => {
  for (const [name, stream] of [
    ["read-only directory", "StandardOutPath"],
    ["read-only standard output", "StandardOutPath"],
    ["read-only standard error", "StandardErrorPath"]
  ]) await t.test(name, async (t) => {
    const context = await fixture(t);
    const logs = path.join(context.temporary, "logs & data");
    const agentId = 'worker@"test"';
    const log = path.join(logs, `${agentId}${stream === "StandardOutPath" ? "" : ".error"}.log`);
    await mkdir(logs, { mode: 0o700 });
    await mkdir(path.dirname(context.output));
    await writeFile(context.output, previousPlist);
    await chmod(context.output, 0o644);
    const directoryOnly = name === "read-only directory";
    if (!directoryOnly) await writeFile(log, "previous log", { mode: 0o400 });
    if (directoryOnly) await chmod(logs, 0o500);

    let result;
    try {
      result = render(context, "worker", { AGENT_RELAY_LOG_DIR: logs, AGENT_ID: agentId });
      assert.equal(await mode(logs), directoryOnly ? 0o500 : 0o700);
    } finally {
      if (directoryOnly) await chmod(logs, 0o700);
    }

    assert.ifError(result.error);
    assert.equal(result.status, 1);
    assert.match(result.stderr, new RegExp(`${stream}:.*EACCES`));
    assert.equal(await readFile(context.output, "utf8"), previousPlist);
    assert.equal(await mode(context.output), 0o644);
    assert.deepEqual(await readdir(context.root), []);
    if (directoryOnly) assert.deepEqual(await readdir(logs), []);
    else {
      assert.equal(await readFile(log, "utf8"), "previous log");
      assert.equal(await mode(log), 0o400);
    }
  });
});

test("CLI accepts appendable logs and a read-only backup data parent", { skip: process.platform === "win32" || process.getuid?.() === 0 }, async (t) => {
  const context = await fixture(t);
  const data = path.join(context.temporary, "backup data");
  const logs = path.join(context.temporary, "launchd logs");
  await mkdir(path.join(data, "backups"), { recursive: true });
  await mkdir(logs);
  const logPaths = ["backup.log", "backup.error.log"].map((name) => path.join(logs, name));
  for (const log of logPaths) await writeFile(log, "previous log", { mode: 0o640 });
  try {
    await chmod(data, 0o500);
    await chmod(logs, 0o500);
    succeeded(render(context, "backup", { AGENT_RELAY_DATA: data, AGENT_RELAY_LOG_DIR: logs }));
    assert.equal(await mode(data), 0o500);
    assert.equal(await mode(logs), 0o500);
  } finally {
    await chmod(data, 0o700);
    await chmod(logs, 0o700);
  }
  for (const log of logPaths) {
    assert.equal(await readFile(log, "utf8"), "previous log");
    assert.equal(await mode(log), 0o640);
  }
});

test("CLI checks the parent of a missing log directory before creating data", { skip: process.platform === "win32" || process.getuid?.() === 0 }, async (t) => {
  const context = await fixture(t);
  const parent = path.join(context.temporary, "log parent");
  await mkdir(parent, { mode: 0o500 });
  try {
    const result = render(context, "server", { AGENT_RELAY_LOG_DIR: path.join(parent, "missing", "logs") });
    assert.ifError(result.error);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /StandardOutPath:.*EACCES/);
    assert.deepEqual(await readdir(parent), []);
    assert.deepEqual(await readdir(context.root), []);
    await assert.rejects(stat(context.output), { code: "ENOENT" });
  } finally {
    await chmod(parent, 0o700);
  }
});

test("CLI requires custom log parents to exist or be prepared by the renderer", async (t) => {
  const context = await fixture(t);
  const template = path.join(context.temporary, "custom.plist.template");
  const missing = path.join(context.temporary, "missing", "logs");
  const targetLog = path.join(missing, "custom.log");
  const linkedLog = path.join(context.temporary, "linked.log");
  await symlink(targetLog, linkedLog);
  await mkdir(path.dirname(context.output));
  await writeFile(context.output, previousPlist);
  await chmod(context.output, 0o644);
  for (const log of [targetLog, linkedLog]) {
    await writeFile(template, `<?xml version="1.0"?>
<plist version="1.0"><dict>
  <key>Label</key><string>com.agent-relay.custom</string>
  <key>StandardOutPath</key><string>${log}</string>
  <key>StandardErrorPath</key><string>@@AGENT_RELAY_LOG_DIR@@/custom.error.log</string>
</dict></plist>`);
    const result = render(context, "server", {}, [template, context.output]);
    assert.ifError(result.error);
    assert.equal(result.status, 1);
    assert.match(result.stderr, /StandardOutPath:.*ENOENT/);
    assert.equal(await readFile(context.output, "utf8"), previousPlist);
    assert.equal(await mode(context.output), 0o644);
    assert.deepEqual(await readdir(context.root), []);
    await assert.rejects(stat(missing), { code: "ENOENT" });
  }

  succeeded(render(context, "server", { AGENT_RELAY_LOG_DIR: missing }, [template, context.output]));
  assert.equal(await mode(missing), 0o700);
  await assert.rejects(stat(targetLog), { code: "ENOENT" });
  await writeFile(targetLog, "previous log", { mode: 0o640 });
  succeeded(render(context, "server", {}, [template, context.output]));
  assert.equal(await readFile(targetLog, "utf8"), "previous log");
  assert.equal(await mode(targetLog), 0o640);
});

test("CLI checks dangling log directories against the directory creation order", { skip: process.platform === "win32" }, async (t) => {
  const context = await fixture(t);
  const target = path.join(context.temporary, "missing-logs");
  const alias = path.join(context.temporary, "logs");
  await symlink(target, alias);

  const result = render(context, "server", { AGENT_RELAY_LOG_DIR: alias });
  assert.ifError(result.error);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /ENOENT/);
  assert.deepEqual(await readdir(context.root), []);
  await assert.rejects(stat(context.output), { code: "ENOENT" });

  succeeded(render(context, "server", { AGENT_RELAY_LOG_DIR: alias, AGENT_RELAY_DATA: target }));
  assert.equal(await mode(target), 0o700);
  assert.deepEqual(await readdir(target), []);
});

test("CLI resolves relative log symlinks from the physical parent directory", { skip: process.platform === "win32" }, async (t) => {
  const context = await fixture(t);
  const template = path.join(context.temporary, "custom.plist.template");
  const realDirectory = path.join(context.temporary, "nested", "output");
  const realLogs = path.join(context.temporary, "nested", "logs");
  const unrelatedLogs = path.join(context.temporary, "logs");
  const alias = path.join(context.temporary, "output");
  const filename = path.join(alias, "stdout.log");
  await mkdir(realDirectory, { recursive: true });
  await mkdir(unrelatedLogs);
  await symlink(realDirectory, alias);
  await symlink("../logs/current.log", filename);
  await mkdir(path.dirname(context.output));
  await writeFile(context.output, previousPlist);
  await writeFile(template, `<?xml version="1.0"?>
<plist version="1.0"><dict>
  <key>Label</key><string>com.agent-relay.custom</string>
  <key>StandardOut&#80;ath</key><string >${filename}</string>
  <key>StandardErrorPath</key><string>@@AGENT_RELAY_LOG_DIR@@/custom.error.log</string>
</dict></plist>`);

  const result = render(context, "server", { AGENT_RELAY_LOG_DIR: unrelatedLogs }, [template, context.output]);
  assert.ifError(result.error);
  assert.equal(result.status, 1);
  assert.match(result.stderr, /StandardOutPath:.*ENOENT/);
  assert.equal(await readFile(context.output, "utf8"), previousPlist);
  await assert.rejects(stat(realLogs), { code: "ENOENT" });

  succeeded(render(context, "server", { AGENT_RELAY_LOG_DIR: realLogs }, [template, context.output]));
  assert.equal(await mode(realLogs), 0o700);
  await assert.rejects(stat(filename), { code: "ENOENT" });
});

test("CLI leaves an existing output directory intact when replacement fails", async (t) => {
  const context = await fixture(t);
  await mkdir(context.output, { recursive: true });
  const marker = path.join(context.output, "keep");
  await writeFile(marker, "previous output");
  const result = render(context);
  assert.equal(result.status, 1);
  assert.equal(await readFile(marker, "utf8"), "previous output");
  assert.deepEqual(await readdir(path.dirname(context.output)), ["rendered.plist"]);
  assert.deepEqual(await readdir(context.root), []);
});

test("CLI validates only values used by the chosen template", async (t) => {
  const context = await fixture(t);
  succeeded(render(context, "worker", {
    AGENT_RELAY_DATA: "unused-relative-path",
    AGENT_RELAY_LOG_DIR: path.join(context.temporary, "worker-logs"),
    AGENT_RELAY_PORT: "invalid",
    AGENT_RELAY_MONITOR_URL: "invalid",
    AGENT_RELAY_TOKEN_FILE: "unused-relative.token",
    AGENT_RELAY_PATH: "/custom/bin:/usr/bin:/bin"
  }));
  assert.ok((await readFile(context.output, "utf8")).includes("<string>/custom/bin:/usr/bin:/bin</string>"));
  assert.deepEqual(await readdir(context.root), []);
  lintPlist(t, context.output);
});

test("CLI reports usage and missing templates without creating output", async (t) => {
  const context = await fixture(t);
  for (const args of [[], ["template"], ["template", "output", "extra"], ["", context.output], ["template", ""]]) {
    const result = render(context, "server", {}, args);
    assert.equal(result.status, 2);
    assert.match(result.stderr, /usage: node scripts\/render-launchd.mjs TEMPLATE OUTPUT/);
  }
  const result = render(context, "missing");
  assert.equal(result.status, 1);
  assert.match(result.stderr, /ENOENT/);
  assert.deepEqual(await readdir(context.root), []);
  await assert.rejects(stat(path.dirname(context.output)), { code: "ENOENT" });
});
