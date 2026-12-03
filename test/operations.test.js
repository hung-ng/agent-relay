import test from "node:test";
import assert from "node:assert/strict";
import { access, chmod, link, mkdir, mkdtemp, open, readFile, readdir, realpath, rename, rm, stat, symlink, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createServer } from "../src/server.js";
import { Store } from "../src/store.js";
import { DatabaseSync } from "node:sqlite";
import { fork, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath, pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { backupDatabase } from "../scripts/backup-db.mjs";
import { checkRelay, runMonitor } from "../scripts/monitor-relay.mjs";

function backupPreloadEnv(hook) {
  const preload = `
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { DatabaseSync } from 'node:sqlite';
import { renameSync, symlinkSync, truncateSync, writeFileSync, writeSync } from 'node:fs';
import fs from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import path from 'node:path';
if (typeof process.send === 'function') {
  ${hook}
  syncBuiltinESMExports();
}
`;
  return { ...process.env, NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=data:text/javascript,${encodeURIComponent(preload)}`.trim() };
}

async function backupWithPreload(options, hook) {
  const original = process.env.NODE_OPTIONS;
  process.env.NODE_OPTIONS = backupPreloadEnv(hook).NODE_OPTIONS;
  try {
    return await backupDatabase(options);
  } finally {
    if (original === undefined) delete process.env.NODE_OPTIONS;
    else process.env.NODE_OPTIONS = original;
  }
}

async function pauseBackupAtPublication(t, { dbPath, backupDir, stamp, afterLink = false }) {
  const env = backupPreloadEnv(`
const link = fs.link;
fs.link = async (source, destination) => {
  if (source.endsWith('.db.partial')) {
    if (${afterLink}) await link(source, destination);
    writeSync(1, String(process.pid));
    Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
    if (${afterLink}) return;
  }
  return link(source, destination);
};
`);
  const child = spawn(process.execPath, ["--input-type=module", "-e", `
const { backupDatabase } = await import(process.argv[1]);
await backupDatabase({ dbPath: process.argv[2], backupDir: process.argv[3], clock: () => new Date(process.argv[4]) });
`, new URL("../scripts/backup-db.mjs", import.meta.url).href, dbPath, backupDir, stamp], { env, stdio: ["ignore", "pipe", "pipe"] });
  const exited = once(child, "exit");
  let stderr = "";
  child.stderr.on("data", (data) => { stderr += data; });
  let workerPid;
  const kill = () => {
    if (workerPid) {
      process.kill(workerPid, "SIGKILL");
      workerPid = null;
    }
  };
  t.after(async () => {
    if (workerPid) kill();
    else if (workerPid === undefined && child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exited;
  });
  const [ready] = await Promise.race([
    once(child.stdout, "data", { signal: AbortSignal.timeout(2000) }),
    exited.then(([code, signal]) => { throw new Error(`backup exited before publication: ${code ?? signal}\n${stderr}`); })
  ]);
  assert.match(ready.toString(), /^\d+$/);
  workerPid = Number(ready);
  return { kill, exited };
}

test("backs up SQLite data, prunes old snapshots, and preserves manual copies", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "agent-relay.db");
  const backupDir = path.join(root, "backups");
  const store = new Store(dbPath);
  store.registerAgent({ id: "probe@test", hostId: "test", capabilities: ["network.probe"] });
  store.close();

  const first = await backupDatabase({ dbPath, backupDir, retention: 2, clock: () => new Date("2026-10-17T12:00:00.000Z") });
  await chmod(first.path, 0o644);
  const manualCopy = "agent-relay-20261017.db";
  const manualPath = path.join(backupDir, manualCopy);
  const manualContents = await readFile(first.path);
  await writeFile(manualPath, manualContents, { mode: 0o600 });
  const second = await backupDatabase({ dbPath, backupDir, retention: 2, clock: () => new Date("2026-10-17T12:00:01.000Z") });
  assert.equal((await stat(first.path)).mode & 0o777, 0o600);
  const final = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-17T12:00:02.000Z") });
  const files = await readdir(backupDir);

  assert.equal(first.integrity, "ok");
  assert.equal(second.integrity, "ok");
  assert.deepEqual(files.filter((name) => name.endsWith(".db")).sort(), [manualCopy, path.basename(final.path)].sort());
  assert.deepEqual(await readFile(manualPath), manualContents);
  assert.equal(final.integrity, "ok");
  assert.ok((await stat(final.path)).size > 0);
  assert.equal((await stat(final.path)).mode & 0o777, 0o600);
});

test("a backup rejects a missing source without creating an empty database", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-missing-backup-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "missing.db");
  const backupDir = path.join(root, "backups");
  await assert.rejects(backupDatabase({ dbPath, backupDir }), /unable to open database/);
  await assert.rejects(access(dbPath), { code: "ENOENT" });
  assert.deepEqual(await readdir(backupDir), []);
});

test("backups use literal filesystem names for relative paths beginning with file:", { skip: process.platform === "win32" }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-uri-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const [filename, value] of [["relay.db", 42], ["file:relay.db", 43]]) {
    const database = new DatabaseSync(path.join(root, filename));
    try {
      database.exec("CREATE TABLE samples(value)");
      database.prepare("INSERT INTO samples VALUES (?)").run(value);
    } finally { database.close(); }
  }
  const alternateDirectory = path.join(root, "snapshots");
  await mkdir(alternateDirectory);
  const script = new URL("../scripts/backup-db.mjs", import.meta.url).href;
  const childCode = `
const { backupDatabase } = await import(process.argv[1]);
const [source, backupDir, mode] = process.argv.slice(2);
const dbPath = mode === "buffer" ? Buffer.from(source) : source;
console.log(JSON.stringify(await backupDatabase({ dbPath, backupDir })));
`;
  const cases = [
    ["destination directory", "relay.db", "file:snapshots", "string", 42],
    ["source string", "file:relay.db", "backups-string", "string", 43],
    ["source buffer", "file:relay.db", "backups-buffer", "buffer", 43]
  ];
  for (const [name, filename, backupDir, mode, expected] of cases) await t.test(name, async () => {
    const child = spawnSync(process.execPath, ["--input-type=module", "-e", childCode, script, filename, backupDir, mode], {
      cwd: root, encoding: "utf8", timeout: 5000
    });
    assert.ifError(child.error);
    assert.equal(child.status, 0, child.stderr);
    const result = JSON.parse(child.stdout);
    assert.equal(result.integrity, "ok");
    assert.equal(path.dirname(result.path), backupDir);
    const snapshot = new DatabaseSync(path.join(root, result.path), { readOnly: true });
    try { assert.equal(snapshot.prepare("SELECT value FROM samples").get().value, expected); }
    finally { snapshot.close(); }
    assert.deepEqual(await readdir(alternateDirectory), []);
  });
});

test("relay startup reads and writes the configured literal database filename", { skip: process.platform === "win32" }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-store-uri-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  for (const [name, id] of [["relay.db", "decoy@test"], ["file:relay.db", "literal@test"], [":memory:", "buffer@test"]]) {
    const store = new Store(path.join(root, name));
    try { store.registerAgent({ id, hostId: "test" }); }
    finally { store.close(); }
  }
  const serverScript = new URL("../src/server.js", import.meta.url).href;
  const storeScript = new URL("../src/store.js", import.meta.url).href;
  const childCode = `
const [serverScript, storeScript, filename, mode] = process.argv.slice(1);
const { createServer } = await import(serverScript);
const { Store } = await import(storeScript);
const app = mode === "server" ? createServer({ dbPath: filename, token: "", previousToken: "" }) : null;
const store = app?.store ?? new Store(Buffer.from(filename));
try {
  console.log(JSON.stringify(store.listAgents().map(({ id }) => id)));
  store.registerAgent({ id: "new@test", hostId: "test" });
} finally {
  if (app) app.close();
  else store.close();
}
`;
  for (const [mode, filename, original] of [
    ["server", "file:relay.db", "literal@test"],
    ["store", ":memory:", "buffer@test"]
  ]) await t.test(filename, async () => {
    const child = spawnSync(process.execPath, ["--input-type=module", "-e", childCode, serverScript, storeScript, filename, mode], {
      cwd: root, encoding: "utf8", timeout: 5000
    });
    assert.ifError(child.error);
    assert.equal(child.status, 0, child.stderr);
    assert.deepEqual(JSON.parse(child.stdout), [original]);
    const persisted = new Store(path.join(root, filename));
    try { assert.deepEqual(persisted.listAgents().map(({ id }) => id).sort(), [original, "new@test"].sort()); }
    finally { persisted.close(); }
  });
  const decoy = new Store(path.join(root, "relay.db"));
  try { assert.deepEqual(decoy.listAgents().map(({ id }) => id), ["decoy@test"]); }
  finally { decoy.close(); }
});

test("a backup reads committed WAL rows through the source path or a symlink and rejects hard links", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-wal-alias-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const symbolicPath = path.join(root, "symbolic.db");
  const hardPath = path.join(root, "hard.db");
  const script = fileURLToPath(new URL("../scripts/backup-db.mjs", import.meta.url));
  const runBackup = (source) => spawnSync(process.execPath, [script], {
    env: { ...process.env, AGENT_RELAY_DB: source, AGENT_RELAY_BACKUP_DIR: backupDir, AGENT_RELAY_BACKUP_RETENTION: "1" },
    encoding: "utf8", timeout: 5000
  });

  const initial = new Store(dbPath);
  try { initial.registerAgent({ id: "checkpointed", hostId: "test" }); }
  finally { initial.close(); }
  const live = new Store(dbPath);
  try {
    live.registerAgent({ id: "only-in-wal", hostId: "test" });
    assert.ok((await stat(`${dbPath}-wal`)).size > 0);
    await symlink(dbPath, symbolicPath);

    let latest;
    for (const sourcePath of [dbPath, symbolicPath]) {
      const child = runBackup(sourcePath);
      assert.ifError(child.error);
      assert.equal(child.status, 0, child.stderr);
      latest = JSON.parse(child.stdout).path;
      const snapshot = new DatabaseSync(latest, { readOnly: true });
      try {
        assert.deepEqual(snapshot.prepare("SELECT id FROM agents ORDER BY id").all().map(({ id }) => id), ["checkpointed", "only-in-wal"]);
      } finally { snapshot.close(); }
    }

    const previous = await readFile(latest);
    const previousFiles = (await readdir(backupDir)).sort();
    await link(dbPath, hardPath);
    const child = runBackup(hardPath);
    assert.ifError(child.error);
    assert.equal(child.status, 1, child.stdout || child.stderr);
    assert.match(child.stderr, /cannot back up a WAL database with multiple hard links/);
    for (const source of [pathToFileURL(hardPath), Buffer.from(hardPath)]) {
      await assert.rejects(backupDatabase({ dbPath: source, backupDir, retention: 1 }),
        /cannot back up a WAL database with multiple hard links/);
    }
    assert.deepEqual((await readdir(backupDir)).sort(), previousFiles);
    assert.deepEqual(await readFile(latest), previous);
    await assert.rejects(access(`${hardPath}-wal`), { code: "ENOENT" });
    await assert.rejects(access(`${hardPath}-shm`), { code: "ENOENT" });
    assert.deepEqual(live.listAgents().map(({ id }) => id), ["checkpointed", "only-in-wal"]);
  } finally { live.close(); }
});

test("a backup rejects a hard-linked source that switches to WAL during backup", async (t) => {
  for (const stage of ["before opening source", "before copying source"]) await t.test(stage, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-wal-transition-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const dbPath = path.join(root, "relay.db");
    const hardPath = path.join(root, "hard.db");
    const backupDir = path.join(root, "backups");
    const database = new DatabaseSync(dbPath);
    try { database.exec("CREATE TABLE samples(value); INSERT INTO samples VALUES ('checkpointed')"); }
    finally { database.close(); }
    const previous = await backupDatabase({
      dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z")
    });
    await link(dbPath, hardPath);

    const writerCode = `
        import { DatabaseSync } from "node:sqlite";
        const database = new DatabaseSync(process.argv[1]);
        database.exec("PRAGMA journal_mode = WAL; INSERT INTO samples VALUES ('only-in-wal')");
        // Leave the committed row in the WAL by exiting without closing the connection.
        process.exit(0);
    `;
    const switchToWal = `
    function switchToWal() {
      const writer = spawnSync(process.execPath, ["--input-type=module", "-e", ${JSON.stringify(writerCode)}, ${JSON.stringify(dbPath)}], {
        encoding: "utf8", timeout: 2000
      });
      assert.ifError(writer.error);
      assert.equal(writer.status, 0, writer.stderr);
    }
    `;
    const hook = stage === "before opening source" ? `
      const originalStat = fs.stat;
      let sourceStats = 0;
      fs.stat = async (filename, ...options) => {
        // The third stat revalidates the source after reading its header.
        if (filename === ${JSON.stringify(hardPath)} && ++sourceStats === 3) switchToWal();
        return originalStat(filename, ...options);
      };
    ` : `
      const originalOpen = fs.open;
      fs.open = async (filename, flags, ...options) => {
        if (typeof filename === "string" && filename.endsWith(".db.partial") && flags === "wx") switchToWal();
        return originalOpen(filename, flags, ...options);
      };
    `;
    await assert.rejects(backupWithPreload({
      dbPath: hardPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
    }, switchToWal + hook), /cannot back up a WAL database with multiple hard links/);
    assert.ok((await stat(`${dbPath}-wal`)).size > 0);
    assert.deepEqual((await readdir(backupDir)).filter((name) => /\.db(?:\.partial)?$/.test(name)),
      [path.basename(previous.path)]);
  });
});

test("backup keeps the previous snapshot if the new snapshot cannot be flushed", async (t) => {
  const cases = [["snapshot file", false]];
  if (["darwin", "linux"].includes(process.platform)) {
    cases.push(["backup directory", false], ["backup directory", true]);
  }

  for (const [target, repeatsTimestamp] of cases) {
    await t.test(repeatsTimestamp ? `${target} with the previous timestamp` : target, async (t) => {
      const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-sync-"));
      t.after(() => rm(root, { recursive: true, force: true }));
      const dbPath = path.join(root, "relay.db");
      const backupDir = path.join(root, "backups");
      new Store(dbPath).close();
      const previous = await backupDatabase({
        dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z")
      });
      const previousContents = await readFile(previous.path);
      const store = new Store(dbPath);
      store.registerAgent({ id: "new-worker", hostId: "host" });
      store.close();
      const targetCondition = target === "snapshot file" ? 'filename.endsWith(".db.partial")' : 'filename === "."';
      const hook = `
      const open = fs.open;
      fs.open = async (filename, ...options) => {
        const handle = await open(filename, ...options);
        if (typeof filename === "string" && ${targetCondition}) {
          handle.sync = async () => { throw new Error(${JSON.stringify(`${target} sync failed`)}); };
        }
        return handle;
      };
      `;
      await assert.rejects(backupWithPreload({
        dbPath, backupDir, retention: 1,
        clock: () => new Date(repeatsTimestamp ? "2026-10-20T12:00:00.000Z" : "2026-10-21T12:00:00.000Z")
      }, hook), { message: `${target} sync failed` });

      assert.ok((await readFile(previous.path)).equals(previousContents), "previous snapshot content changed");
      assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".partial")), []);
    });
  }
});

test("repeated backup timestamps use distinct snapshot names", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-repeated-timestamp-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  new Store(dbPath).close();
  const options = { dbPath, backupDir, retention: 3, clock: () => new Date("2026-10-20T23:59:59.999Z") };
  const backups = [];
  for (let index = 0; index < 3; index++) backups.push(await backupDatabase(options));

  const expected = ["agent-relay-20261020T235959999Z.db", "agent-relay-20261021T000000000Z.db", "agent-relay-20261021T000000001Z.db"];
  assert.deepEqual(backups.map(({ path: filename }) => path.basename(filename)), expected);
  assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".db")).sort(), expected);
});

test("backup preserves a snapshot that arrives during copying", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-collision-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  new Store(dbPath).close();
  const previous = await backupDatabase({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z")
  });
  const previousContents = await readFile(previous.path);
  const store = new Store(dbPath);
  store.registerAgent({ id: "new-worker", hostId: "host" });
  store.close();

  const stamp = "2026-10-21T12:00:00.000Z";
  const competing = path.join(backupDir, "agent-relay-20261021T120000000Z.db");
  const options = { dbPath, backupDir, retention: 1, clock: () => new Date(stamp) };
  await assert.rejects(backupWithPreload(options, `
    const open = fs.open;
    fs.open = async (filename, ...options) => {
      const handle = await open(filename, ...options);
      if (typeof filename === "string" && filename.endsWith(".db.partial")) {
        const sync = handle.sync.bind(handle);
        handle.sync = async () => {
          await sync();
          await fs.copyFile(${JSON.stringify(previous.path)}, ${JSON.stringify(competing)});
        };
      }
      return handle;
    };
  `), /backup destination already exists/);

  assert.deepEqual(await readFile(previous.path), previousContents);
  assert.deepEqual(await readFile(competing), previousContents);
  assert.deepEqual((await readdir(backupDir)).sort(), [
    ".backup-lock.sqlite", path.basename(previous.path), path.basename(competing)
  ]);

  const retry = await backupDatabase({ ...options, retention: 3 });
  assert.equal(path.basename(retry.path), "agent-relay-20261021T120000001Z.db");
  assert.deepEqual(await readFile(competing), previousContents);
});

test("backup skips retention if its published snapshot is replaced", async (t) => {
  const cases = [
    ["after linking", `
      const link = fs.link;
      fs.link = async (source, destination) => {
        await link(source, destination);
        if (source.endsWith(".db.partial")) await replaceSnapshot();
      };
    `],
    ["during the retention scan", `
      const readdir = fs.readdir;
      fs.readdir = async (...args) => {
        const entries = await readdir(...args);
        if (entries.some((entry) => entry.name === publishedName)) await replaceSnapshot();
        return entries;
      };
    `]
  ];
  for (const [name, hook] of cases) await t.test(name, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-publication-replaced-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const dbPath = path.join(root, "relay.db");
    const backupDir = path.join(root, "backups");
    new Store(dbPath).close();
    const previous = await backupDatabase({
      dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z")
    });
    const existing = await readFile(previous.path);
    const store = new Store(dbPath);
    store.registerAgent({ id: "new-worker", hostId: "host" });
    store.close();
    const publishedName = "agent-relay-20261021T120000000Z.db";
    await assert.rejects(backupWithPreload({
      dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
    }, `
      const publishedName = ${JSON.stringify(publishedName)};
      const replaceSnapshot = async () => {
        const replacement = "replacement.db";
        await fs.copyFile(${JSON.stringify(previous.path)}, replacement);
        await fs.rename(replacement, publishedName);
      };
      ${hook}
    `), /published snapshot was replaced during backup/);

    assert.deepEqual(await readFile(previous.path), existing);
    assert.deepEqual(await readFile(path.join(backupDir, publishedName)), existing);
  });
});

test("an empty source file cannot displace the last backup", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-empty-backup-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const store = new Store(dbPath);
  store.registerAgent({ id: "worker", hostId: "host" });
  store.close();
  const first = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  const snapshot = await readFile(first.path);

  await writeFile(dbPath, "");
  await assert.rejects(backupDatabase({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
  }), /source database file is empty/);

  assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".db")), [path.basename(first.path)]);
  assert.deepEqual(await readFile(first.path), snapshot);
});

test("a source truncated during backup cannot displace the last copy", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-truncated-backup-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const store = new Store(dbPath);
  store.registerAgent({ id: "worker", hostId: "host" });
  store.close();
  const initial = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  await assert.rejects(backupWithPreload({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
  }, `
  const exec = DatabaseSync.prototype.exec;
  DatabaseSync.prototype.exec = function (sql) {
    if (sql.startsWith("VACUUM INTO ")) truncateSync(${JSON.stringify(dbPath)});
    return exec.call(this, sql);
  };
  `));

  assert.deepEqual((await readdir(backupDir)).filter((name) => !name.startsWith(".")), [path.basename(initial.path)]);
  const snapshot = new DatabaseSync(initial.path, { readOnly: true });
  try { assert.equal(snapshot.prepare("SELECT id FROM agents").get().id, "worker"); }
  finally { snapshot.close(); }
});

test("truncating a schema-free database during backup preserves the last copy", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-empty-schema-backup-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const database = new DatabaseSync(dbPath);
  database.exec("PRAGMA user_version = 1");
  database.close();
  const initial = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  await assert.rejects(backupWithPreload({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
  }, `
  const exec = DatabaseSync.prototype.exec;
  DatabaseSync.prototype.exec = function (sql) {
    if (sql.startsWith("VACUUM INTO ")) truncateSync(${JSON.stringify(dbPath)});
    return exec.call(this, sql);
  };
  `), /source database file is empty/);
  assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".db")), [path.basename(initial.path)]);
});

test("a replaced source path cannot cause retention to unlink the original source", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-replaced-backup-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  await mkdir(backupDir);
  const original = path.join(backupDir, "agent-relay-20261019T120000000Z.db");
  const replacement = path.join(root, "restored.db");
  for (const filename of [original, replacement]) {
    const database = new DatabaseSync(filename);
    try { database.exec("CREATE TABLE samples(value)"); }
    finally { database.close(); }
  }
  await link(original, dbPath);
  const before = await readFile(original);
  const initial = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  await assert.rejects(backupWithPreload({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
  }, `
  const exec = DatabaseSync.prototype.exec;
  DatabaseSync.prototype.exec = function (sql) {
    if (sql.includes("BEGIN EXCLUSIVE")) renameSync(${JSON.stringify(replacement)}, ${JSON.stringify(dbPath)});
    return exec.call(this, sql);
  };
  `), /source database was replaced during backup/);
  assert.deepEqual(await readFile(original), before);
  assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".db")).sort(),
    [path.basename(original), path.basename(initial.path)].sort());
});

test("retention preserves a source restored from an older backup during publish", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-restored-backup-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  new Store(dbPath).close();
  const previous = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  await assert.rejects(backupWithPreload({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
  }, `
  const link = fs.link;
  fs.link = async (source, destination) => {
    await link(source, destination);
    if (source.endsWith(".db.partial")) {
      await fs.rename(${JSON.stringify(dbPath)}, ${JSON.stringify(`${dbPath}.old`)});
      await fs.symlink(${JSON.stringify(previous.path)}, ${JSON.stringify(dbPath)});
    }
  };
  `), /source database was replaced during backup/);
  assert.equal((await stat(dbPath)).ino, (await stat(previous.path)).ino);
});

test("backup preserves both directories when its destination is retargeted during copying", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-retarget-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const originalDir = path.join(root, "first-volume");
  const otherDir = path.join(root, "second-volume");
  await mkdir(originalDir);
  await mkdir(otherDir);
  await symlink(originalDir, backupDir);
  const partialName = "agent-relay-20261021T120000000Z.db.partial";
  const foreignPartial = path.join(otherDir, partialName);
  for (const [filename, value] of [[dbPath, 42], [foreignPartial, 99]]) {
    const database = new DatabaseSync(filename);
    try {
      database.exec("CREATE TABLE samples(value)");
      database.prepare("INSERT INTO samples VALUES (?)").run(value);
    } finally { database.close(); }
  }
  const previous = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  const previousName = path.basename(previous.path);
  const previousContents = await readFile(previous.path);
  const foreignContents = await readFile(foreignPartial);
  await assert.rejects(backupWithPreload({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
  }, `
  const exec = DatabaseSync.prototype.exec;
  DatabaseSync.prototype.exec = function (sql) {
    const result = exec.call(this, sql);
    if (sql.startsWith("VACUUM INTO ")) {
      const nextLink = ${JSON.stringify(`${backupDir}.next`)};
      symlinkSync(${JSON.stringify(otherDir)}, nextLink);
      renameSync(nextLink, ${JSON.stringify(backupDir)});
    }
    return result;
  };
  `), /backup directory was replaced during backup/);

  assert.deepEqual(await readdir(otherDir), [partialName]);
  assert.deepEqual(await readFile(foreignPartial), foreignContents);
  assert.deepEqual(await readFile(path.join(originalDir, previousName)), previousContents);
  assert.deepEqual((await readdir(originalDir)).sort(), [".backup-lock.sqlite", previousName]);
});

test("backup never publishes to a physical directory swapped during publication", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-directory-swap-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const movedDir = path.join(root, "moved-backups");
  const replacementDir = path.join(root, "replacement-backups");
  new Store(dbPath).close();
  const previous = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  const previousContents = await readFile(previous.path);
  const partialName = "agent-relay-20261021T120000000Z.db.partial";
  await mkdir(replacementDir);
  await writeFile(path.join(replacementDir, partialName), "decoy partial");
  await writeFile(path.join(replacementDir, path.basename(previous.path)), "decoy previous");

  await assert.rejects(backupWithPreload({
    dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-21T12:00:00.000Z")
  }, `
  const link = fs.link;
  fs.link = async (source, destination) => {
    if (source.endsWith(".db.partial")) {
      await fs.rename(${JSON.stringify(backupDir)}, ${JSON.stringify(movedDir)});
      await fs.rename(${JSON.stringify(replacementDir)}, ${JSON.stringify(backupDir)});
    }
    return link(source, destination);
  };
  `), /backup directory was replaced during backup/);

  const previousName = path.basename(previous.path);
  assert.deepEqual(await readFile(path.join(movedDir, previousName)), previousContents);
  assert.deepEqual((await readdir(backupDir)).sort(), [previousName, partialName]);
  assert.equal(await readFile(path.join(backupDir, previousName), "utf8"), "decoy previous");
  assert.equal(await readFile(path.join(backupDir, partialName), "utf8"), "decoy partial");
});

test("recovers a backup lock left by a dead process", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-lock-"));
  const dbPath = path.join(root, "agent-relay.db");
  const backupDir = path.join(root, "backups");
  const store = new Store(dbPath);
  store.close();
  await mkdir(backupDir, { recursive: true });
  await writeFile(path.join(backupDir, ".backup.lock"), "99999999\n");

  const result = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-17T12:00:00.000Z") });
  assert.equal(result.integrity, "ok");
  await rm(root, { recursive: true, force: true });
});

test("a stale PID marker cannot block backups when its PID belongs to a live unrelated process", { timeout: 5000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-reused-pid-"));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const store = new Store(dbPath);
  store.close();
  await mkdir(backupDir);
  const child = spawn(process.execPath, ["-e", "process.stdout.write('ready'); setInterval(() => {}, 1000);"], { stdio: ["ignore", "pipe", "pipe"] });
  const exited = once(child, "exit");
  t.after(async () => {
    if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await exited;
    await rm(root, { recursive: true, force: true });
  });
  await once(child.stdout, "data", { signal: AbortSignal.timeout(2000) });
  for (const stamp of ["2026-10-21T12:00:00.000Z", "2026-10-22T12:00:00.000Z"]) {
    await writeFile(path.join(backupDir, ".backup.lock"), `${child.pid}\n`, { mode: 0o600 });
    const result = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date(stamp) });
    assert.equal(result.integrity, "ok");
    assert.ok((await stat(result.path)).size > 0);
  }
});

test("a backup cleans partial snapshots from repeated crashes and preserves unrelated files", { timeout: 10000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-partials-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const source = new DatabaseSync(dbPath);
  source.exec("CREATE TABLE samples (payload BLOB); INSERT INTO samples VALUES (zeroblob(262144));");
  source.close();
  await chmod(dbPath, 0o600);
  const original = await readFile(dbPath);
  await mkdir(backupDir, { mode: 0o700 });
  const unrelated = ["notes.partial", "agent-relay-manual.db.partial", "agent-relay-123.db.partial", "agent-relay-20261019T120000000Z.db.partial.keep", "unrelated.db"];
  for (const name of unrelated) await writeFile(path.join(backupDir, name), name, { mode: 0o600 });
  const directory = "agent-relay-20261018T120000000Z.db.partial";
  await mkdir(path.join(backupDir, directory));

  for (const day of [20, 21]) {
    const { kill, exited } = await pauseBackupAtPublication(t, { dbPath, backupDir, stamp: `2026-10-${day}T12:00:00.000Z` });
    const partialPath = path.join(backupDir, `agent-relay-202610${day}T120000000Z.db.partial`);
    assert.ok((await stat(partialPath)).size >= 262144);
    assert.equal((await stat(partialPath)).mode & 0o777, 0o600);
    kill();
    await exited;
  }

  const result = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-22T12:00:00.000Z") });
  const files = await readdir(backupDir);
  assert.deepEqual(files.filter((name) => name.endsWith(".db.partial")), ["agent-relay-123.db.partial", directory, "agent-relay-manual.db.partial"]);
  assert.deepEqual(files.filter((name) => /^agent-relay-[0-9TZ]+\.db$/.test(name)), [path.basename(result.path)]);
  for (const name of unrelated) assert.equal(await readFile(path.join(backupDir, name), "utf8"), name);
  assert.ok((await stat(path.join(backupDir, directory))).isDirectory());
  assert.deepEqual(await readFile(dbPath), original);
  assert.equal(result.integrity, "ok");
  assert.equal((await stat(result.path)).mode & 0o777, 0o600);
  assert.equal((await stat(path.join(backupDir, ".backup-lock.sqlite"))).mode & 0o777, 0o600);
  assert.equal((await stat(backupDir)).mode & 0o777, 0o700);
});

test("a backup cleans abandoned partial snapshot journals", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-journals-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  new Store(dbPath).close();
  await mkdir(backupDir);
  const abandoned = [
    "agent-relay-20261020T120000000Z.db.partial",
    "agent-relay-20261020T120000000Z.db.partial-journal",
    "agent-relay-20261021T120000000Z.db.partial-journal"
  ];
  const unrelated = [
    "agent-relay-20261020T120000000Z.db-journal",
    "agent-relay-20261020T120000000Z.db.partial-journal.keep",
    "agent-relay-manual.db.partial-journal"
  ];
  for (const name of [...abandoned, ...unrelated]) await writeFile(path.join(backupDir, name), name);

  const result = await backupDatabase({ dbPath, backupDir, clock: () => new Date("2026-10-22T12:00:00.000Z") });

  assert.equal(result.integrity, "ok");
  for (const name of abandoned) await assert.rejects(access(path.join(backupDir, name)), { code: "ENOENT" });
  for (const name of unrelated) assert.equal(await readFile(path.join(backupDir, name), "utf8"), name);
});

test("backup cleanup preserves files swapped into a candidate path", async (t) => {
  for (const [name, suffix, retention] of [
    ["abandoned partial", ".partial", 1], ["abandoned journal", ".partial-journal", 1],
    ["pruned backup", "", 1], ["retained backup", "", 2]
  ]) await t.test(name, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-candidate-replaced-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const dbPath = path.join(root, "relay.db");
    const backupDir = path.join(root, "backups");
    new Store(dbPath).close();
    await mkdir(backupDir);
    const filename = `agent-relay-20261020T120000000Z.db${suffix}`;
    const candidate = path.join(backupDir, filename);
    const moved = path.join(root, "original");
    const replacement = path.join(root, "replacement");
    await writeFile(candidate, "original");
    await writeFile(replacement, "replacement");
    await chmod(replacement, 0o644);
    const originalReplacement = await stat(replacement, { bigint: true });

    const result = await backupWithPreload({
      dbPath, backupDir, retention, clock: () => new Date("2026-10-22T12:00:00.000Z")
    }, `
      let replaced = false;
      for (const method of ['stat', 'lstat']) {
        const inspect = fs[method];
        fs[method] = async (filename, ...args) => {
          const result = await inspect(filename, ...args);
          if (!replaced && filename === ${JSON.stringify(filename)}) {
            replaced = true;
            await fs.rename(filename, ${JSON.stringify(moved)});
            if (${retention === 2}) await fs.symlink(${JSON.stringify(replacement)}, filename);
            else await fs.rename(${JSON.stringify(replacement)}, filename);
          }
          return result;
        };
      }
    `);

    assert.equal(result.integrity, "ok");
    assert.equal(result.removed.includes(filename), false);
    assert.equal(await readFile(moved, "utf8"), "original");
    assert.equal(await readFile(candidate, "utf8"), "replacement");
    const current = await stat(candidate, { bigint: true });
    assert.equal(current.ino, originalReplacement.ino);
    assert.equal(current.mode & 0o777n, 0o644n);
  });
});

test("retention keeps the next snapshot when it cannot verify its selected predecessor", async (t) => {
  for (const change of ["disappears during chmod", "becomes a symlink during chmod", "disappears before pruning", "cannot be opened"]) {
    await t.test(change, async (t) => {
      const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-retained-backup-changed-"));
      t.after(() => rm(root, { recursive: true, force: true }));
      const dbPath = path.join(root, "relay.db");
      const backupDir = path.join(root, "backups");
      new Store(dbPath).close();
      const options = { dbPath, backupDir, retention: 2 };
      const older = await backupDatabase({ ...options, clock: () => new Date("2026-10-20T12:00:00.000Z") });
      const retained = await backupDatabase({ ...options, clock: () => new Date("2026-10-21T12:00:00.000Z") });
      const olderContents = await readFile(older.path);
      const replacement = path.join(root, "replacement");
      const moved = path.join(root, "moved");
      await writeFile(replacement, "replacement");
      await chmod(replacement, 0o644);
      await chmod(retained.path, 0o644);

      const result = await backupWithPreload({ ...options, clock: () => new Date("2026-10-22T12:00:00.000Z") }, `
        const target = ${JSON.stringify(path.basename(retained.path))};
        let checkedPermissions = false;
        let moved = false;
        const swap = async () => {
          if (moved) return;
          await fs.rename(target, ${JSON.stringify(moved)});
          if (${change === "becomes a symlink during chmod"}) await fs.symlink(${JSON.stringify(replacement)}, target);
          moved = true;
        };
        const onChmod = async () => {
          checkedPermissions = true;
          if (${change !== "disappears before pruning"}) await swap();
        };
        const chmod = fs.chmod;
        fs.chmod = async (filename, mode) => {
          if (filename === target) await onChmod();
          return chmod(filename, mode);
        };
        const open = fs.open;
        fs.open = async (filename, ...args) => {
          if (${change === "cannot be opened"} && filename === target) throw Object.assign(new Error("permission denied"), { code: "EACCES" });
          const handle = await open(filename, ...args);
          if (filename === target) {
            const chmod = handle.chmod.bind(handle);
            handle.chmod = async (mode) => {
              await onChmod();
              return chmod(mode);
            };
          }
          return handle;
        };
        const lstat = fs.lstat;
        fs.lstat = async (filename, ...args) => {
          if (${change === "disappears before pruning"} && checkedPermissions && filename === "agent-relay-20261022T120000000Z.db") await swap();
          return lstat(filename, ...args);
        };
      `);

      assert.equal(result.integrity, "ok");
      assert.deepEqual(result.removed, []);
      assert.deepEqual(await readFile(older.path), olderContents);
      assert.ok((await stat(change === "cannot be opened" ? retained.path : moved)).isFile());
      assert.equal((await stat(replacement)).mode & 0o777, 0o644);
    });
  }
});

test("retention checks the source again before changing snapshot permissions", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-retained-backup-source-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  new Store(dbPath).close();
  const options = { dbPath, backupDir, retention: 2 };
  const previous = await backupDatabase({ ...options, clock: () => new Date("2026-10-21T12:00:00.000Z") });
  await chmod(previous.path, 0o644);

  await assert.rejects(backupWithPreload({ ...options, clock: () => new Date("2026-10-22T12:00:00.000Z") }, `
    const lstat = fs.lstat;
    let replaced = false;
    fs.lstat = async (filename, ...args) => {
      const result = await lstat(filename, ...args);
      if (!replaced && filename === ${JSON.stringify(path.basename(previous.path))}) {
        replaced = true;
        await fs.rename(${JSON.stringify(dbPath)}, ${JSON.stringify(`${dbPath}.old`)});
        await fs.symlink(${JSON.stringify(previous.path)}, ${JSON.stringify(dbPath)});
      }
      return result;
    };
  `), /source database was replaced during backup/);

  assert.equal((await stat(dbPath)).ino, (await stat(previous.path)).ino);
  assert.equal((await stat(previous.path)).mode & 0o777, 0o644);
});

test("retention preserves the fresh backup when the clock moves backward", async (t) => {
  for (const retention of [1, 2]) await t.test(`retention ${retention}`, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-rollback-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const dbPath = path.join(root, "relay.db");
    const backupDir = path.join(root, "backups");
    const store = new Store(dbPath);
    t.after(() => store.close());
    store.registerAgent({ id: "before@test", hostId: "test", capabilities: [] });
    const oldest = await backupDatabase({ dbPath, backupDir, retention: 3, clock: () => new Date("2026-10-20T12:00:00.000Z") });
    const future = await backupDatabase({ dbPath, backupDir, retention: 3, clock: () => new Date("2026-10-23T12:00:00.000Z") });
    store.registerAgent({ id: "fresh@test", hostId: "test", capabilities: [] });
    const result = await backupDatabase({ dbPath, backupDir, retention, clock: () => new Date("2026-10-22T12:00:00.000Z") });

    assert.equal(result.integrity, "ok");
    assert.ok((await stat(result.path)).size > 0);
    assert.equal((await stat(result.path)).mode & 0o777, 0o600);
    const snapshot = new DatabaseSync(result.path, { readOnly: true });
    try {
      assert.deepEqual(snapshot.prepare("SELECT id FROM agents ORDER BY id").all().map(({ id }) => id), ["before@test", "fresh@test"]);
    } finally { snapshot.close(); }
    const expected = retention === 1 ? [path.basename(result.path)] : [path.basename(result.path), path.basename(future.path)];
    assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".db")).sort(), expected.sort());
    assert.ok(result.removed.includes(path.basename(oldest.path)));
    assert.ok(!result.removed.includes(path.basename(result.path)));
    assert.equal(result.retained, retention);
  });
});

test("partial cleanup preserves the source database through file aliases", async (t) => {
  for (const kind of ["direct", "symlink", "hard link"]) await t.test(kind, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-source-alias-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const backupDir = path.join(root, "backups");
    await mkdir(backupDir);
    const actual = path.join(backupDir, "agent-relay-20261020T120000000Z.db.partial");
    const database = new DatabaseSync(actual);
    database.exec("CREATE TABLE samples(value); INSERT INTO samples VALUES (42)");
    database.close();
    const original = await readFile(actual);
    const dbPath = kind === "direct" ? actual : path.join(root, "source.db");
    if (kind === "symlink") await symlink(actual, dbPath);
    if (kind === "hard link") await link(actual, dbPath);
    const result = await backupDatabase({ dbPath, backupDir, clock: () => new Date("2026-10-23T12:00:00.000Z") });
    assert.deepEqual(await readFile(actual), original);
    assert.deepEqual(await readFile(dbPath), original);
    const snapshot = new DatabaseSync(result.path, { readOnly: true });
    try { assert.equal(snapshot.prepare("SELECT value FROM samples").get().value, 42); }
    finally { snapshot.close(); }
  });
});

test("partial cleanup preserves the live source's rollback journal through an alias", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-source-journal-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const backupDir = path.join(root, "backups");
  await mkdir(backupDir);
  const actual = path.join(backupDir, "agent-relay-20261020T120000000Z.db.partial");
  const dbPath = path.join(root, "source.db");
  const journalPath = `${actual}-journal`;
  const source = new DatabaseSync(actual);
  try {
    source.exec("PRAGMA journal_mode = DELETE; CREATE TABLE samples(value); INSERT INTO samples VALUES (42)");
    await symlink(actual, dbPath);
    source.exec("BEGIN IMMEDIATE; UPDATE samples SET value = 43");
    const originalJournal = await readFile(journalPath);

    const result = await backupDatabase({ dbPath, backupDir, clock: () => new Date("2026-10-22T12:00:00.000Z") });

    assert.deepEqual(await readFile(journalPath), originalJournal);
    const snapshot = new DatabaseSync(result.path, { readOnly: true });
    try { assert.equal(snapshot.prepare("SELECT value FROM samples").get().value, 42); }
    finally { snapshot.close(); }
  } finally { source.close(); }
});

test("retention preserves backup-shaped source databases through aliases", async (t) => {
  for (const kind of ["direct", "symlink", "hard link"]) await t.test(kind, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-source-retention-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const backupDir = path.join(root, "backups");
    await mkdir(backupDir);
    const actual = path.join(backupDir, "agent-relay-20261020T120000000Z.db");
    const database = new DatabaseSync(actual);
    database.exec("CREATE TABLE samples(value); INSERT INTO samples VALUES (42)");
    database.close();
    const original = await readFile(actual);
    const dbPath = kind === "direct" ? actual : path.join(root, "source.db");
    if (kind === "symlink") await symlink(actual, dbPath);
    if (kind === "hard link") await link(actual, dbPath);
    const result = await backupDatabase({ dbPath, backupDir, retention: 1, clock: () => new Date("2026-10-23T12:00:00.000Z") });
    assert.deepEqual(await readFile(actual), original);
    assert.deepEqual(await readFile(dbPath), original);
    assert.ok(!result.removed.includes(path.basename(actual)));
    assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".db")).sort(), [path.basename(actual), path.basename(result.path)].sort());
  });
});

test("a backup destination cannot replace the source database", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-source-collision-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "agent-relay-20261023T120000000Z.db");
  const database = new DatabaseSync(dbPath);
  database.exec("CREATE TABLE samples(value); INSERT INTO samples VALUES (42)");
  database.close();
  const original = await readFile(dbPath);
  const identity = await stat(dbPath);
  await assert.rejects(backupDatabase({ dbPath, backupDir: root, clock: () => new Date("2026-10-23T12:00:00.000Z") }), /destination.*source/);
  assert.deepEqual(await readFile(dbPath), original);
  assert.equal((await stat(dbPath)).ino, identity.ino);
});

test("a backup cannot use the source database as its rollback journal", async (t) => {
  const backupDir = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-journal-collision-"));
  t.after(() => rm(backupDir, { recursive: true, force: true }));
  const dbPath = path.join(backupDir, "agent-relay-20261023T120000000Z.db.partial-journal");
  const source = new DatabaseSync(dbPath);
  source.exec("CREATE TABLE samples(value); INSERT INTO samples VALUES (42)");
  source.close();
  const original = await readFile(dbPath);

  const result = await backupDatabase({ dbPath, backupDir, clock: () => new Date("2026-10-23T12:00:00.000Z") });

  assert.equal(path.basename(result.path), "agent-relay-20261023T120000001Z.db");
  assert.deepEqual(await readFile(dbPath), original);
  const snapshot = new DatabaseSync(result.path, { readOnly: true });
  try { assert.equal(snapshot.prepare("SELECT value FROM samples").get().value, 42); }
  finally { snapshot.close(); }
});

test("backup rejects files aliased into its lock path", async (t) => {
  for (const kind of ["symlink", "hard link"]) await t.test(kind, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-lock-alias-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const dbPath = path.join(root, "relay.db");
    new Store(dbPath).close();
    const outside = path.join(root, "outside.sqlite");
    const database = new DatabaseSync(outside);
    try { database.exec("CREATE TABLE sample(value); INSERT INTO sample VALUES (42)"); }
    finally { database.close(); }
    await chmod(outside, 0o644);
    const before = await readFile(outside);
    const backupDir = path.join(root, "backups");
    await mkdir(backupDir);
    const lockPath = path.join(backupDir, ".backup-lock.sqlite");
    if (kind === "symlink") await symlink(outside, lockPath);
    else await link(outside, lockPath);

    await assert.rejects(backupDatabase({ dbPath, backupDir }), /backup lock must be a regular file without aliases/);

    assert.deepEqual(await readFile(outside), before);
    assert.equal((await stat(outside)).mode & 0o777, 0o644);
    assert.deepEqual(await readdir(backupDir), [".backup-lock.sqlite"]);
  });
});

test("monitor checks relay health and the expected online capability", async () => {
  const responses = {
    "/healthz": { ok: true, service: "agent-relay" },
    "/readyz": { ok: true, service: "agent-relay" },
    "/v1/agents": { agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"] }] }
  };
  const result = await checkRelay({
    baseUrl: "http://relay",
    expectedAgentId: "probe@test",
    fetchImpl: async (url) => ({ ok: true, status: 200, async json() { return responses[new URL(url).pathname]; } })
  });
  assert.equal(result.ok, true);
  assert.equal(result.agent.id, "probe@test");
});

test("monitor rejects a string in place of a capability list", async () => {
  const responses = {
    "/healthz": { ok: true, service: "agent-relay" },
    "/readyz": { ok: true, service: "agent-relay" },
    "/v1/agents": { agents: [{ id: "probe@test", status: "online", capabilities: "network.probe.extra" }] }
  };
  await assert.rejects(checkRelay({
    baseUrl: "http://relay",
    expectedAgentId: "probe@test",
    expectedCapability: "network.probe",
    fetchImpl: async (url) => Response.json(responses[new URL(url).pathname])
  }), /agent is missing capability network\.probe/);
});

test("monitor rejects a false health result even when the worker is online", async () => {
  for (const route of ["/healthz", "/readyz"]) {
    await assert.rejects(checkRelay({
      baseUrl: "http://relay", expectedAgentId: "probe@test",
      fetchImpl: async (url) => ({ ok: true, status: 200, json: async () => {
        if (new URL(url).pathname === "/v1/agents") return { agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"] }] };
        return { ok: new URL(url).pathname !== route, service: "agent-relay" };
      } })
    }), /health|readiness/);
  }
});

test("a crash during copying removes private staging and keeps the prior backup", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-staging-crash-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const marker = path.join(root, "staged-path");
  new Store(dbPath).close();
  const keep = { dbPath, backupDir, retention: 1 };
  const previous = await backupDatabase({ ...keep, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  const contents = await readFile(previous.path);
  const next = { ...keep, clock: () => new Date("2026-10-21T12:00:00.000Z") };
  await assert.rejects(backupWithPreload(next, `
const exec = DatabaseSync.prototype.exec;
DatabaseSync.prototype.exec = function (sql) {
  const result = exec.call(this, sql);
  if (sql.startsWith("VACUUM INTO '")) {
    writeFileSync(${JSON.stringify(marker)}, sql.slice("VACUUM INTO '".length, -1).replaceAll("''", "'"), { flag: 'wx' });
    process.kill(process.pid, 'SIGKILL');
  }
  return result;
};
`), /backup process exited without a result/);
  const stagingDirectory = path.dirname(await readFile(marker, "utf8"));
  await assert.rejects(access(stagingDirectory), { code: "ENOENT" });
  assert.deepEqual(await readFile(previous.path), contents);
  const recovered = await backupDatabase(next);
  assert.deepEqual((await readdir(backupDir)).filter((name) => /\.db(?:\.partial)?$/.test(name)), [path.basename(recovered.path)]);
});

test("a backup caller disconnect interrupts copying and releases the lock", { timeout: 5000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-copy-disconnected-"));
  let child;
  let exited;
  t.after(async () => {
    if (child && child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    try { await exited; }
    finally { await rm(root, { recursive: true, force: true }); }
  });
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const stagingDirectory = path.join(root, "staging");
  new Store(dbPath).close();
  const previous = await backupDatabase({ dbPath, backupDir, clock: () => new Date("2026-10-20T12:00:00.000Z") });
  const previousContents = await readFile(previous.path);
  await mkdir(stagingDirectory);
  const directory = await realpath(backupDir);
  const { dev: directoryDev, ino: directoryIno } = await stat(directory, { bigint: true });
  const { dev, ino } = await stat(dbPath, { bigint: true });
  const backupScript = fileURLToPath(new URL("../scripts/backup-db.mjs", import.meta.url));
  child = fork(backupScript, ["--backup-child"], {
    cwd: directory, execArgv: [], serialization: "advanced", stdio: ["ignore", "pipe", "inherit", "ipc"],
    env: backupPreloadEnv(`
      const { default: fsSync } = await import('node:fs');
      const { Readable, addAbortSignal } = await import('node:stream');
      fsSync.createReadStream = (_filename, options) => {
        const stream = new Readable({ read() {} });
        const openRead = setInterval(() => {}, 1000);
        stream.once('close', () => clearInterval(openRead));
        if (options?.signal) addAbortSignal(options.signal, stream);
        writeSync(1, 'copy started');
        return stream;
      };
    `)
  });
  exited = once(child, "exit");
  const copying = once(child.stdout, "data", { signal: AbortSignal.timeout(2000) });
  const clock = new Date("2026-10-21T12:00:00.000Z");
  child.send({
    dbPath, sourceIdentity: { dev, ino }, requestedDir: backupDir, stagingDirectory, directory,
    directoryIdentity: { dev: directoryDev, ino: directoryIno }, timestamp: clock.getTime(), keep: 1
  });
  assert.equal((await copying)[0].toString(), "copy started");
  child.disconnect();
  const deadline = new AbortController();
  try {
    const result = await Promise.race([exited, delay(1500, null, { signal: deadline.signal })]);
    assert.deepEqual(result, [0, null], "backup child should exit after the caller disconnects");
  } finally { deadline.abort(); }

  await assert.rejects(access(stagingDirectory), { code: "ENOENT" });
  assert.deepEqual(await readFile(previous.path), previousContents);
  assert.deepEqual((await readdir(backupDir)).filter((name) => !name.startsWith(".")), [path.basename(previous.path)]);
  assert.equal((await backupDatabase({ dbPath, backupDir, clock: () => clock })).integrity, "ok");
});

test("backup recovery keeps a snapshot published before its partial was removed", { timeout: 5000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-linked-partial-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  new Store(dbPath).close();
  const stamp = "2026-10-21T12:00:00.000Z";
  const { kill, exited } = await pauseBackupAtPublication(t, { dbPath, backupDir, stamp, afterLink: true });
  const published = path.join(backupDir, "agent-relay-20261021T120000000Z.db");
  const partial = `${published}.partial`;
  kill();
  const [code] = await exited;
  assert.notEqual(code, 0);
  assert.equal((await stat(published)).ino, (await stat(partial)).ino);
  const publishedContents = await readFile(published);

  const recovered = await backupDatabase({ dbPath, backupDir, retention: 2, clock: () => new Date(stamp) });
  assert.equal(path.basename(recovered.path), "agent-relay-20261021T120000001Z.db");
  assert.deepEqual(await readFile(published), publishedContents);
  await assert.rejects(stat(partial), { code: "ENOENT" });
  assert.equal((await stat(published)).nlink, 1);
});

test("backup locks exclude concurrent processes and release after a crash", { timeout: 5000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-mutex-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const dbPath = path.join(root, "relay.db");
  const backupDir = path.join(root, "backups");
  const store = new Store(dbPath);
  store.close();
  const { kill, exited } = await pauseBackupAtPublication(t, { dbPath, backupDir, stamp: "2026-10-21T12:00:00.000Z" });
  const partialPath = path.join(backupDir, "agent-relay-20261021T120000000Z.db.partial");
  const partial = await readFile(partialPath);
  await rm(path.join(backupDir, ".backup.lock"), { force: true });
  await assert.rejects(backupDatabase({ dbPath, backupDir, clock: () => new Date("2026-10-22T12:00:00.000Z") }), /backup is already running/);
  assert.deepEqual(await readFile(partialPath), partial);
  assert.deepEqual((await readdir(backupDir)).filter((name) => name.endsWith(".partial")), [path.basename(partialPath)]);
  kill();
  await exited;
  assert.equal((await backupDatabase({ dbPath, backupDir })).integrity, "ok");
});

test("a backup stops publishing or pruning if its lock is replaced", async (t) => {
  const hooks = [
    ["after acquiring the lock", `
      const exec = DatabaseSync.prototype.exec;
      DatabaseSync.prototype.exec = function (sql) {
        const result = exec.call(this, sql);
        if (sql.includes("BEGIN EXCLUSIVE")) replaceLock();
        return result;
      };
    `],
    ["after copying the snapshot", `
      const open = fs.open;
      fs.open = async (filename, ...args) => {
        const handle = await open(filename, ...args);
        if (filename === "agent-relay-20261021T120000000Z.db.partial") {
          const sync = handle.sync.bind(handle);
          handle.sync = async () => { await sync(); replaceLock(); };
        }
        return handle;
      };
    `],
    ["while checking the file to publish", `
      const lstat = fs.lstat;
      fs.lstat = async (filename, ...args) => {
        const result = await lstat(filename, ...args);
        if (filename === "agent-relay-20261021T120000000Z.db.partial") replaceLock();
        return result;
      };
    `],
    ["after publishing the snapshot", `
      const link = fs.link;
      fs.link = async (source, destination) => {
        await link(source, destination);
        if (destination === "agent-relay-20261021T120000000Z.db") replaceLock();
      };
    `],
    ["while checking a snapshot to prune", `
      const lstat = fs.lstat;
      let checks = 0;
      fs.lstat = async (filename, ...args) => {
        const result = await lstat(filename, ...args);
        if (filename === "agent-relay-20261020T120000000Z.db" && ++checks === 2) replaceLock();
        return result;
      };
    `]
  ];
  for (const [phase, hook] of hooks) await t.test(phase, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-backup-lock-replaced-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const dbPath = path.join(root, "relay.db");
    const backupDir = path.join(root, "backups");
    const lockPath = path.join(backupDir, ".backup-lock.sqlite");
    const movedLock = path.join(root, "original-lock.sqlite");
    new Store(dbPath).close();
    const previous = await backupDatabase({ dbPath, backupDir, clock: () => new Date("2026-10-20T12:00:00.000Z") });
    const previousContents = await readFile(previous.path);
    const original = await stat(lockPath, { bigint: true });
    const clock = () => new Date("2026-10-21T12:00:00.000Z");

    await assert.rejects(backupWithPreload({ dbPath, backupDir, clock, retention: 1 }, `
      let replaced = false;
      function replaceLock() {
        if (replaced) return;
        renameSync(${JSON.stringify(lockPath)}, ${JSON.stringify(movedLock)});
        writeFileSync(${JSON.stringify(lockPath)}, "", { flag: "wx", mode: 0o600 });
        replaced = true;
      }
      ${hook}
    `), /backup lock was replaced/);

    assert.deepEqual(await readFile(previous.path), previousContents);
    assert.equal((await stat(movedLock, { bigint: true })).ino, original.ino);
    assert.notEqual((await stat(lockPath, { bigint: true })).ino, original.ino);
    const remaining = (await readdir(backupDir)).filter((name) => !name.startsWith(".")).sort();
    const expected = [path.basename(previous.path)];
    if (phase === "after publishing the snapshot" || phase === "while checking a snapshot to prune") {
      expected.push("agent-relay-20261021T120000000Z.db");
    }
    if (phase !== "after acquiring the lock") expected.push("agent-relay-20261021T120000000Z.db.partial");
    assert.deepEqual(remaining, expected);
    assert.equal((await backupDatabase({ dbPath, backupDir, clock })).integrity, "ok");
    assert.equal((await readdir(backupDir)).some((name) => name.endsWith(".partial")), false);
  });
});

test("monitor can authenticate with the rendered token environment", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-"));
  const requests = [];
  const responses = {
    "/healthz": { ok: true, service: "agent-relay" },
    "/readyz": { ok: true, service: "agent-relay" },
    "/v1/agents": { agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"] }] }
  };
  const result = await runMonitor({
    baseUrl: "http://selected-relay:8788",
    token: "secret",
    tokenFile: path.join(root, "missing.token"),
    logFile: path.join(root, "logs", "monitor.log"),
    stateFile: path.join(root, "monitor-state.json"),
    expectedAgentId: "probe@test",
    expectedCapability: "network.probe",
    fetchImpl: async (url, options) => {
      requests.push({ url, authorization: options.headers.authorization });
      return { ok: true, status: 200, async json() { return responses[new URL(url).pathname]; } };
    }
  });
  assert.equal(result.ok, true);
  assert.ok(requests.every(({ url }) => url.startsWith("http://selected-relay:8788/")));
  assert.deepEqual(new Set(requests.map(({ authorization }) => authorization)), new Set(["Bearer secret"]));
  await rm(root, { recursive: true, force: true });
});

test("monitor records a result when its fallback token pipe has no writer", { skip: process.platform === "win32" }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-input-pipe-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const pipe = path.join(root, "fallback.pipe");
  const tokenFile = path.join(root, "monitor.token");
  const stateFile = path.join(root, "monitor-state.json");
  const logFile = path.join(root, "monitor.log");
  const fifo = spawnSync("mkfifo", [pipe], { encoding: "utf8", timeout: 5000 });
  assert.ifError(fifo.error);
  assert.equal(fifo.status, 0, fifo.stderr);
  await symlink(pipe, tokenFile);

  const preload = `
globalThis.fetch = async (url, { headers }) => {
  if (headers.authorization !== "Bearer fixture-token") {
    return Response.json({ error: "fixture authentication required" }, { status: 401 });
  }
  return new URL(url).pathname === "/v1/agents"
    ? Response.json({ agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"] }] })
    : Response.json({ ok: true, service: "agent-relay" });
};
`;
  const script = fileURLToPath(new URL("../scripts/monitor-relay.mjs", import.meta.url));
  const monitor = () => spawnSync(process.execPath, ["--import", `data:text/javascript,${encodeURIComponent(preload)}`, script], {
    encoding: "utf8", timeout: 3000,
    env: {
      ...process.env,
      AGENT_RELAY_TOKEN: "",
      AGENT_RELAY_TOKEN_FILE: tokenFile,
      AGENT_RELAY_MONITOR_URL: "http://relay",
      AGENT_RELAY_MONITOR_AGENT_ID: "probe@test",
      AGENT_RELAY_MONITOR_CAPABILITY: "network.probe",
      AGENT_RELAY_MONITOR_LOG: logFile,
      AGENT_RELAY_MONITOR_STATE: stateFile
    }
  });
  const blocked = monitor();
  assert.ifError(blocked.error);
  assert.equal(blocked.status, 1, blocked.stderr);
  const failedState = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(failedState.status, "error");
  assert.equal(failedState.error, "fixture authentication required");

  const regular = path.join(root, "fallback.txt");
  await writeFile(regular, "fixture-token\n", { mode: 0o600 });
  await rm(tokenFile);
  await symlink(regular, tokenFile);
  const recovered = monitor();
  assert.ifError(recovered.error);
  assert.equal(recovered.status, 0, recovered.stderr);
  const recoveredState = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(recoveredState.status, "ok");
  assert.equal(recoveredState.check_sequence, failedState.check_sequence + 1);
  const log = (await readFile(logFile, "utf8")).trimEnd().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(log.map(({ status }) => status), ["error", "ok"]);
});

test("monitor updates health state when its log cannot be written", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-log-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logFile = path.join(root, "monitor.log");
  const stateFile = path.join(root, "monitor-state.json");
  await mkdir(logFile);
  let healthy = true;
  const options = {
    baseUrl: "http://relay",
    tokenFile: path.join(root, "missing.token"),
    logFile,
    stateFile,
    expectedAgentId: "probe@test",
    expectedCapability: "network.probe",
    fetchImpl: async (url) => {
      if (new URL(url).pathname === "/v1/agents") {
        return Response.json({ agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"] }] });
      }
      return Response.json({ ok: healthy, service: "agent-relay" });
    }
  };

  await assert.rejects(runMonitor(options), { code: "EISDIR" });
  assert.equal(JSON.parse(await readFile(stateFile, "utf8")).status, "ok");

  healthy = false;
  await assert.rejects(runMonitor(options), (error) => {
    assert.ok(error instanceof AggregateError);
    assert.match(error.message, /relay health check did not report success/);
    assert.match(error.message, /EISDIR/);
    return true;
  });
  const state = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(state.status, "error");
  assert.equal(state.error, "relay health check did not report success");
});

test("monitor exits after refreshing state when its log pipe has no reader", { skip: process.platform === "win32" }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-log-pipe-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logPipe = path.join(root, "collector.pipe");
  const logFile = path.join(root, "monitor.log");
  const stateFile = path.join(root, "monitor-state.json");
  const fifo = spawnSync("mkfifo", [logPipe], { encoding: "utf8", timeout: 5000 });
  assert.ifError(fifo.error);
  assert.equal(fifo.status, 0, fifo.stderr);
  await symlink(logPipe, logFile);

  const preload = `
globalThis.fetch = async (url) => new URL(url).pathname === "/v1/agents"
  ? Response.json({ agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"] }] })
  : Response.json({ ok: true, service: "agent-relay" });
`;
  const script = fileURLToPath(new URL("../scripts/monitor-relay.mjs", import.meta.url));
  const child = spawnSync(process.execPath, ["--import", `data:text/javascript,${encodeURIComponent(preload)}`, script], {
    encoding: "utf8", timeout: 3000,
    env: {
      ...process.env,
      AGENT_RELAY_TOKEN: "unused",
      AGENT_RELAY_MONITOR_URL: "http://relay",
      AGENT_RELAY_MONITOR_AGENT_ID: "probe@test",
      AGENT_RELAY_MONITOR_CAPABILITY: "network.probe",
      AGENT_RELAY_MONITOR_LOG: logFile,
      AGENT_RELAY_MONITOR_STATE: stateFile
    }
  });
  const state = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(state.status, "ok");
  assert.ifError(child.error);
  assert.equal(child.status, 1, child.stderr);
  assert.match(child.stderr, /relay monitor failed: ENXIO/);
});

function healthyMonitorOptions(logFile, stateFile) {
  return {
    baseUrl: "http://relay", token: "unused", expectedAgentId: "probe@test", logFile, stateFile,
    fetchImpl: async (url) => new URL(url).pathname === "/v1/agents"
      ? Response.json({ agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"] }] })
      : Response.json({ ok: true, service: "agent-relay" })
  };
}

test("monitor rejects log aliases for its state and SQLite lock", async (t) => {
  for (const [target, alias] of [
    ["state", "direct"], ["state", "symlink"], ["state", "hard link"], ["state", "hard link with trailing separator"],
    ["lock", "direct"], ["lock", "symlink"], ["lock", "hard link"]
  ]) {
    await t.test(`${target} through ${alias}`, async (t) => {
      const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-output-alias-"));
      t.after(() => rm(root, { recursive: true, force: true }));
      const stateFile = path.join(root, "monitor-state.json");
      const lockFile = path.join(root, ".monitor-state.json.lock.sqlite");
      await runMonitor(healthyMonitorOptions(path.join(root, "monitor.log"), stateFile));
      const state = await readFile(stateFile);
      const lock = await readFile(lockFile);
      const protectedFile = target === "state" ? stateFile : lockFile;
      const logFile = alias === "direct" ? protectedFile : path.join(root, "alias.log");
      if (alias === "symlink") await symlink(protectedFile, logFile);
      if (alias.startsWith("hard link")) await link(protectedFile, logFile);
      const configuredState = alias.endsWith("trailing separator") ? `${stateFile}${path.sep}` : stateFile;

      await assert.rejects(runMonitor(healthyMonitorOptions(logFile, configuredState)), /monitor log must differ/);
      assert.deepEqual(await readFile(stateFile), state);
      assert.deepEqual(await readFile(lockFile), lock);
    });
  }
});

test("monitor rejects a dangling log symlink to the future state file", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-dangling-log-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stateFile = path.join(root, "monitor-state.json");
  const logFile = path.join(root, "monitor.log");
  await symlink("next.log", logFile);
  await symlink(path.basename(stateFile), path.join(root, "next.log"));

  await assert.rejects(runMonitor(healthyMonitorOptions(logFile, stateFile)), /monitor log must differ/);
  await assert.rejects(access(stateFile), { code: "ENOENT" });
  await assert.rejects(access(path.join(root, ".monitor-state.json.lock.sqlite")), { code: "ENOENT" });
});

test("monitor distinguishes new output directories reached through a symlink and dot-dot", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-physical-output-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const target = path.join(root, "physical", "child");
  await mkdir(target, { recursive: true });
  await symlink(target, path.join(root, "alias"), "dir");
  const stateFile = `${root}${path.sep}alias${path.sep}..${path.sep}new${path.sep}result.json`;
  const logFile = path.join(root, "new", "result.json");

  await runMonitor(healthyMonitorOptions(logFile, stateFile));
  const state = JSON.parse(await readFile(path.join(root, "physical", "new", "result.json"), "utf8"));
  assert.equal(state.check_sequence, 1);
  assert.equal(JSON.parse(await readFile(logFile, "utf8")).status, "ok");
});

test("monitor reserves its SQLite lock sidecar paths for SQLite", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-lock-sidecar-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stateFile = path.join(root, "monitor-state.json");
  for (const suffix of ["-journal", "-wal", "-shm"]) {
    const logFile = path.join(root, `.monitor-state.json.lock.sqlite${suffix}`);
    await assert.rejects(runMonitor(healthyMonitorOptions(logFile, stateFile)), /monitor log must differ/);
  }
  assert.deepEqual(await readdir(root), []);
});

test("monitor keeps the configured token separate from its output files", async (t) => {
  for (const [output, alias] of [
    ["log", "direct"], ["log", "symlink"], ["log", "hard link"],
    ["state", "direct"], ["state", "token symlink"], ["lock", "direct"],
    ["journal", "direct"], ["wal", "direct"], ["shm", "direct"]
  ]) {
    await t.test(`${output} through ${alias}`, async (t) => {
      const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-token-alias-"));
      t.after(() => rm(root, { recursive: true, force: true }));
      const logFile = path.join(root, "monitor.log");
      const stateFile = path.join(root, "monitor-state.json");
      const lockFile = path.join(root, ".monitor-state.json.lock.sqlite");
      const outputs = { log: logFile, state: stateFile, lock: lockFile, journal: `${lockFile}-journal`, wal: `${lockFile}-wal`, shm: `${lockFile}-shm` };
      const target = outputs[output];
      const tokenFile = alias === "direct" ? target : path.join(root, "relay.token");
      await writeFile(alias === "token symlink" ? target : tokenFile, "synthetic-token\n", { mode: 0o640 });
      if (alias === "symlink") await symlink(tokenFile, target);
      if (alias === "hard link") await link(tokenFile, target);
      if (alias === "token symlink") await symlink(target, tokenFile);
      const filesBefore = await readdir(root);
      const modeBefore = (await stat(tokenFile)).mode;

      await assert.rejects(runMonitor({ ...healthyMonitorOptions(logFile, stateFile), tokenFile }), /monitor token file must differ/);
      assert.equal(await readFile(tokenFile, "utf8"), "synthetic-token\n");
      assert.equal((await stat(tokenFile)).mode, modeBefore);
      assert.deepEqual(await readdir(root), filesBefore);
    });
  }
});

test("monitor rejects future outputs that would create a token file", async (t) => {
  for (const alias of ["log points to token", "token points to state", "log and token share a target", "case-only state path"]) {
    await t.test(alias, async (t) => {
      const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-dangling-token-"));
      t.after(() => rm(root, { recursive: true, force: true }));
      const logFile = path.join(root, "monitor.log");
      const stateFile = path.join(root, "monitor-state.json");
      const tokenFile = path.join(root, alias === "case-only state path" ? "MONITOR-STATE.JSON" : "relay.token");
      if (alias === "log points to token") await symlink(path.basename(tokenFile), logFile);
      if (alias === "token points to state") await symlink(path.basename(stateFile), tokenFile);
      if (alias === "log and token share a target") {
        await symlink("missing", logFile);
        await symlink("missing", tokenFile);
      }
      const filesBefore = await readdir(root);

      await assert.rejects(runMonitor({ ...healthyMonitorOptions(logFile, stateFile), tokenFile }), /monitor token file must differ/);
      assert.deepEqual(await readdir(root), filesBefore);
    });
  }
});

test("monitor rechecks token conflicts after the relay responds", async (t) => {
  for (const output of ["log", "state"]) {
    await t.test(output, async (t) => {
      const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-redirected-token-"));
      t.after(() => rm(root, { recursive: true, force: true }));
      const logFile = path.join(root, "monitor.log");
      const stateFile = path.join(root, "monitor-state.json");
      const tokenFile = path.join(root, "relay.token");
      const options = healthyMonitorOptions(logFile, stateFile);
      await runMonitor({ ...options, tokenFile });
      const previousLog = await readFile(logFile);
      const previousState = await readFile(stateFile);

      await assert.rejects(runMonitor({
        ...options, tokenFile,
        async fetchImpl(url) {
          if (new URL(url).pathname === "/healthz") await symlink(output === "log" ? logFile : stateFile, tokenFile);
          return options.fetchImpl(url);
        }
      }), /monitor token file must differ/);
      assert.deepEqual(await readFile(logFile), previousLog);
      assert.deepEqual(await readFile(stateFile), previousState);
    });
  }
});

test("monitor preserves saved state when the log is redirected during a check", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-redirected-log-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stateFile = path.join(root, "monitor-state.json");
  const options = healthyMonitorOptions(path.join(root, "monitor.log"), stateFile);
  await runMonitor(options);
  const previous = await readFile(stateFile);
  const logFile = path.join(root, "redirected.log");

  await assert.rejects(runMonitor({
    ...options, logFile,
    async fetchImpl(url) {
      if (new URL(url).pathname === "/healthz") await symlink(stateFile, logFile);
      return options.fetchImpl(url);
    }
  }), /monitor log must differ/);
  assert.deepEqual(await readFile(stateFile), previous);
});

test("monitor verifies the opened log before writing", async (t) => {
  for (const redirect of ["state", "token"]) await t.test(redirect, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-output-open-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const stateFile = path.join(root, "monitor-state.json");
    const logFile = path.join(root, "monitor.log");
    const tokenFile = path.join(root, "relay.token");
    await writeFile(tokenFile, "synthetic-token\n");
    await runMonitor({ ...healthyMonitorOptions(logFile, stateFile), tokenFile });
    const previous = await readFile(stateFile);
    const script = new URL("../scripts/monitor-relay.mjs", import.meta.url).href;
    const child = spawnSync(process.execPath, ["--input-type=module", "-e", `
import assert from 'node:assert/strict';
import files from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { runMonitor } from ${JSON.stringify(script)};
const logFile = ${JSON.stringify(logFile)};
const stateFile = ${JSON.stringify(stateFile)};
const tokenFile = ${JSON.stringify(tokenFile)};
const open = files.open;
files.open = async (filename, ...args) => {
  if (filename === logFile) {
    await files.rename(logFile, ${JSON.stringify(`${logFile}.old`)});
    await files.symlink(${redirect === "state" ? "stateFile" : "tokenFile"}, logFile);
  }
  return open(filename, ...args);
};
syncBuiltinESMExports();
await assert.rejects(runMonitor({
  baseUrl: 'http://relay', token: 'unused', expectedAgentId: 'probe@test', logFile, stateFile, tokenFile,
  fetchImpl: async (url) => new URL(url).pathname === '/v1/agents'
    ? Response.json({ agents: [{ id: 'probe@test', status: 'online', capabilities: ['network.probe'] }] })
    : Response.json({ ok: true, service: 'agent-relay' })
}), /monitor ${redirect === "state" ? "log" : "token file"} must differ/);
`], { encoding: "utf8", timeout: 3000 });
    assert.ifError(child.error);
    assert.equal(child.status, 0, child.stderr);
    assert.deepEqual(await readFile(stateFile), previous);
    assert.equal(await readFile(tokenFile, "utf8"), "synthetic-token\n");
    assert.match(await readFile(`${logFile}.old`, "utf8"), /"status":"ok"/);
  });
});

test("monitor rechecks the token path before installing the state file", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-token-install-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stateFile = path.join(root, "monitor-state.json");
  const tokenFile = path.join(root, "relay.token");
  const options = { ...healthyMonitorOptions(path.join(root, "monitor.log"), stateFile), tokenFile };
  await runMonitor(options);
  const previous = await readFile(stateFile);

  const handle = await open(stateFile, "r");
  const prototype = Object.getPrototypeOf(handle);
  await handle.close();
  const sync = prototype.sync;
  t.mock.method(prototype, "sync", async function () {
    await sync.call(this);
    await symlink(stateFile, tokenFile);
  }, { times: 1 });

  await assert.rejects(runMonitor(options), /monitor token file must differ/);
  assert.deepEqual(await readFile(stateFile), previous);
  assert.ok((await readdir(root)).every((filename) => !filename.endsWith(".tmp")));
});

test("monitor preserves the newer result across processes and a backward clock change", { timeout: 5000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-order-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logFile = path.join(root, "monitor.log");
  const stateFile = path.join(root, "monitor-state.json");
  const older = spawn(process.execPath, ["--input-type=module", "-e", `
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { runMonitor } from ${JSON.stringify(new URL("../scripts/monitor-relay.mjs", import.meta.url).href)};
const NativeDate = Date;
globalThis.Date = class extends NativeDate {
  constructor(...args) { super(...(args.length ? args : ['2026-10-23T12:00:00.000Z'])); }
};
await assert.rejects(runMonitor({
  baseUrl: 'http://relay', token: 'unused', expectedAgentId: 'probe@test',
  logFile: process.argv[1], stateFile: process.argv[2], fetchImpl: async (url) => {
    const route = new URL(url).pathname;
    if (route === '/healthz') {
      process.stdout.write('checking');
      await once(process.stdin, 'data');
    }
    if (route === '/v1/agents') return Response.json({ agents: [{ id: 'probe@test', status: 'online', capabilities: ['network.probe'] }] });
    return Response.json({ ok: route !== '/healthz', service: 'agent-relay' });
  }
}), /relay health check did not report success/);
`, logFile, stateFile], { stdio: ["pipe", "pipe", "pipe"] });
  const exited = once(older, "exit");
  let stderr = "";
  older.stderr.on("data", (data) => { stderr += data; });
  t.after(async () => {
    if (older.exitCode === null && older.signalCode === null) older.kill("SIGKILL");
    await exited;
  });
  const [ready] = await Promise.race([
    once(older.stdout, "data", { signal: AbortSignal.timeout(2000) }),
    exited.then(([code, signal]) => { throw new Error(`older monitor exited before checking: ${code ?? signal}\n${stderr}`); })
  ]);
  assert.equal(ready.toString(), "checking");
  t.mock.timers.enable({ apis: ["Date"], now: new Date("2026-10-22T12:00:00.000Z") });

  await runMonitor(healthyMonitorOptions(logFile, stateFile));
  older.stdin.end("resume");
  assert.deepEqual(await exited, [0, null], stderr);

  const state = JSON.parse(await readFile(stateFile, "utf8"));
  assert.equal(state.status, "ok");
  assert.equal(state.checked_at, "2026-10-22T12:00:00.000Z");
  assert.equal(state.check_sequence, 2);
  assert.equal((await stat(path.join(root, ".monitor-state.json.lock.sqlite"))).mode & 0o777, 0o600);
  const events = (await readFile(logFile, "utf8")).trim().split("\n").map((line) => JSON.parse(line));
  assert.deepEqual(events.map(({ check_sequence, status }) => [check_sequence, status]), [[2, "ok"], [1, "error"]]);
});

test("monitor preserves the current result when an earlier check used a replaced state location", { timeout: 5000 }, async (t) => {
  for (const pathReplaced of ["directory", "lock"]) await t.test(pathReplaced, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-replaced-state-"));
    const finish = Promise.withResolvers();
    let oldOutcome;
    t.after(async () => { finish.resolve(); await oldOutcome; await rm(root, { recursive: true, force: true }); });
    const directory = path.join(root, "state");
    const logFile = path.join(root, "monitor.log");
    const stateFile = path.join(directory, "monitor-state.json");
    const options = healthyMonitorOptions(logFile, stateFile);
    await runMonitor(options);
    await runMonitor(options);

    const checking = Promise.withResolvers();
    const older = runMonitor({
      ...options,
      fetchImpl: async (url) => {
        checking.resolve();
        await finish.promise;
        if (new URL(url).pathname === "/v1/agents") return Response.json({ agents: [] });
        return options.fetchImpl(url);
      }
    });
    oldOutcome = older.then(() => null, (error) => error);
    await checking.promise;
    if (pathReplaced === "directory") {
      await rename(directory, path.join(root, "previous-state"));
    } else {
      // Restore the state and its sequence lock within the same directory.
      await rename(stateFile, path.join(root, "previous-state.json"));
      const lockFile = path.join(directory, ".monitor-state.json.lock.sqlite");
      await rename(lockFile, path.join(root, "previous-lock.sqlite"));
    }
    await runMonitor(options);
    const current = await readFile(stateFile, "utf8");
    assert.equal(JSON.parse(current).check_sequence, 1);

    finish.resolve();
    const error = await oldOutcome;
    assert.equal(await readFile(stateFile, "utf8"), current);
    assert.match(error?.message ?? "", new RegExp(`monitor state ${pathReplaced} was replaced`));
    const events = (await readFile(logFile, "utf8")).trim().split("\n").map((line) => JSON.parse(line));
    assert.deepEqual(events.slice(-2).map(({ check_sequence, status }) => [check_sequence, status]), [[1, "ok"], [3, "error"]]);
  });
});

test("monitor checks the state lock again before installing the report", { skip: process.platform === "win32" }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-state-install-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stateFile = path.join(root, "monitor-state.json");
  const lockFile = path.join(root, ".monitor-state.json.lock.sqlite");
  const logFile = path.join(root, "monitor.log");
  const options = healthyMonitorOptions(logFile, stateFile);
  await runMonitor(options);
  const previous = await readFile(stateFile, "utf8");

  const handle = await open(stateFile, "r");
  const prototype = Object.getPrototypeOf(handle);
  await handle.close();
  const sync = prototype.sync;
  t.mock.method(prototype, "sync", async function () {
    await sync.call(this);
    await rename(lockFile, path.join(root, "previous-lock.sqlite"));
    await writeFile(lockFile, "", { flag: "wx", mode: 0o600 });
  }, { times: 1 });

  await assert.rejects(runMonitor(options), /monitor state lock was replaced/);
  assert.equal(await readFile(stateFile, "utf8"), previous);
  assert.equal(await readFile(lockFile, "utf8"), "");
  assert.ok((await readdir(root)).every((filename) => !filename.endsWith(".tmp")));
});

test("monitor restores private permissions on the reserved state lock", { skip: process.platform === "win32" }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-lock-mode-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stateFile = path.join(root, "monitor-state.json");
  const lockFile = path.join(root, ".monitor-state.json.lock.sqlite");
  const options = healthyMonitorOptions(path.join(root, "monitor.log"), stateFile);
  await runMonitor({
    ...options,
    fetchImpl: async (url) => {
      if (new URL(url).pathname === "/healthz") await chmod(lockFile, 0o644);
      return options.fetchImpl(url);
    }
  });

  assert.equal((await stat(lockFile)).mode & 0o777, 0o600);
  assert.equal(JSON.parse(await readFile(stateFile, "utf8")).status, "ok");
});

test("monitor keeps the prepared lock identity through SQLite open", { skip: process.platform === "win32" }, async (t) => {
  for (const change of ["replacement during setup", "removal before open"]) await t.test(change, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-lock-open-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const stateFile = path.join(root, "monitor state #check.json");
    const lockFile = path.join(root, ".monitor state #check.json.lock.sqlite");
    const movedLock = path.join(root, "original.sqlite");
    const logFile = path.join(root, "monitor.log");
    const script = new URL("../scripts/monitor-relay.mjs", import.meta.url).href;
    const child = spawnSync(process.execPath, ["--input-type=module", "-e", `
import assert from 'node:assert/strict';
import fs from 'node:fs';
import files from 'node:fs/promises';
import { syncBuiltinESMExports } from 'node:module';
import { basename } from 'node:path';
import { runMonitor } from ${JSON.stringify(script)};
const lockFile = ${JSON.stringify(lockFile)};
const moveLock = () => fs.renameSync(lockFile, ${JSON.stringify(movedLock)});
if (${change === "replacement during setup"}) {
  const inspect = fs.fstatSync;
  let replaced = false;
  fs.fstatSync = (descriptor, options) => {
    const result = inspect(descriptor, options);
    if (!replaced && fs.existsSync(lockFile) && result.ino === fs.statSync(lockFile, options).ino) {
      moveLock();
      fs.writeFileSync(lockFile, '', { flag: 'wx', mode: 0o600 });
      replaced = true;
    }
    return result;
  };
} else {
  const inspect = files.lstat;
  const chmod = files.chmod;
  let exposed = false;
  let secured = false;
  const isLock = (filename) => basename(filename) === basename(lockFile);
  files.lstat = async (filename, options) => {
    if (isLock(filename) && !exposed) {
      await chmod(lockFile, 0o644);
      exposed = true;
    }
    const result = await inspect(filename, options);
    if (isLock(filename) && secured) {
      secured = false;
      moveLock();
    }
    return result;
  };
  files.chmod = async (filename, mode) => {
    await chmod(filename, mode);
    if (isLock(filename) && mode === 0o600) secured = true;
  };
}
syncBuiltinESMExports();
await assert.rejects(runMonitor({
  baseUrl: 'http://relay', token: 'unused', expectedAgentId: 'probe@test',
  stateFile: ${JSON.stringify(stateFile)}, logFile: ${JSON.stringify(logFile)},
  fetchImpl: async (url) => new URL(url).pathname === '/v1/agents'
    ? Response.json({ agents: [{ id: 'probe@test', status: 'online', capabilities: ['network.probe'] }] })
    : Response.json({ ok: true, service: 'agent-relay' })
}), /monitor state lock was replaced/);
`], { encoding: "utf8", timeout: 3000 });

    assert.ifError(child.error);
    assert.equal(child.status, 0, child.stderr);
    assert.equal(await readFile(movedLock, "utf8"), "");
    await assert.rejects(access(stateFile), { code: "ENOENT" });
    if (change === "removal before open") await assert.rejects(access(lockFile), { code: "ENOENT" });
    else assert.equal(await readFile(lockFile, "utf8"), "");
    await runMonitor(healthyMonitorOptions(logFile, stateFile));
    assert.equal(JSON.parse(await readFile(stateFile, "utf8")).check_sequence, 1);
  });
});

test("monitors using relative and absolute file: state directories share a sequence", { skip: process.platform === "win32" }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-state-uri-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const alternateDirectory = path.join(root, "states");
  const stateFile = "file:states/monitor-state.json";
  await mkdir(alternateDirectory);
  const script = new URL("../scripts/monitor-relay.mjs", import.meta.url).href;
  const child = spawnSync(process.execPath, ["--input-type=module", "-e", `
import path from "node:path";
const { runMonitor } = await import(process.argv[1]);
const stateFile = process.argv[2];
const started = Promise.withResolvers();
const resume = Promise.withResolvers();
const options = {
  baseUrl: "http://relay", expectedAgentId: "probe@test", expectedCapability: "network.probe",
  token: "", tokenFile: "missing-token", logFile: "monitor.log"
};
const responses = (label, beforeAgent) => async (url) => {
  if (new URL(url).pathname !== "/v1/agents") return Response.json({ ok: true, service: "agent-relay" });
  await beforeAgent();
  return Response.json({ agents: [{ id: "probe@test", status: "online", capabilities: ["network.probe"], metadata: { label } }] });
};
const older = runMonitor({ ...options, stateFile, fetchImpl: responses("older", async () => {
  started.resolve();
  await resume.promise;
}) });
await started.promise;
await runMonitor({ ...options, stateFile: path.resolve(stateFile), fetchImpl: responses("newer", async () => {
  resume.resolve();
  await older;
}) });
`, script, stateFile], { cwd: root, encoding: "utf8", timeout: 5000 });
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stderr);
  const state = JSON.parse(await readFile(path.join(root, stateFile), "utf8"));
  assert.equal(state.agent.metadata.label, "newer");
  assert.equal(state.check_sequence, 2);
  assert.deepEqual(await readdir(alternateDirectory), []);
});

test("monitor appends its result when state sequencing is unavailable", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-state-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logFile = path.join(root, "monitor.log");
  const blocked = path.join(root, "blocked");
  await writeFile(blocked, "file in the way");

  await assert.rejects(runMonitor(healthyMonitorOptions(logFile, path.join(blocked, "monitor-state.json"))), { code: "EEXIST" });
  await assert.rejects(runMonitor(healthyMonitorOptions(logFile, path.join(root, "a".repeat(300)))), { code: "ENAMETOOLONG" });
  const statuses = (await readFile(logFile, "utf8")).trim().split("\n").map((line) => JSON.parse(line).status);
  assert.deepEqual(statuses, ["ok", "ok"]);
});

test("monitor prints and records deeply nested legacy agent metadata", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-depth-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logFile = path.join(root, "monitor.log");
  const stateFile = path.join(root, "monitor-state.json");
  const depth = 10_000;
  const preload = `
const metadata = '['.repeat(${depth}) + 'null' + ']'.repeat(${depth});
const agents = '{"agents":[{"id":"probe@test","status":"online","capabilities":["network.probe"],"metadata":' + metadata + '}]}';
globalThis.fetch = async url => new Response(url.endsWith('/v1/agents') ? agents : '{"ok":true,"service":"agent-relay"}');
`;
  const script = fileURLToPath(new URL("../scripts/monitor-relay.mjs", import.meta.url));
  const child = spawnSync(process.execPath, ["--import", `data:text/javascript,${encodeURIComponent(preload)}`, script], {
    cwd: root, encoding: "utf8", timeout: 5000,
    env: {
      ...process.env,
      AGENT_RELAY_TOKEN: "unused",
      AGENT_RELAY_MONITOR_URL: "http://relay",
      AGENT_RELAY_MONITOR_AGENT_ID: "probe@test",
      AGENT_RELAY_MONITOR_CAPABILITY: "network.probe",
      AGENT_RELAY_MONITOR_LOG: logFile,
      AGENT_RELAY_MONITOR_STATE: stateFile
    }
  });
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stderr);
  assert.equal(JSON.parse(child.stdout).ok, true);
  for (const [name, text] of [["stdout", child.stdout], ["log", await readFile(logFile, "utf8")], ["state", await readFile(stateFile, "utf8")]]) {
    assert.doesNotMatch(text.trim(), /\n/, `${name} stays compact`);
    const record = JSON.parse(text);
    if (name !== "stdout") assert.equal(record.status, "ok");
    let metadata = record.agent.metadata;
    for (let level = 0; level < depth; level++) metadata = metadata[0];
    assert.equal(metadata, null, name);
  }
});

test("smoke check prints deeply nested legacy agent metadata", () => {
  const depth = 10_000;
  const preload = `
const metadata = '['.repeat(${depth}) + 'null' + ']'.repeat(${depth});
const agents = '{"agents":[{"id":"probe@test","metadata":{"legacy":' + metadata + '}}]}';
globalThis.fetch = async url => new Response(url.endsWith('/v1/agents') ? agents : '{"ok":true,"service":"agent-relay"}');
`;
  const script = fileURLToPath(new URL("../scripts/smoke.mjs", import.meta.url));
  const child = spawnSync(process.execPath, ["--import", `data:text/javascript,${encodeURIComponent(preload)}`, script], {
    encoding: "utf8",
    timeout: 5000,
    env: { ...process.env, AGENT_RELAY_URL: "http://relay", AGENT_RELAY_TOKEN: "" }
  });
  assert.ifError(child.error);
  assert.equal(child.status, 0, child.stderr);
  const [health, readiness, agents, ...extraLines] = child.stdout.trimEnd().split("\n");
  assert.equal(health, '/healthz: {"ok":true,"service":"agent-relay"}');
  assert.equal(readiness, '/readyz: {"ok":true,"service":"agent-relay"}');
  assert.deepEqual(extraLines, []);
  assert.match(agents, /^\/v1\/agents: /);
  const { agents: [agent] } = JSON.parse(agents.slice("/v1/agents: ".length));
  assert.equal(agent.id, "probe@test");
  let metadata = agent.metadata.legacy;
  for (let level = 0; level < depth; level++) metadata = metadata[0];
  assert.equal(metadata, null);
});

test("monitor rejects aliases and directories at its generated state lock path", async (t) => {
  for (const kind of ["symlink", "hard link", "directory"]) await t.test(kind, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-lock-path-"));
    t.after(() => rm(root, { recursive: true, force: true }));
    const logFile = path.join(root, "monitor.log");
    const stateFile = path.join(root, "monitor-state.json");
    const lockPath = path.join(root, ".monitor-state.json.lock.sqlite");
    const existing = path.join(root, "another.sqlite");
    const other = new DatabaseSync(existing);
    other.exec("CREATE TABLE sample(value); INSERT INTO sample VALUES (42)");
    other.close();
    await chmod(existing, 0o644);
    const contents = await readFile(existing);
    if (kind === "symlink") await symlink(existing, lockPath);
    else if (kind === "hard link") await link(existing, lockPath);
    else await mkdir(lockPath);

    await assert.rejects(runMonitor(healthyMonitorOptions(logFile, stateFile)), /monitor state lock must be a regular file/);

    assert.equal(JSON.parse(await readFile(logFile, "utf8")).status, "ok");
    assert.deepEqual(await readFile(existing), contents);
    assert.equal((await stat(existing)).mode & 0o777, 0o644);
    await assert.rejects(access(stateFile), { code: "ENOENT" });
  });
});

test("overlapping monitor checks append complete large log entries", { timeout: 5000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-log-overlap-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const logFile = path.join(root, "monitor.log");
  const stateFile = path.join(root, "monitor-state.json");
  const sharing = Promise.withResolvers();
  const monitorCount = 8;
  let started = 0;
  const records = Array.from({ length: monitorCount }, (_, index) => runMonitor({
    ...healthyMonitorOptions(logFile, stateFile),
    async fetchImpl(url) {
      if (new URL(url).pathname !== "/v1/agents") return Response.json({ ok: true, service: "agent-relay" });
      started += 1;
      if (started === monitorCount) sharing.resolve();
      await sharing.promise;
      const agent = { id: "probe@test", status: "online", capabilities: ["network.probe"], metadata: { tag: index, details: "x".repeat(880_000) } };
      return Response.json({ agents: [agent] });
    }
  }));

  await Promise.all(records);

  const lines = (await readFile(logFile, "utf8")).trim().split("\n");
  assert.equal(lines.length, monitorCount);
  const tags = new Set(lines.map((line) => {
    const { agent, status } = JSON.parse(line);
    assert.equal(status, "ok");
    assert.equal(agent.metadata.details.length, 880_000);
    return agent.metadata.tag;
  }));
  assert.equal(tags.size, monitorCount);
});

test("monitor can retry a held state lock without blocking its release", { timeout: 2000 }, async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-monitor-lock-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const stateFile = path.join(root, "monitor-state.json");
  const holder = new DatabaseSync(path.join(root, ".monitor-state.json.lock.sqlite"));
  holder.exec("BEGIN EXCLUSIVE");
  const blocked = Promise.withResolvers();
  const exec = DatabaseSync.prototype.exec;
  t.mock.method(DatabaseSync.prototype, "exec", function (sql) {
    try { return exec.call(this, sql); }
    catch (error) {
      if (this !== holder && sql === "BEGIN EXCLUSIVE") blocked.resolve(error);
      throw error;
    }
  });

  const monitoring = runMonitor(healthyMonitorOptions(path.join(root, "monitor.log"), stateFile));
  try {
    const conflict = await Promise.race([blocked.promise, monitoring]);
    assert.equal(conflict.code, "ERR_SQLITE_ERROR");
  } finally { holder.close(); }

  assert.equal((await monitoring).ok, true);
  assert.equal(JSON.parse(await readFile(stateFile, "utf8")).check_sequence, 1);
});

test("monitor aborts remaining requests after a failed check", async (t) => {
  for (const [route, status, body, expected] of [
    ["/healthz", 503, { error: "unavailable" }, /unavailable/],
    ["/healthz", 200, { ok: false, service: "agent-relay" }, /relay health check did not report success/],
    ["/v1/agents", 200, { agents: [{ id: "probe@test", status: "offline" }] }, /expected agent is offline: probe@test/]
  ]) {
    await t.test(`${route} returns ${status}`, async () => {
      let aborted = 0;
      await assert.rejects(checkRelay({
        expectedAgentId: "probe@test",
        timeoutMs: 100,
        fetchImpl: async (url, { signal }) => {
          if (new URL(url).pathname === route) return Response.json(body, { status });
          return new Promise((resolve, reject) => signal.addEventListener("abort", () => {
            aborted += 1;
            reject(signal.reason);
          }, { once: true }));
        }
      }), expected);
      assert.equal(aborted, 2);
    });
  }
});

test("failed jobs retry up to max attempts, then become failed", () => {
  const store = new Store(":memory:");
  store.registerAgent({ id: "codex@test", hostId: "test", capabilities: ["agent.task"] });
  const job = store.createJob({
    kind: "agent.task",
    requiredCapability: "agent.task",
    maxAttempts: 2,
    requestedBy: "service-monitor",
    targetAgent: "codex@test",
    payload: { prompt: "fail twice" }
  });

  const first = store.claimJob(job.id, "codex@test");
  assert.equal(first.attempts, 1);
  assert.equal(store.failJobBy(job.id, "first failure", "codex@test", first.claim_token).status, "queued");
  assert.equal(store.getPendingWork("codex@test").jobs[0].id, job.id);
  const second = store.claimJob(job.id, "codex@test");
  assert.equal(second.attempts, 2);
  const failed = store.failJobBy(job.id, "second failure", "codex@test", second.claim_token);

  assert.equal(failed.status, "failed");
  assert.equal(failed.attempts, 2);
  assert.equal(failed.max_attempts, 2);
  assert.equal(failed.error, "second failure");
  store.close();
});

test("requeues a running job when its worker goes offline", () => {
  const store = new Store(":memory:");
  store.registerAgent({ id: "probe@test", hostId: "test", capabilities: ["network.probe"] });
  const job = store.createJob({
    kind: "network.probe",
    requiredCapability: "network.probe",
    requestedBy: "service-monitor",
    targetAgent: "probe@test",
    payload: { checks: [] }
  });
  store.claimJob(job.id, "probe@test");
  store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?").run("2000-01-01T00:00:00.000Z", "probe@test");
  store.markStale();

  const [requeued] = store.requeueStaleJobs();
  assert.equal(requeued.status, "queued");
  assert.equal(requeued.claimed_by, null);
  assert.match(requeued.error, /went offline/);

  const terminalJob = store.createJob({
    kind: "network.probe",
    requiredCapability: "network.probe",
    maxAttempts: 1,
    requestedBy: "service-monitor",
    targetAgent: "probe@test",
    payload: { checks: [] }
  });
  store.claimJob(terminalJob.id, "probe@test");
  const [failed] = store.requeueStaleJobs();
  assert.equal(failed.status, "failed");
  assert.ok(failed.completed_at);
  assert.equal(failed.claimed_by, null);
  store.close();
});

test("store startup waits for short locks before enabling WAL", { timeout: 10000 }, async (t) => {
  for (const mode of ["EXCLUSIVE", "IMMEDIATE"]) await t.test(mode, async (t) => {
    const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-startup-lock-"));
    const dbPath = path.join(root, "agent-relay.db");
    const holder = new DatabaseSync(dbPath);
    holder.exec(`PRAGMA journal_mode = DELETE; CREATE TABLE restored (value INTEGER); BEGIN ${mode};
      INSERT INTO restored VALUES (42);`);
    const child = spawn(process.execPath, ["--input-type=module", "-e", `
      import { writeSync } from "node:fs";
      const { Store } = await import(process.argv[1]);
      writeSync(1, "opening\\n");
      const store = new Store(process.argv[2]);
      try {
        const { value } = store.db.prepare("SELECT value FROM restored").get();
        const { journal_mode } = store.db.prepare("PRAGMA journal_mode").get();
        const { timeout } = store.db.prepare("PRAGMA busy_timeout").get();
        console.log(JSON.stringify({ value, journal_mode, timeout }));
      } finally { store.close(); }
    `, new URL("../src/store.js", import.meta.url).href, dbPath], {
      stdio: ["ignore", "pipe", "pipe"]
    });
    const exited = once(child, "close");
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (data) => { stdout += data; });
    child.stderr.on("data", (data) => { stderr += data; });
    t.after(async () => {
      holder.close();
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
      await exited;
      await rm(root, { recursive: true, force: true });
    });

    await Promise.race([
      once(child.stdout, "data", { signal: AbortSignal.timeout(2000) }),
      exited.then(() => assert.fail(`store exited before opening: ${stderr}`))
    ]);
    await delay(150);
    // The child can briefly hold a read lock during WAL promotion.
    holder.exec("PRAGMA busy_timeout = 2000; COMMIT");
    const [code] = await exited;

    assert.equal(code, 0, stderr);
    const [opening, receipt] = stdout.trim().split("\n");
    assert.equal(opening, "opening");
    assert.deepEqual(JSON.parse(receipt), { value: 42, journal_mode: "wal", timeout: 5000 });
  });
});

test("scheduled stale maintenance retries after a database write lock", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-stale-lock-"));
  const dbPath = path.join(root, "agent-relay.db");
  t.mock.timers.enable({ apis: ["Date", "setInterval"], now: Date.UTC(2026, 0, 1) });
  const app = createServer({ dbPath, token: "", previousToken: "" });
  const otherWriter = new DatabaseSync(dbPath);
  t.after(async () => {
    otherWriter.close();
    app.close();
    await rm(root, { recursive: true, force: true });
  });
  const timeout = () => app.store.db.prepare("PRAGMA busy_timeout").get().timeout;
  const markStale = app.store.markStale.bind(app.store);
  t.mock.method(app.store, "markStale", (...args) => {
    assert.equal(timeout(), 0);
    return markStale(...args);
  });
  app.store.registerAgent({ id: "worker", hostId: "host" });
  const job = app.store.createJob({ kind: "agent.task", requestedBy: "operator", targetAgent: "worker" });
  app.store.claimJob(job.id, "worker");
  otherWriter.exec("BEGIN IMMEDIATE");

  t.mock.timers.tick(60_000);
  assert.equal(timeout(), 5000);
  assert.equal(app.store.getAgent("worker").status, "online");
  assert.equal(app.store.getJob(job.id).status, "running");

  otherWriter.exec("ROLLBACK");
  t.mock.timers.tick(15_000);
  assert.equal(timeout(), 5000);
  assert.equal(app.store.getAgent("worker").status, "offline");
  assert.equal(app.store.getJob(job.id).status, "queued");
});

test("scheduled stale maintenance surfaces other database failures", (t) => {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const app = createServer({ dbPath: ":memory:", token: "", previousToken: "" });
  t.after(() => app.close());
  app.store.db.exec("DROP TABLE agents");

  assert.throws(() => t.mock.timers.tick(15_000), /no such table: agents/);
});

test("initial stale maintenance failures close the store before starting the timer", (t) => {
  const busy = Object.assign(new Error("database is locked"), { code: "ERR_SQLITE_ERROR", errcode: 5 });
  const close = t.mock.method(Store.prototype, "close");
  const interval = t.mock.method(globalThis, "setInterval", () => null);
  let openedStore;
  t.mock.method(Store.prototype, "markStale", function () {
    openedStore = this;
    throw busy;
  });
  t.after(() => { if (openedStore && close.mock.callCount() === 0) openedStore.close(); });

  assert.throws(() => createServer({ dbPath: ":memory:", token: "", previousToken: "" }), (error) => error === busy);
  assert.equal(close.mock.callCount(), 1);
  assert.equal(interval.mock.callCount(), 0);
});

test("agent availability reads stay available during a database write lock", async (t) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "agent-relay-agent-read-lock-"));
  const dbPath = path.join(root, "agent-relay.db");
  const timestamp = Date.UTC(2026, 0, 1);
  t.mock.timers.enable({ apis: ["Date"], now: timestamp });
  const store = new Store(dbPath);
  const writer = new DatabaseSync(dbPath);
  t.after(async () => {
    writer.close();
    store.close();
    await rm(root, { recursive: true, force: true });
  });
  store.db.exec("PRAGMA busy_timeout = 0");
  for (const id of ["boundary", "fresh", "offline", "stale"]) {
    store.registerAgent({ id, hostId: "host", capabilities: [id === "fresh" ? "network.probe" : "agent.task"] });
  }
  const setLastSeen = store.db.prepare("UPDATE agents SET last_seen = ? WHERE id = ?");
  setLastSeen.run(new Date(timestamp - 45_000).toISOString(), "boundary");
  setLastSeen.run(new Date(timestamp - 45_001).toISOString(), "stale");
  store.db.exec("UPDATE agents SET status = 'offline' WHERE id = 'offline'");

  writer.exec("BEGIN IMMEDIATE");
  assert.deepEqual(store.listAgents().map(({ id, status }) => [id, status]), [
    ["boundary", "online"], ["fresh", "online"], ["offline", "offline"], ["stale", "offline"]
  ]);
  assert.equal(store.findAgentForHost("host", "agent.task").id, "boundary");
  assert.equal(store.agentSupports("boundary", "agent.task"), true);
  assert.equal(store.agentSupports("offline", "agent.task"), false);
  assert.equal(store.agentSupports("stale", "agent.task"), false);
  assert.equal(store.getAgent("stale").status, "online");

  writer.exec("ROLLBACK");
  assert.equal(store.markStale(), 1);
  assert.equal(store.getAgent("stale").status, "offline");
});
