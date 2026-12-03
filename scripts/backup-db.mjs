#!/usr/bin/env node
import { execFile, fork } from "node:child_process";
import { constants, createReadStream } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { DatabaseSync } from "node:sqlite";
import { link, lstat, mkdir, mkdtemp, open, readdir, realpath, rm, stat, unlink } from "node:fs/promises";
import { preparePrivateLockFile, sqliteFilename } from "../src/files.js";

const execFileAsync = promisify(execFile);
const BACKUP_FILENAME = /^agent-relay-\d{8}T\d{9}Z\.db$/;
const PARTIAL_SUFFIX = ".partial";
const ROLLBACK_JOURNAL_SUFFIX = "-journal";
const HARD_LINKED_WAL_ERROR = "cannot back up a WAL database with multiple hard links";
const LOCK_FILENAME = ".backup-lock.sqlite";

export async function backupDatabase({
  dbPath = process.env.AGENT_RELAY_DB ?? path.resolve("data/agent-relay.db"),
  backupDir = process.env.AGENT_RELAY_BACKUP_DIR ?? path.resolve("data/backups"),
  retention = Number(process.env.AGENT_RELAY_BACKUP_RETENTION ?? 7),
  clock = () => new Date()
} = {}) {
  if (!dbPath || dbPath === ":memory:") throw new Error("a file-backed SQLite database is required");
  const keep = Math.max(1, Number.isFinite(retention) ? Math.floor(retention) : 7);
  const timestamp = clock().getTime();
  await mkdir(backupDir, { recursive: true, mode: 0o700 });
  const directory = await realpath(backupDir);
  const { dev, ino } = await stat(directory, { bigint: true });
  const directoryIdentity = { dev, ino };
  const sourcePath = absolutePath(dbPath);
  const source = await readSourceIdentity(sourcePath);
  const stagingDirectory = await createStagingDirectory(directory, absolutePath(tmpdir()));
  try {
    const { name, ...result } = await runBackupChild(directory, {
      dbPath: sourcePath, sourceIdentity: { dev: source.dev, ino: source.ino },
      requestedDir: absolutePath(backupDir), stagingDirectory, directory, directoryIdentity, timestamp, keep
    });
    await checkBackupDirectory(backupDir, directoryIdentity);
    return { path: path.join(backupDir, name), ...result };
  } finally {
    // The caller can clean up staging even when the operation process is killed.
    await rm(stagingDirectory, { recursive: true, force: true }).catch(() => {});
  }
}

function absolutePath(filename) {
  if (filename instanceof URL) return fileURLToPath(filename);
  const cwd = process.cwd();
  const prefix = cwd.endsWith(path.sep) ? cwd : `${cwd}${path.sep}`;
  if (Buffer.isBuffer(filename)) {
    return path.isAbsolute(filename.toString("latin1")) ? filename : Buffer.concat([Buffer.from(prefix), filename]);
  }
  if (process.platform === "win32") return path.resolve(filename);
  return path.isAbsolute(filename) ? filename : `${prefix}${filename}`;
}

function runBackupChild(cwd, request) {
  return new Promise((resolve, reject) => {
    // A private cwd keeps relative filesystem operations on the locked inode even after a directory rename.
    const child = fork(fileURLToPath(import.meta.url), ["--backup-child"], {
      cwd, serialization: "advanced", execArgv: [], stdio: ["ignore", "inherit", "inherit", "ipc"]
    });
    let response;
    child.once("message", (message) => { response = message; });
    child.once("error", reject);
    child.once("close", (code, signal) => {
      if (response?.error) reject(Object.assign(new Error(response.error.message), response.error));
      else if (code === 0 && response?.result) resolve(response.result);
      else reject(new Error(`backup process exited without a result (${signal ?? code})`));
    });
    child.send(request, (error) => {
      if (!error) return;
      child.kill();
      reject(error);
    });
  });
}

async function backupInDirectory({ dbPath, sourceIdentity, requestedDir, stagingDirectory, directory, directoryIdentity, timestamp, keep }, signal) {
  let mutex;
  const checkLock = async () => {
    if (mutex && !await mutex.isCurrent()) throw new Error("backup lock was replaced during backup");
  };
  const checkDestination = async () => {
    if (!process.connected) throw new Error("backup caller disconnected");
    await checkBackupDirectory(".", directoryIdentity);
    await checkBackupDirectory(requestedDir, directoryIdentity);
    await checkLock();
    signal.throwIfAborted();
  };
  let source;
  let ownedPartial;
  try {
    await readSourceIdentity(dbPath, sourceIdentity);
    await checkDestination();
    await checkBackupDirectory(directory, directoryIdentity);
    mutex = acquireMutex(directory);
    await checkBackupDirectory(directory, directoryIdentity);
    await checkDestination();
    const currentSource = await checkSourceForBackup(dbPath, sourceIdentity);
    source = new DatabaseSync(sqliteFilename(dbPath), { readOnly: true });
    source.exec("PRAGMA busy_timeout = 5000;");
    // The source can enter WAL mode between the header read and SQLite opening it.
    if (currentSource.nlink > 1n && source.prepare("PRAGMA journal_mode").get().journal_mode === "wal") {
      throw new Error(HARD_LINKED_WAL_ERROR);
    }
    if (source.prepare("PRAGMA page_count").get().page_count === 0) {
      throw new Error("source database file is empty");
    }
    const sourceHasSchema = hasSchema(source);
    await cleanPartialBackups(dbPath, sourceIdentity, checkDestination);
    const { backupPath, partialPath } = await findBackupPaths(timestamp, sourceIdentity);
    // SQLite may expand a relative name to an absolute path, so its output stays outside the destination tree.
    const stagedSnapshot = path.join(stagingDirectory, "snapshot.db");
    await checkDestination();
    const partial = await open(partialPath, "wx", 0o600);
    let integrity;
    try {
      ownedPartial = { path: partialPath, identity: await partial.stat({ bigint: true }) };
      signal.throwIfAborted();
      source.exec(`VACUUM INTO '${escapeSqlString(stagedSnapshot)}'`);
      source.close();
      source = null;

      await checkDestination();
      integrity = verifyIntegrity(stagedSnapshot, sourceHasSchema);
      if (integrity !== "ok") throw new Error(`backup integrity check failed: ${integrity}`);
      await partial.writeFile(createReadStream(stagedSnapshot, { signal }), { signal });
      signal.throwIfAborted();
      await partial.chmod(0o600);
      await partial.sync();
    } finally { await partial.close(); }
    await rm(stagingDirectory, { recursive: true, force: true });
    // A writer could change journal mode after the source was opened.
    await checkSourceForBackup(dbPath, sourceIdentity);
    if (!await matchesRegularFile(partialPath, ownedPartial.identity)) throw new Error("backup partial was replaced during backup");
    await checkDestination();
    try {
      // Publish the verified file only if the final name is still free.
      await link(partialPath, backupPath);
    } catch (error) {
      if (error.code !== "EEXIST") throw error;
      throw new Error(`backup destination already exists at ${backupPath}`, { cause: error });
    }
    const snapshotIdentity = ownedPartial.identity;
    const checkPublished = async () => {
      const published = await statIfExists(lstat, backupPath);
      if (!published?.isFile() || !sameFile(published, snapshotIdentity)) {
        throw new Error("published snapshot was replaced during backup");
      }
      await checkDestination();
    };
    await checkPublished();
    if (process.platform === "darwin" || process.platform === "linux") await syncPath(".", "r");
    // Keep the partial linked until retention finishes so the verified inode cannot be reused.
    const removed = await pruneBackups(keep, backupPath, dbPath, sourceIdentity, checkPublished, checkDestination);
    if (!await matchesRegularFile(partialPath, ownedPartial.identity)) throw new Error("backup partial was replaced during backup");
    await checkPublished();
    await unlink(partialPath);
    ownedPartial = null;
    await checkPublished();
    return { name: backupPath, integrity, removed, retained: keep };
  } finally {
    try {
      source?.close();
    } finally {
      try {
        if (ownedPartial) {
          await unlinkMatchingFile(ownedPartial.path, ownedPartial.identity, checkLock).catch(() => {});
        }
        if (stagingDirectory) await rm(stagingDirectory, { recursive: true, force: true }).catch(() => {});
      } finally { mutex?.release(); }
    }
  }
}

async function createStagingDirectory(destination, temporaryRoot) {
  const root = await realpath(temporaryRoot);
  const relative = path.relative(destination, root);
  const outsideDestination = path.isAbsolute(relative) || relative === ".." || relative.startsWith(`..${path.sep}`);
  return mkdtemp(path.join(outsideDestination ? root : path.dirname(destination), "agent-relay-backup-"));
}

async function findBackupPaths(timestamp, sourceIdentity) {
  for (let time = timestamp; ; time += 1) {
    const stamp = new Date(time).toISOString().replace(/[-:]/g, "").replace(".", "");
    const backupPath = `agent-relay-${stamp}.db`;
    const partialPath = `${backupPath}${PARTIAL_SUFFIX}`;
    const entry = await statIfExists(lstat, backupPath);
    const destination = entry?.isSymbolicLink() ? await statIfExists(stat, backupPath) : entry;
    if (destination && sameFile(destination, sourceIdentity)) throw new Error("backup destination must differ from the source database");
    if (entry || await statIfExists(lstat, partialPath)) continue;
    if (await statIfExists(lstat, `${partialPath}${ROLLBACK_JOURNAL_SUFFIX}`)) continue;
    return { backupPath, partialPath };
  }
}

async function statIfExists(readStat, filename) {
  try {
    return await readStat(filename, { bigint: true });
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    return null;
  }
}

async function checkBackupDirectory(directory, expected) {
  const identity = await statIfExists(stat, directory);
  if (!identity || !sameFile(identity, expected)) throw new Error("backup directory was replaced during backup");
}

async function matchesRegularFile(filename, identity) {
  const entry = await statIfExists(lstat, filename);
  return entry?.isFile() && sameFile(entry, identity);
}

async function unlinkMatchingFile(filename, identity, check) {
  if (!await matchesRegularFile(filename, identity)) return false;
  await check();
  try {
    await unlink(filename);
    return true;
  } catch (error) {
    if (error.code !== "ENOENT") throw error;
    return false;
  }
}

async function restrictSnapshotPermissions(filename, identity, dbPath, sourceIdentity, checkPublished) {
  const flags = (constants.O_NOFOLLOW ?? 0) | (constants.O_NONBLOCK ?? 0);
  let snapshot;
  try {
    snapshot = await open(filename, flags | constants.O_RDONLY).catch((error) => {
      if (error.code !== "EACCES" && error.code !== "EPERM") throw error;
      return open(filename, flags | constants.O_WRONLY);
    });
  } catch (error) {
    if (["ENOENT", "ELOOP", "EISDIR", "EACCES", "EPERM"].includes(error.code)) return false;
    throw error;
  }
  try {
    const actual = await snapshot.stat({ bigint: true });
    if (!actual.isFile() || !sameFile(actual, identity)) return false;
    await readSourceIdentity(dbPath, sourceIdentity);
    await checkPublished();
    if ((actual.mode & 0o7777n) !== 0o600n) await snapshot.chmod(0o600);
  } finally {
    await snapshot.close();
  }
  return matchesRegularFile(filename, identity);
}

async function syncPath(filename, flags) {
  const handle = await open(filename, flags);
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function readSourceIdentity(filename, expected) {
  const identity = await stat(filename, { bigint: true }).catch((error) => {
    if (error.code === "ENOENT") throw new Error("unable to open database: source file does not exist", { cause: error });
    throw error;
  });
  if (expected && !sameFile(identity, expected)) throw new Error("source database was replaced during backup");
  if (identity.size === 0n) throw new Error("source database file is empty");
  return identity;
}

async function checkSourceForBackup(filename, expected) {
  const identity = await readSourceIdentity(filename, expected);
  if (identity.nlink <= 1n) return identity;
  await rejectHardLinkedWal(filename, identity);
  return readSourceIdentity(filename, expected);
}

async function rejectHardLinkedWal(filename, identity) {
  const sourcePath = filename instanceof URL ? fileURLToPath(filename) : filename;
  const encodedPath = Buffer.from(sourcePath).toString("base64");
  // Closing a raw descriptor in this process could drop locks held by an open SQLite connection.
  const { stdout } = await execFileAsync(process.execPath, ["--input-type=module", "--eval", `
    import { closeSync, fstatSync, openSync, readSync } from "node:fs";
    const fd = openSync(Buffer.from(process.argv[1], "base64"), "r");
    try {
      const { dev, ino } = fstatSync(fd, { bigint: true });
      const header = Buffer.alloc(20);
      const bytesRead = readSync(fd, header, 0, header.length, 0);
      process.stdout.write(JSON.stringify({
        dev: dev.toString(),
        ino: ino.toString(),
        header: header.subarray(0, bytesRead).toString("hex")
      }));
    } finally {
      closeSync(fd);
    }
  `, "--", encodedPath]);
  const { dev, ino, header } = JSON.parse(stdout);
  if (!sameFile({ dev: BigInt(dev), ino: BigInt(ino) }, identity)) {
    throw new Error("source database was replaced during backup");
  }
  const bytes = Buffer.from(header, "hex");
  // Header offsets 18 and 19 hold the SQLite file-format write and read versions.
  if (bytes.toString("utf8", 0, 16) === "SQLite format 3\0" && (bytes[18] === 2 || bytes[19] === 2)) {
    throw new Error(HARD_LINKED_WAL_ERROR);
  }
}

function acquireMutex(directory) {
  const identity = preparePrivateLockFile(LOCK_FILENAME, "backup lock");
  const lock = pathToFileURL(path.join(directory, LOCK_FILENAME));
  // If the directory moves just as SQLite opens the lock, SQLite must not create a lock elsewhere.
  lock.searchParams.set("mode", "rw");
  const database = new DatabaseSync(lock.href);
  try {
    database.exec("PRAGMA busy_timeout = 0; BEGIN EXCLUSIVE;");
  } catch (error) {
    database.close();
    if (error.errcode === 5 || error.errcode === 6) throw new Error("a database backup is already running");
    throw error;
  }
  let lost = false;
  return {
    async isCurrent() {
      if (lost) return false;
      const current = await statIfExists(lstat, LOCK_FILENAME);
      lost = !current?.isFile() || current.nlink !== 1n || !sameFile(current, identity);
      return !lost;
    },
    release() {
      try { database.exec("ROLLBACK"); }
      finally { database.close(); }
    }
  };
}

function sameFile(left, right) {
  return left.dev === right.dev && left.ino === right.ino;
}

async function cleanPartialBackups(dbPath, sourceIdentity, checkDestination) {
  for (const entry of await readdir(".", { withFileTypes: true })) {
    if (!entry.isFile()) continue;
    const isJournal = entry.name.endsWith(ROLLBACK_JOURNAL_SUFFIX);
    const partialName = isJournal ? entry.name.slice(0, -ROLLBACK_JOURNAL_SUFFIX.length) : entry.name;
    if (!partialName.endsWith(PARTIAL_SUFFIX)) continue;
    if (!BACKUP_FILENAME.test(partialName.slice(0, -PARTIAL_SUFFIX.length))) continue;
    const filename = entry.name;
    const candidate = await statIfExists(lstat, filename);
    if (!candidate?.isFile() || sameFile(candidate, sourceIdentity)) continue;
    if (isJournal) {
      const partial = await statIfExists(stat, partialName);
      if (partial && sameFile(partial, sourceIdentity)) continue;
    }
    await readSourceIdentity(dbPath, sourceIdentity);
    await unlinkMatchingFile(filename, candidate, checkDestination);
  }
}

function hasSchema(database) {
  return Boolean(database.prepare("SELECT 1 FROM sqlite_schema LIMIT 1").get());
}

function verifyIntegrity(filename, sourceHasSchema) {
  const database = new DatabaseSync(sqliteFilename(filename), { readOnly: true });
  try {
    const row = database.prepare("PRAGMA integrity_check").get();
    const integrity = row?.integrity_check ?? "unknown";
    if (integrity === "ok" && sourceHasSchema && !hasSchema(database)) {
      throw new Error("backup has no schema after copying an initialized source");
    }
    return integrity;
  } finally {
    database.close();
  }
}

async function pruneBackups(retention, currentBackup, dbPath, sourceIdentity, checkPublished, checkDestination) {
  await readSourceIdentity(dbPath, sourceIdentity);
  const snapshots = [];
  for (const entry of await readdir(".", { withFileTypes: true })) {
    if (!entry.isFile() || !BACKUP_FILENAME.test(entry.name) || entry.name === currentBackup) continue;
    const identity = await statIfExists(lstat, entry.name);
    if (identity?.isFile() && !sameFile(identity, sourceIdentity)) snapshots.push({ name: entry.name, identity });
  }
  snapshots.sort((left, right) => right.name.localeCompare(left.name));
  const keepPrevious = retention - 1;
  const keepers = snapshots.slice(0, keepPrevious);
  const removed = [];
  for (const { name, identity } of keepers) {
    if (!await restrictSnapshotPermissions(name, identity, dbPath, sourceIdentity, checkPublished)) return removed;
  }
  for (const { name, identity } of snapshots.slice(keepPrevious)) {
    await readSourceIdentity(dbPath, sourceIdentity);
    await checkPublished();
    const present = await Promise.all(keepers.map((keeper) => matchesRegularFile(keeper.name, keeper.identity)));
    if (!present.every(Boolean)) break;
    if (await unlinkMatchingFile(name, identity, checkDestination)) removed.push(name);
  }
  return removed;
}

function escapeSqlString(value) {
  return value.replaceAll("'", "''");
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain && process.argv[2] === "--backup-child" && process.send) {
  process.once("message", async (request) => {
    const caller = new AbortController();
    const disconnect = () => caller.abort(new Error("backup caller disconnected"));
    process.once("disconnect", disconnect);
    let response;
    try {
      response = { result: await backupInDirectory(request, caller.signal) };
    } catch (error) {
      const { message, code, errno, errcode } = error ?? {};
      response = { error: { message: message ?? String(error), code, errno, errcode } };
    } finally {
      process.off("disconnect", disconnect);
    }
    if (process.connected) process.send(response, () => { if (process.connected) process.disconnect(); });
  });
} else if (isMain) {
  backupDatabase()
    .then((result) => console.log(JSON.stringify(result)))
    .catch((error) => {
      console.error(`database backup failed: ${error.message}`);
      process.exitCode = 1;
    });
}
