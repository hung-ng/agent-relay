#!/usr/bin/env node
import { execFile } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { DatabaseSync } from "node:sqlite";
import { chmod, lstat, mkdir, open, readdir, realpath, rename, stat, unlink, writeFile } from "node:fs/promises";
import { preparePrivateLockFile, sqliteFilename } from "../src/files.js";

const execFileAsync = promisify(execFile);
const BACKUP_FILENAME = /^agent-relay-\d{8}T\d{9}Z\.db$/;
const PARTIAL_SUFFIX = ".partial";
const ROLLBACK_JOURNAL_SUFFIX = "-journal";
const HARD_LINKED_WAL_ERROR = "cannot back up a WAL database with multiple hard links";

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
  // The lock and snapshot must stay in one physical directory if a symlink changes.
  const directory = await realpath(backupDir);
  const directoryIdentity = await stat(directory, { bigint: true });
  const checkDestination = async () => {
    await checkBackupDirectory(backupDir, directoryIdentity);
    if (directory !== backupDir) await checkBackupDirectory(directory, directoryIdentity);
  };
  const sourceIdentity = await readSourceIdentity(dbPath);
  let source;
  let release;
  let ownedPartialPath;
  try {
    release = acquireMutex(path.join(directory, ".backup-lock.sqlite"));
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
    await cleanPartialBackups(directory, dbPath, sourceIdentity, checkDestination);
    const { backupPath, partialPath } = await findBackupPaths(directory, timestamp, sourceIdentity);
    await checkDestination();
    await writeFile(partialPath, "", { flag: "wx", mode: 0o600 });
    ownedPartialPath = partialPath;
    source.exec(`VACUUM INTO '${escapeSqlString(sqliteFilename(partialPath))}'`);
    source.close();
    source = null;

    await checkDestination();
    const integrity = verifyIntegrity(partialPath, sourceHasSchema);
    if (integrity !== "ok") throw new Error(`backup integrity check failed: ${integrity}`);
    await chmod(partialPath, 0o600);
    await syncPath(partialPath, "r+");
    // A writer could change journal mode after the source was opened.
    await checkSourceForBackup(dbPath, sourceIdentity);
    await checkDestination();
    await rename(partialPath, backupPath);
    ownedPartialPath = null;
    await checkDestination();
    if (process.platform === "darwin" || process.platform === "linux") await syncPath(directory, "r");

    const backupName = path.basename(backupPath);
    const removed = await pruneBackups(directory, keep, backupName, dbPath, sourceIdentity, checkDestination);
    await checkDestination();
    return { path: path.join(backupDir, backupName), integrity, removed, retained: keep };
  } finally {
    try {
      source?.close();
    } finally {
      try {
        if (ownedPartialPath) {
          await checkBackupDirectory(directory, directoryIdentity).then(() => unlink(ownedPartialPath)).catch(() => {});
        }
      } finally { release?.(); }
    }
  }
}

async function findBackupPaths(backupDir, timestamp, sourceIdentity) {
  for (let time = timestamp; ; time += 1) {
    const stamp = new Date(time).toISOString().replace(/[-:]/g, "").replace(".", "");
    const backupPath = path.join(backupDir, `agent-relay-${stamp}.db`);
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

function acquireMutex(filename) {
  preparePrivateLockFile(filename, "backup lock");
  const database = new DatabaseSync(sqliteFilename(filename));
  try {
    database.exec("PRAGMA busy_timeout = 0; BEGIN EXCLUSIVE;");
  } catch (error) {
    database.close();
    if (error.errcode === 5 || error.errcode === 6) throw new Error("a database backup is already running");
    throw error;
  }
  return () => {
    try { database.exec("ROLLBACK"); }
    finally { database.close(); }
  };
}

function sameFile(left, right) {
  return left.dev === right.dev && left.ino === right.ino;
}

async function cleanPartialBackups(backupDir, dbPath, sourceIdentity, checkDestination) {
  for (const entry of await readdir(backupDir, { withFileTypes: true })) {
    if (!entry.isFile()) continue;
    const isJournal = entry.name.endsWith(ROLLBACK_JOURNAL_SUFFIX);
    const partialName = isJournal ? entry.name.slice(0, -ROLLBACK_JOURNAL_SUFFIX.length) : entry.name;
    if (!partialName.endsWith(PARTIAL_SUFFIX)) continue;
    if (!BACKUP_FILENAME.test(partialName.slice(0, -PARTIAL_SUFFIX.length))) continue;
    const filename = path.join(backupDir, entry.name);
    const candidate = await stat(filename, { bigint: true });
    if (sameFile(candidate, sourceIdentity)) continue;
    if (isJournal) {
      const partial = await statIfExists(stat, path.join(backupDir, partialName));
      if (partial && sameFile(partial, sourceIdentity)) continue;
    }
    await readSourceIdentity(dbPath, sourceIdentity);
    await checkDestination();
    await unlink(filename);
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

async function pruneBackups(backupDir, retention, currentBackup, dbPath, sourceIdentity, checkDestination) {
  await readSourceIdentity(dbPath, sourceIdentity);
  const names = [];
  for (const entry of await readdir(backupDir, { withFileTypes: true })) {
    if (!entry.isFile() || !BACKUP_FILENAME.test(entry.name) || entry.name === currentBackup) continue;
    const candidate = await stat(path.join(backupDir, entry.name), { bigint: true });
    if (!sameFile(candidate, sourceIdentity)) names.push(entry.name);
  }
  names.sort().reverse();
  names.unshift(currentBackup);
  const removed = [];
  for (const name of names.slice(0, retention)) {
    await checkDestination();
    await chmod(path.join(backupDir, name), 0o600);
  }
  for (const name of names.slice(retention)) {
    await readSourceIdentity(dbPath, sourceIdentity);
    await checkDestination();
    await unlink(path.join(backupDir, name));
    removed.push(name);
  }
  return removed;
}

function escapeSqlString(value) {
  return value.replaceAll("'", "''");
}

const isMain = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  backupDatabase()
    .then((result) => console.log(JSON.stringify(result)))
    .catch((error) => {
      console.error(`database backup failed: ${error.message}`);
      process.exitCode = 1;
    });
}
