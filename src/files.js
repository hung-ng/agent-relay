import path from "node:path";
import { randomUUID } from "node:crypto";
import { chmodSync, closeSync, fchmodSync, fstatSync, lstatSync, openSync } from "node:fs";
import { mkdir, open, readlink, realpath, rename, stat, unlink } from "node:fs/promises";

export function ignoreUnavailableMetadata(error) {
  if (!["ENOENT", "ENOTDIR", "ENAMETOOLONG", "ELOOP", "EACCES", "EPERM", "EINVAL"].includes(error.code)) throw error;
  return null;
}

export async function pathInResolvedDirectory(filename) {
  const parent = path.dirname(filename);
  if (parent === filename) return path.resolve(filename);
  return path.join(await resolvedDirectoryPath(parent, new Set()), path.basename(filename));
}

async function resolvedDirectoryPath(directory, links) {
  const physical = await realpath(directory).catch(ignoreUnavailableMetadata);
  if (physical) return physical;
  const parent = path.dirname(directory);
  if (parent === directory) return path.resolve(directory);
  const physicalParent = await resolvedDirectoryPath(parent, links);
  const entry = path.join(physicalParent, path.basename(directory));
  const target = await readlink(entry).catch(ignoreUnavailableMetadata);
  if (!target || links.has(entry)) return entry;
  links.add(entry);
  try { return await resolvedDirectoryPath(linkTarget(physicalParent, target), links); }
  finally { links.delete(entry); }
}

function linkTarget(parent, target) {
  return path.isAbsolute(target) ? target : `${parent}${path.sep}${target}`;
}

export async function symlinkLocations(filename, { includeParents = false } = {}) {
  const paths = new Set();
  const visited = new Set();
  const pending = [filename];
  while (pending.length) {
    const entry = pending.pop();
    if (visited.has(entry)) continue;
    visited.add(entry);
    const location = await pathInResolvedDirectory(entry);
    paths.add(location);
    const parent = path.dirname(entry);
    if (includeParents && parent !== entry) pending.push(parent);
    const target = await readlink(entry).catch(ignoreUnavailableMetadata);
    if (target) pending.push(linkTarget(path.dirname(location), target));
  }
  return paths;
}

export function foldFilePath(filename) {
  return filename.normalize("NFC").toUpperCase();
}

export function sameFileIdentity(first, second) {
  return Boolean(first && second && first.dev === second.dev && first.ino === second.ino);
}

export async function fileIdentityMatches(identity, otherPaths) {
  if (!identity) return false;
  const files = await Promise.all(otherPaths.map((filename) => stat(filename, { bigint: true }).catch(ignoreUnavailableMetadata)));
  return files.some((file) => sameFileIdentity(identity, file));
}

export async function fileConflictsWithPaths(filename, otherPaths) {
  const identity = await stat(filename, { bigint: true }).catch(ignoreUnavailableMetadata);
  if (await fileIdentityMatches(identity, otherPaths)) return true;
  // A missing file has no inode to compare on case-insensitive filesystems.
  const nameKey = (location) => identity ? location : foldFilePath(location);
  const names = new Set(otherPaths.map(nameKey));
  for (const location of await symlinkLocations(filename)) {
    if (names.has(nameKey(location))) return true;
  }
  return false;
}

export function sqliteFilename(filename) {
  // Prefix literal paths that SQLite would interpret as a URI or an in-memory database.
  if (typeof filename === "string" && filename.startsWith("file:")) return `./${filename}`;
  if (Buffer.isBuffer(filename)) {
    const name = filename.toString("latin1");
    if (name.startsWith("file:") || name === ":memory:") return Buffer.concat([Buffer.from("./"), filename]);
  }
  return filename;
}

export function preparePrivateLockFile(filename, description) {
  let descriptor;
  try {
    descriptor = openSync(filename, "wx", 0o600);
  } catch (error) {
    if (error.code !== "EEXIST") throw error;
    const entry = lstatSync(filename, { bigint: true });
    if (!entry.isFile() || entry.nlink !== 1n) throw new Error(`${description} must be a regular file without aliases`);
    if ((entry.mode & 0o777n) !== 0o600n) chmodSync(filename, 0o600);
    return entry;
  }
  try {
    fchmodSync(descriptor, 0o600);
    return fstatSync(descriptor, { bigint: true });
  }
  finally { closeSync(descriptor); }
}

export async function writePrivateFile(filename, content, { install = rename } = {}) {
  const directory = path.dirname(filename);
  await mkdir(directory, { recursive: true, mode: 0o700 });
  const temporary = path.join(directory, `.${path.basename(filename)}.${randomUUID()}.tmp`);
  let handle;
  try {
    handle = await open(temporary, "wx", 0o600);
    await handle.writeFile(content);
    await handle.sync();
    await handle.close();
    handle = null;
    await install(temporary, filename);
  } finally {
    await handle?.close();
    await unlink(temporary).catch((error) => { if (error.code !== "ENOENT") throw error; });
  }
}
