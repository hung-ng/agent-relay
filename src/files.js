import path from "node:path";
import { randomUUID } from "node:crypto";
import { chmodSync, closeSync, fchmodSync, fstatSync, lstatSync, openSync } from "node:fs";
import { mkdir, open, rename, unlink } from "node:fs/promises";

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
