#!/usr/bin/env node
import { execFile } from "node:child_process";
import path from "node:path";
import { constants } from "node:fs";
import { access, lstat, mkdir, open, readFile, readlink, realpath, rename, stat } from "node:fs/promises";
import { isIP } from "node:net";
import { domainToASCII } from "node:url";
import { promisify } from "node:util";
import {
  fileConflictsWithPaths, foldFilePath, ignoreUnavailableMetadata, pathInResolvedDirectory,
  sameFileIdentity, symlinkLocations, writePrivateFile
} from "../src/files.js";
import { normalizeRelayBaseUrl } from "../src/http.js";
import { validateAgentId } from "../src/identifiers.js";
import { monitorStateFiles } from "../src/monitor-files.js";
import { defaultWorkerCapabilities } from "../src/routing.js";

const execFileAsync = promisify(execFile);

async function main() {
  const args = process.argv.slice(2);
  if (args.length !== 2 || args.some((arg) => !arg)) {
    console.error("usage: node scripts/render-launchd.mjs TEMPLATE OUTPUT");
    process.exitCode = 2;
    return;
  }
  const [templatePath, outputPath] = args;

  const root = process.env.AGENT_RELAY_ROOT;
  const data = process.env.AGENT_RELAY_DATA ?? (root ? path.join(root, "data") : undefined);
  const logDir = process.env.AGENT_RELAY_LOG_DIR ?? (data ? path.join(data, "logs") : undefined);
  const agentKind = process.env.AGENT_KIND ?? "probe";
  const relayHost = process.env.AGENT_RELAY_HOST ?? "127.0.0.1";
  const relayPort = process.env.AGENT_RELAY_PORT ?? "8787";
  const monitorUrl = process.env.AGENT_RELAY_MONITOR_URL;
  const values = {
    NODE_BIN: process.env.NODE_BIN ?? process.execPath,
    AGENT_RELAY_PATH: process.env.AGENT_RELAY_PATH ?? process.env.PATH ?? "/usr/bin:/bin",
    AGENT_RELAY_ROOT: root,
    AGENT_RELAY_DATA: data,
    AGENT_RELAY_LOG_DIR: logDir,
    AGENT_RELAY_TOKEN: process.env.AGENT_RELAY_TOKEN ?? "",
    AGENT_RELAY_PREVIOUS_TOKEN: process.env.AGENT_RELAY_PREVIOUS_TOKEN ?? "",
    AGENT_RELAY_TASK_TIMEOUT_MS: process.env.AGENT_RELAY_TASK_TIMEOUT_MS ?? "600000",
    AGENT_RELAY_HOST: relayHost,
    AGENT_RELAY_PORT: relayPort,
    AGENT_RELAY_URL: process.env.AGENT_RELAY_URL,
    AGENT_RELAY_TOKEN_FILE: process.env.AGENT_RELAY_TOKEN_FILE ?? (data ? path.join(data, "agent-relay.token") : undefined),
    AGENT_RELAY_MONITOR_URL: monitorUrl,
    AGENT_RELAY_MONITOR_AGENT_ID: process.env.AGENT_RELAY_MONITOR_AGENT_ID ?? process.env.AGENT_ID ?? "probe@hung-mini",
    AGENT_RELAY_MONITOR_CAPABILITY: process.env.AGENT_RELAY_MONITOR_CAPABILITY ?? "network.probe",
    AGENT_RELAY_BACKUP_RETENTION: process.env.AGENT_RELAY_BACKUP_RETENTION ?? "7",
    AGENT_ID: process.env.AGENT_ID,
    HOST_ID: process.env.HOST_ID,
    AGENT_KIND: agentKind,
    AGENT_CAPABILITIES: process.env.AGENT_CAPABILITIES || defaultWorkerCapabilities(agentKind).join(",")
  };

  const template = await readFile(templatePath, "utf8");
  const placeholders = /@@([A-Z0-9_]+)@@/g;
  const names = new Set([...template.matchAll(placeholders)].map((match) => match[1]));
  if (names.has("AGENT_RELAY_MONITOR_URL") && monitorUrl === undefined) {
    values.AGENT_RELAY_MONITOR_URL = `http://${monitorHostname(relayHost)}:${relayPort}`;
    names.add("AGENT_RELAY_PORT");
  }
  for (const name of names) {
    if (!Object.hasOwn(values, name) || values[name] === undefined || (values[name] === "" && !["AGENT_RELAY_TOKEN", "AGENT_RELAY_PREVIOUS_TOKEN"].includes(name))) {
      throw new Error(`missing value for ${name}`);
    }
    if (/[\u0000-\u0008\u000b\u000c\u000e-\u001f\ud800-\udfff\ufffe\uffff]/u.test(values[name])) {
      throw new Error(`invalid XML character in ${name}`);
    }
  }
  if (names.has("AGENT_RELAY_PREVIOUS_TOKEN") && values.AGENT_RELAY_PREVIOUS_TOKEN && !values.AGENT_RELAY_TOKEN) {
    throw new Error("AGENT_RELAY_PREVIOUS_TOKEN requires AGENT_RELAY_TOKEN");
  }
  for (const name of ["NODE_BIN", "AGENT_RELAY_ROOT", "AGENT_RELAY_DATA", "AGENT_RELAY_LOG_DIR", "AGENT_RELAY_TOKEN_FILE"]) {
    if (names.has(name) && !path.isAbsolute(values[name])) throw new Error(`${name} must be an absolute path`);
  }
  if (names.has("AGENT_ID")) {
    validateAgentId(values.AGENT_ID, "AGENT_ID");
    if (/[/\\]/.test(values.AGENT_ID)) throw new Error("AGENT_ID must not contain path separators");
  }
  for (const [name, maximum] of [["AGENT_RELAY_PORT", 65535], ["AGENT_RELAY_TASK_TIMEOUT_MS", Number.MAX_SAFE_INTEGER], ["AGENT_RELAY_BACKUP_RETENTION", Number.MAX_SAFE_INTEGER]]) {
    if (!names.has(name)) continue;
    const value = Number(values[name]);
    if (!/^\d+$/.test(values[name]) || !Number.isSafeInteger(value) || value < 1 || value > maximum) {
      throw new Error(`${name} must be an integer between 1 and ${maximum}`);
    }
  }
  for (const name of ["AGENT_RELAY_URL", "AGENT_RELAY_MONITOR_URL"]) {
    if (names.has(name)) normalizeRelayBaseUrl(values[name], name);
  }
  if (names.has("AGENT_RELAY_ROOT") && !(await stat(root)).isDirectory()) throw new Error("AGENT_RELAY_ROOT must be a directory");
  if (names.has("NODE_BIN")) {
    if (!(await stat(values.NODE_BIN)).isFile()) throw new Error("NODE_BIN must be a file");
    await access(values.NODE_BIN, constants.X_OK);
    const runtimePath = names.has("AGENT_RELAY_PATH") ? values.AGENT_RELAY_PATH : "/usr/bin:/bin:/usr/sbin:/sbin";
    await validateNodeRuntime(values.NODE_BIN, names.has("AGENT_RELAY_ROOT") ? root : undefined, runtimePath);
  }

  const directories = new Set();
  if (names.has("AGENT_RELAY_DATA")) directories.add(data);
  if (names.has("AGENT_RELAY_LOG_DIR")) directories.add(logDir);
  for (const suffix of ["logs", "backups"]) {
    if (template.includes(`@@AGENT_RELAY_DATA@@/${suffix}`)) directories.add(path.join(data, suffix));
  }
  const plannedDirectories = [];
  const missingDirectories = [];
  for (const directory of [...directories, path.dirname(outputPath)]) {
    const { realPath, missing } = await validateDirectory(directory, { plannedDirectories });
    plannedDirectories.push(realPath);
    if (missing) missingDirectories.push(realPath);
  }
  const output = await lstat(outputPath).catch((error) => { if (error.code !== "ENOENT") throw error; });
  if (output?.isDirectory()) throw new Error("output must be a file");

  const protectedFiles = [{ filename: templatePath, description: "the input template" }];
  if (names.has("AGENT_RELAY_TOKEN_FILE")) {
    protectedFiles.push({ filename: values.AGENT_RELAY_TOKEN_FILE, description: "AGENT_RELAY_TOKEN_FILE" });
  }
  const rendered = template.replace(placeholders, (_, name) => escapeXml(values[name]));
  const { logs, monitorFiles } = readLaunchdPaths(rendered);
  const protectedFromLogs = [...protectedFiles, ...monitorFiles];
  const protectedFromPlist = [...protectedFromLogs, ...logs];
  await assertSeparateNewDirectories(missingDirectories, [{ filename: outputPath, description: "the output plist" }, ...protectedFromPlist]);
  await assertSeparatePlistOutput(outputPath, protectedFromPlist);
  await validateLogPaths(logs, plannedDirectories, protectedFromLogs);
  for (const directory of directories) await mkdir(directory, { recursive: true, mode: 0o700 });
  await writePrivateFile(outputPath, rendered, {
    async install(temporary, destination) {
      for (const { description, filename } of logs) {
        await assertSeparateLogPath(description, await symlinkLocations(filename), protectedFromLogs);
      }
      await assertSeparatePlistOutput(destination, protectedFromPlist);
      await rename(temporary, destination);
    }
  });
  console.log(`wrote ${outputPath}`);
}

async function validateNodeRuntime(binary, cwd, runtimePath) {
  const failure = "NODE_BIN must run Node.js 22.13.0 or newer with node:sqlite";
  const probe = `
    const [major, minor] = process.versions.node.split(".").map(Number);
    if (major < 22 || (major === 22 && minor < 13)) process.exit(1);
    const { DatabaseSync } = await import("node:sqlite");
    new DatabaseSync(":memory:").close();
    process.stdout.write("\\nnode:sqlite ready\\n");
  `;
  const { stdout } = await execFileAsync(binary, ["--no-warnings", "--input-type=module", "--eval", probe], {
    cwd,
    env: {
      HOME: process.env.HOME,
      LOGNAME: process.env.LOGNAME,
      USER: process.env.USER,
      TMPDIR: process.env.TMPDIR,
      PATH: runtimePath
    },
    timeout: 3000,
    killSignal: "SIGKILL",
    maxBuffer: 64 * 1024
  }).catch(() => { throw new Error(failure); });
  if (!stdout.split("\n").includes("node:sqlite ready")) throw new Error(failure);
}

function monitorHostname(host) {
  const family = isIP(host);
  if (family === 4) return host === "0.0.0.0" ? "127.0.0.1" : host;
  if (family === 6 && !host.includes("%")) {
    const { hostname } = new URL(`http://[${host}]`);
    return hostname === "[::]" ? "[::1]" : hostname;
  }
  const hostname = /^[\p{L}\p{N}\p{M}_.-]+$/u.test(host) && domainToASCII(host);
  // URL parsing can interpret a noncanonical IPv4 spelling differently from the OS resolver.
  if (!hostname || isIP(hostname) === 4) {
    throw new Error("AGENT_RELAY_HOST must name a bind address the monitor can use directly. Use a canonical address or set AGENT_RELAY_MONITOR_URL.");
  }
  return hostname;
}

async function validateDirectory(directory, { writable = false, plannedDirectories = [] } = {}) {
  try {
    if (!(await stat(directory)).isDirectory()) throw new Error(`not a directory: ${directory}`);
  } catch (error) {
    const parent = path.dirname(directory);
    if (error.code !== "ENOENT" || directory === parent) throw error;
    const target = await readLinkIfPresent(directory);
    if (target) {
      const resolved = await validateDirectory(linkTarget(parent, target), { writable, plannedDirectories });
      if (resolved.missing && !willCreateDirectory(resolved.realPath, plannedDirectories)) throw error;
      return resolved;
    }
    const resolved = await validateDirectory(parent, { writable, plannedDirectories });
    return { realPath: path.join(resolved.realPath, path.basename(directory)), missing: error };
  }
  if (writable) await access(directory, constants.W_OK | constants.X_OK);
  return { realPath: await realpath(directory) };
}

function willCreateDirectory(directory, plannedDirectories) {
  return plannedDirectories.some((planned) => {
    const relative = path.relative(directory, planned);
    return relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative);
  });
}

function readLinkIfPresent(filename) {
  return readlink(filename).catch((error) => {
    if (error.code !== "ENOENT" && error.code !== "EINVAL") throw error;
  });
}

function linkTarget(parent, target) {
  // Preserve dot-dot segments until the filesystem has followed any symlinks in the parent.
  return path.isAbsolute(target) ? target : `${parent}${path.sep}${target}`;
}

async function assertSeparatePlistOutput(destination, protectedFiles) {
  const outputPath = await pathInResolvedDirectory(destination);
  const output = await lstat(destination, { bigint: true }).catch(ignoreUnavailableMetadata);
  for (const { filename, description } of protectedFiles) {
    for (const location of await symlinkLocations(filename, { includeParents: output?.isSymbolicLink() })) {
      if (await replacesProtectedEntry(outputPath, output, location)) throw new Error(`output must differ from ${description}`);
    }
  }
}

async function assertSeparateNewDirectories(missingDirectories, protectedFiles) {
  const names = new Set();
  for (let directory of missingDirectories) {
    while (!await stat(directory).catch(ignoreUnavailableMetadata)) {
      names.add(foldFilePath(directory));
      const parent = path.dirname(directory);
      if (parent === directory) break;
      directory = parent;
    }
  }
  if (!names.size) return;
  for (const { filename, description } of protectedFiles) {
    if (await stat(filename).catch(ignoreUnavailableMetadata)) continue;
    for (const location of await symlinkLocations(filename)) {
      if (names.has(foldFilePath(location))) throw new Error(`directory must differ from ${description}`);
    }
  }
}

async function replacesProtectedEntry(outputPath, output, location) {
  if (outputPath === location) return true;
  const entry = await lstat(location, { bigint: true }).catch(ignoreUnavailableMetadata);
  if (!output && !entry) return foldFilePath(outputPath) === foldFilePath(location);
  if (!sameFileIdentity(output, entry)) return false;
  if (output.nlink === 1n) return true;
  // Atomic replacement leaves other hard links intact. realpath preserves distinct regular hard-link names.
  if (output.isSymbolicLink()) return foldFilePath(outputPath) === foldFilePath(location);
  const [outputName, protectedName] = await Promise.all([realpath(outputPath), realpath(location)]);
  return outputName === protectedName;
}

async function assertSeparateLogPath(field, locations, protectedFiles) {
  for (const { filename, description } of protectedFiles) {
    if (await fileConflictsWithPaths(filename, [...locations])) throw new Error(`${field}: must differ from ${description}`);
  }
}

function readLaunchdPaths(plist) {
  const logs = [];
  const monitorFiles = [];
  const logFields = new Set(["StandardOutPath", "StandardErrorPath"]);
  const fields = readPlistStringFields(plist);
  const workingDirectory = readPlistText(fields.findLast(({ description }) => description === "WorkingDirectory")?.value ?? "");
  for (const { description, value } of fields) {
    if (!logFields.has(description) && description !== "AGENT_RELAY_MONITOR_STATE" && description !== "AGENT_RELAY_MONITOR_LOG") continue;
    let filename = readPlistText(value);
    if (!path.isAbsolute(filename)) {
      if (!filename || !path.isAbsolute(workingDirectory)) continue;
      filename = linkTarget(workingDirectory, filename);
    }
    if (logFields.has(description)) logs.push({ filename, description });
    else if (description === "AGENT_RELAY_MONITOR_STATE") {
      const [stateFile, ...lockFiles] = monitorStateFiles(filename);
      monitorFiles.push({ filename: stateFile, description });
      monitorFiles.push(...lockFiles.map((filename) => ({ filename, description: "the monitor SQLite lock files" })));
    } else monitorFiles.push({ filename, description });
  }
  return { logs, monitorFiles };
}

function readPlistStringFields(plist) {
  const comment = /<!--(?:(?!-->)[\s\S])*-->/;
  const cdata = /<!\[CDATA\[(?:(?!\]\]>)[\s\S])*\]\]>/;
  const text = `(?:[^<]|${comment.source}|${cdata.source})*`;
  const key = `<key\\s*>(${text})</key\\s*>`;
  const string = `<string\\s*>(${text})</string\\s*>`;
  const pairs = new RegExp(`${comment.source}|${cdata.source}|${key}(?:\\s|${comment.source})*${string}`, "g");
  const fields = [];
  for (const [, name, value] of plist.matchAll(pairs)) {
    if (name !== undefined) fields.push({ description: readPlistText(name).trim(), value });
  }
  return fields;
}

function readPlistText(value) {
  return value.replace(/\r\n?/g, "\n").replace(/<!\[CDATA\[([\s\S]*?)\]\]>|<!--[\s\S]*?-->|[^<]+/g, (text, literal) =>
    literal ?? (text.startsWith("<!--") ? "" : unescapeXml(text)));
}

async function validateLogPaths(logs, plannedDirectories, protectedFiles) {
  for (const { description: field, filename } of logs) {
    const locations = await symlinkLocations(filename);
    await assertSeparateLogPath(field, locations, protectedFiles);
    let planned;
    try {
      planned = await validateLogPath(filename, plannedDirectories);
    } catch (error) {
      throw new Error(`${field}: ${error.message}`);
    }
    if (planned && !locations.has(planned)) await assertSeparateLogPath(field, [planned], protectedFiles);
  }
}

async function validateLogPath(filename, plannedDirectories) {
  const existing = await stat(filename).catch((error) => { if (error.code !== "ENOENT") throw error; });
  if (!existing) {
    const parent = path.dirname(filename);
    const target = await readLinkIfPresent(filename);
    if (target) return validateLogPath(linkTarget(parent, target), plannedDirectories);
    const resolved = await validateDirectory(parent, { writable: true, plannedDirectories });
    if (resolved.missing && !willCreateDirectory(resolved.realPath, plannedDirectories)) throw resolved.missing;
    return path.join(resolved.realPath, path.basename(filename));
  }
  if (existing.isDirectory()) throw new Error(`log path is a directory: ${filename}`);
  if (!existing.isFile()) return access(filename, constants.W_OK);
  const handle = await open(filename, constants.O_WRONLY | constants.O_APPEND | constants.O_NONBLOCK);
  await handle.close();
}

function escapeXml(value) {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;").replaceAll("'", "&apos;").replaceAll("\r", "&#13;");
}

function unescapeXml(value) {
  const entities = { amp: "&", lt: "<", gt: ">", quot: '"', apos: "'" };
  return value.replace(/&(?:#x([0-9A-Fa-f]+)|#(\d+)|(amp|lt|gt|quot|apos));/g, (_entity, hex, decimal, name) =>
    name ? entities[name] : String.fromCodePoint(hex ? Number.parseInt(hex, 16) : Number(decimal)));
}

await main().catch((error) => {
  console.error(`launchd rendering failed: ${error.message}`);
  process.exitCode = 1;
});
