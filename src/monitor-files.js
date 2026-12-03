import path from "node:path";

function stateDirectoryPrefix(stateFile) {
  const directory = path.dirname(stateFile);
  return directory.endsWith(path.sep) ? directory : `${directory}${path.sep}`;
}

export function monitorStateLockPath(stateFile) {
  return `${stateDirectoryPrefix(stateFile)}.${path.basename(stateFile)}.lock.sqlite`;
}

export function monitorStateFiles(stateFile) {
  const statePath = `${stateDirectoryPrefix(stateFile)}${path.basename(stateFile)}`;
  const lockFile = monitorStateLockPath(stateFile);
  return [statePath, lockFile, `${lockFile}-journal`, `${lockFile}-wal`, `${lockFile}-shm`];
}
