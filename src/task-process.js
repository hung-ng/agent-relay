import { fork, spawn } from "node:child_process";
import { StringDecoder } from "node:string_decoder";
import { fileURLToPath } from "node:url";

const MAX_PROCESS_OUTPUT = 128_000;
const MAX_ENCODED_OUTPUT = 256_000;
const PROCESS_DRAIN_TIMEOUT_MS = 1_000;
const modulePath = fileURLToPath(import.meta.url);

export function runTaskProcess(command, args, { cwd, input, signal, timeoutMs }) {
  if (process.platform === "win32") return runProcess(command, args, { cwd, input, signal, timeoutMs });
  if (signal?.aborted) return Promise.reject(new Error(`${command} was aborted`));

  return new Promise((resolve, reject) => {
    const taskDirectory = cwd instanceof URL ? fileURLToPath(cwd) : cwd;
    const { NODE_OPTIONS, ...env } = process.env;
    // The supervisor and the task are in separate process groups from the worker.
    const supervisor = fork(modulePath, [], {
      detached: true, execArgv: [], env, serialization: "advanced",
      stdio: ["ignore", "ignore", "ignore", "ipc"]
    });
    let reply;
    let failure;
    let exit;
    let ipcClosed = false;
    const disconnect = () => { if (supervisor.connected) supervisor.disconnect(); };
    const settle = () => {
      // Cancellation only needs the supervisor to exit. Node can omit an IPC event when closing mid-message.
      if (!exit || (!ipcClosed && !signal?.aborted && !failure)) return;
      const { code, signal: exitSignal } = exit;
      exit = null;
      signal?.removeEventListener("abort", abort);
      if (signal?.aborted) reject(new Error(`${command} was aborted`));
      else if (failure) reject(failure);
      else if (reply?.error) reject(Object.assign(new Error(reply.error.message), reply.error));
      else if (code === 0 && reply?.result) resolve(reply.result);
      else reject(new Error(`task supervisor exited without a result (${exitSignal ?? code})`));
    };
    const abort = () => {
      disconnect();
      settle();
    };
    const fail = (error) => {
      failure ??= error;
      disconnect();
      if (supervisor.pid) settle();
      else {
        signal?.removeEventListener("abort", abort);
        reject(error);
      }
    };
    supervisor.once("message", (message) => { reply = message; });
    supervisor.on("error", fail);
    supervisor.once("exit", (code, signal) => {
      exit = { code, signal };
      settle();
    });
    const closeIpc = () => {
      ipcClosed = true;
      settle();
    };
    supervisor.once("disconnect", closeIpc);
    supervisor.once("close", closeIpc);
    signal?.addEventListener("abort", abort, { once: true });
    try {
      supervisor.send({ command, args, cwd: taskDirectory, input, timeoutMs, nodeOptions: NODE_OPTIONS }, (error) => {
        if (error) fail(error);
      });
    } catch (error) {
      fail(error);
    }
  });
}

export function runProcess(command, args, { timeoutMs, signal, input, ...spawnOptions } = {}) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) return reject(new Error(`${command} was aborted`));
    const grouped = process.platform !== "win32";
    const child = spawn(command, args, { ...spawnOptions, detached: grouped, stdio: [input === undefined ? "ignore" : "pipe", "pipe", "pipe"] });
    const stdoutDecoder = new StringDecoder("utf8");
    const stderrDecoder = new StringDecoder("utf8");
    const stdout = captureOutput();
    const stderr = captureOutput();
    let timedOut = false;
    let stopping = false;
    let inputError;
    let killTimer;
    let drainTimer;
    const normalizedTimeoutMs = Number(timeoutMs);
    const kill = (signal) => {
      if (!child.pid) return;
      try {
        if (grouped) process.kill(-child.pid, signal);
        else child.kill(signal);
      } catch (error) {
        if (error.code !== "ESRCH") child.kill(signal);
      }
    };
    const stopChild = () => {
      if (stopping) return;
      stopping = true;
      kill("SIGTERM");
      killTimer = setTimeout(() => kill("SIGKILL"), 5_000);
    };
    const timeout = Number.isFinite(normalizedTimeoutMs) && normalizedTimeoutMs > 0
      ? setTimeout(() => {
        timedOut = true;
        stopChild();
      }, normalizedTimeoutMs)
      : null;
    if (signal) {
      if (signal.aborted) stopChild();
      else signal.addEventListener("abort", stopChild, { once: true });
    }
    const cleanup = () => {
      if (timeout) clearTimeout(timeout);
      if (killTimer) clearTimeout(killTimer);
      if (drainTimer) clearTimeout(drainTimer);
      signal?.removeEventListener("abort", stopChild);
    };
    child.stdout.on("data", (chunk) => stdout.append(stdoutDecoder.write(chunk)));
    child.stderr.on("data", (chunk) => stderr.append(stderrDecoder.write(chunk)));
    child.on("error", (error) => {
      cleanup();
      reject(error);
    });
    child.once("exit", () => {
      clearTimeout(timeout);
      kill("SIGKILL");
      // Detached descendants can retain pipes after leaving this process group.
      drainTimer = setTimeout(() => {
        if (!child.stdout.readableEnded) stdout.truncated = true;
        if (!child.stderr.readableEnded) stderr.truncated = true;
        child.stdout.destroy();
        child.stderr.destroy();
        child.stdin?.destroy();
      }, PROCESS_DRAIN_TIMEOUT_MS);
    });
    child.on("close", (code, signal) => {
      if (stopping) kill("SIGKILL");
      cleanup();
      stdout.append(stdoutDecoder.end());
      stderr.append(stderrDecoder.end());
      if (timedOut) {
        reject(new Error(`${command} timed out after ${normalizedTimeoutMs}ms`));
      } else if (inputError) {
        reject(inputError);
      } else if (stopping) {
        reject(new Error(`${command} was aborted`));
      } else if (code === 0) {
        resolve({ command, args, code, signal, stdout: stdout.text, stderr: stderr.text, stdout_truncated: stdout.truncated, stderr_truncated: stderr.truncated });
      } else {
        reject(new Error(`${command} exited with code ${code ?? "unknown"}${signal ? ` (${signal})` : ""}: ${stderr.text || stdout.text}`));
      }
    });
    if (input !== undefined) {
      child.stdin.on("error", (error) => {
        if (error.code !== "EPIPE") {
          inputError = error;
          stopChild();
        }
      });
      child.stdin.end(input);
    }
  });
}

function captureOutput() {
  return {
    text: "", encodedBytes: 0, truncated: false,
    append(chunk) {
      if (!chunk) return;
      if (this.truncated) return;
      let end = safeTextEnd(chunk, Math.min(chunk.length, MAX_PROCESS_OUTPUT - this.text.length));
      const available = MAX_ENCODED_OUTPUT - this.encodedBytes;
      const encodedSize = (length) => Buffer.byteLength(JSON.stringify(chunk.slice(0, safeTextEnd(chunk, length)))) - 2;
      if (encodedSize(end) > available) {
        let low = 0, high = end;
        while (low < high) {
          const middle = Math.ceil((low + high) / 2);
          if (encodedSize(middle) <= available) low = middle;
          else high = middle - 1;
        }
        end = safeTextEnd(chunk, low);
      }
      this.encodedBytes += encodedSize(end);
      this.text += chunk.slice(0, end);
      if (end < chunk.length) this.truncated = true;
    }
  };
}

function safeTextEnd(text, end) {
  if (end > 0 && end < text.length && /[\uD800-\uDBFF]/.test(text[end - 1]) && /[\uDC00-\uDFFF]/.test(text[end])) return end - 1;
  return end;
}

if (process.send && process.argv[1] === modulePath) {
  const owner = new AbortController();
  process.once("disconnect", () => owner.abort());
  process.once("message", async ({ command, args, cwd, input, timeoutMs, nodeOptions }) => {
    if (!process.connected) return;
    let reply;
    try {
      // Apply the worker's Node options to its command, without preloading them in the supervisor.
      const env = nodeOptions === undefined ? process.env : { ...process.env, NODE_OPTIONS: nodeOptions };
      const result = await runProcess(command, args, { cwd, input, timeoutMs, signal: owner.signal, env });
      reply = { result };
    } catch (error) {
      reply = { error: { ...error, name: error.name, message: error.message } };
    }
    if (process.connected) process.send(reply, () => { if (process.connected) process.disconnect(); });
  });
}
