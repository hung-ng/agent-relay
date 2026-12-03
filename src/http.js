export function sendJson(response, status, payload, extraHeaders = {}) {
  if (response.writableEnded || response.destroyed) return;
  if (status === 204) {
    response.writeHead(status);
    response.end();
    return;
  }
  const body = stringifyRelayJson(payload);
  response.writeHead(status, { "content-type": "application/json; charset=utf-8", ...extraHeaders });
  response.end(body);
}

export function stringifyRelayJson(value, space) {
  try {
    return JSON.stringify(value, null, space);
  } catch (error) {
    if (!(error instanceof RangeError) || error.message !== "Maximum call stack size exceeded") throw error;
    return stringifyDeepJson(value, error);
  }
}

function stringifyDeepJson(value, overflow) {
  const chunks = [];
  const stack = [];
  const ancestors = new Set();
  // Older databases can contain plain JSON deeper than the current V8 serializer can handle.
  do {
    if (value !== null && typeof value === "object") {
      const array = Array.isArray(value);
      const prototype = Object.getPrototypeOf(value);
      const plain = array ? prototype === Array.prototype : prototype === Object.prototype || prototype === null;
      const toJSON = Object.getOwnPropertyDescriptor(value, "toJSON");
      if (!plain || toJSON?.get || typeof toJSON?.value === "function") throw overflow;
      if (ancestors.has(value)) throw new TypeError("Converting circular structure to JSON");
      ancestors.add(value);
      chunks.push(array ? "[" : "{");
      stack.push({ value, keys: array ? null : Object.keys(value), index: 0, wroteEntry: false });
    } else {
      chunks.push(JSON.stringify(value));
    }

    while (stack.length > 0) {
      const frame = stack.at(-1);
      const array = frame.keys === null;
      const length = array ? frame.value.length : frame.keys.length;
      if (frame.index === length) {
        chunks.push(array ? "]" : "}");
        ancestors.delete(frame.value);
        stack.pop();
        continue;
      }
      const key = array ? frame.index : frame.keys[frame.index];
      frame.index += 1;
      const entry = Object.getOwnPropertyDescriptor(frame.value, key);
      if (entry && !Object.hasOwn(entry, "value")) throw overflow;
      value = entry?.value;
      if (value === undefined || typeof value === "function" || typeof value === "symbol") {
        if (!array) continue;
        value = null;
      }
      if (frame.wroteEntry) chunks.push(",");
      if (!array) chunks.push(JSON.stringify(key), ":");
      frame.wroteEntry = true;
      break;
    }
  } while (stack.length > 0);
  return chunks.join("");
}

export function assertRelayCheck(route, body) {
  if (route === "/v1/agents") {
    if (!Array.isArray(body?.agents)) throw new Error("relay returned an invalid agent list");
  } else if (body?.ok !== true || body.service !== "agent-relay") {
    const check = route === "/healthz" ? "health" : "readiness";
    throw new Error(`relay ${check} check did not report success`);
  }
}

export function normalizeRelayBaseUrl(value, field = "relay base URL") {
  const invalidUrl = `${field} must be an HTTP or HTTPS URL`;
  if (typeof value !== "string") throw new Error(invalidUrl);
  let url;
  try { url = new URL(value); } catch { throw new Error(invalidUrl); }
  if (url.protocol !== "http:" && url.protocol !== "https:") throw new Error(invalidUrl);
  if (/[?#]/.test(url.href)) throw new Error(`${field} must not include a query or fragment`);
  if (url.username || url.password) throw new Error(`${field} must not include credentials`);
  return url.href.replace(/\/+$/, "");
}

export async function requestJson(
  url,
  { method = "GET", headers = {}, body, fetchImpl = fetch, timeoutMs = 30_000, signal } = {}
) {
  const normalizedTimeoutMs = Number(timeoutMs);
  const timeoutController = Number.isFinite(normalizedTimeoutMs) && normalizedTimeoutMs > 0
    ? new AbortController()
    : null;
  let timedOut = false;
  const timer = timeoutController
    ? setTimeout(() => {
      timedOut = true;
      timeoutController.abort();
    }, normalizedTimeoutMs)
    : null;
  const signals = [signal, timeoutController?.signal].filter(Boolean);
  const requestSignal = signals.length > 1
    ? AbortSignal.any(signals)
    : signals[0];
  const requestHeaders = { ...headers };
  if (body !== undefined && !Object.keys(requestHeaders).some((key) => key.toLowerCase() === "content-type")) {
    requestHeaders["content-type"] = "application/json";
  }
  try {
    const response = await fetchImpl(url, {
      method,
      headers: requestHeaders,
      body: body === undefined ? undefined : JSON.stringify(body),
      signal: requestSignal
    });
    let value;
    try {
      value = await response.json();
    } catch (error) {
      if (requestSignal?.aborted) throw requestSignal.reason;
      if (response.ok) throw Object.assign(new Error("response is not valid JSON", { cause: error }), { code: "EINVALIDJSON" });
      value = {};
    }
    if (!response.ok) {
      const error = new Error(value?.error ?? `request failed: ${response.status}`);
      error.status = response.status;
      const retryAfterMs = retryAfterDelayMs(response.headers?.get("Retry-After"));
      if (retryAfterMs !== undefined) error.retryAfterMs = retryAfterMs;
      throw error;
    }
    return value;
  } catch (error) {
    if (timedOut) {
      const timeoutError = new Error(`request timed out after ${normalizedTimeoutMs}ms`);
      timeoutError.code = "ETIMEDOUT";
      throw timeoutError;
    }
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function retryAfterDelayMs(header) {
  let value = header?.trim();
  if (!value) return undefined;
  if (/^\d+$/.test(value)) return Number(value) * 1000;
  if (!/\b\d{2}:\d{2}:\d{2}\b/.test(value)) return undefined;

  const now = Date.now();
  const obsoleteYear = /-(\d{2})(?= \d{2}:\d{2}:\d{2} GMT$)/.exec(value);
  let latest;
  if (obsoleteYear) {
    // RFC 850 dates use the most recent year that is no more than 50 years ahead.
    latest = new Date(now);
    latest.setUTCFullYear(latest.getUTCFullYear() + 50);
    const century = Math.floor(latest.getUTCFullYear() / 100) * 100;
    value = value.replace(obsoleteYear[0], `-${century + Number(obsoleteYear[1])}`);
  }

  const leapSecond = /(\d{2}:\d{2}):60\b/;
  const extraMs = leapSecond.test(value) ? 1000 : 0;
  if (extraMs) value = value.replace(leapSecond, "$1:59");
  const date = new Date(value.endsWith(" GMT") ? value : `${value} GMT`);
  if (latest && date > latest) date.setUTCFullYear(date.getUTCFullYear() - 100);
  const delayMs = date.getTime() + extraMs - now;
  return Number.isFinite(delayMs) ? Math.max(0, delayMs) : undefined;
}
