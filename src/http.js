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

const RETRYABLE_RELAY_STATUSES = new Set([408, 429, 500, 502, 503, 504]);
const RETRYABLE_RELAY_TRANSPORT_ERRORS = new Set([
  "EAI_AGAIN", "ECONNREFUSED", "ECONNRESET", "EHOSTUNREACH", "ENETUNREACH", "ETIMEDOUT",
  "UND_ERR_BODY_TIMEOUT", "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_HEADERS_TIMEOUT", "UND_ERR_SOCKET"
]);

export function isRetryableRelayError(error) {
  if (typeof error?.status === "number") return RETRYABLE_RELAY_STATUSES.has(error.status);
  // Fetch and the JSON reader can each wrap an underlying connection error.
  return [error?.code, error?.cause?.code, error?.cause?.cause?.code].some((code) => RETRYABLE_RELAY_TRANSPORT_ERRORS.has(code));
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
  let failedResponse;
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
    if (!response.ok) {
      const retryAfterMs = retryAfterDelayMs(response.headers?.get?.("Retry-After"));
      failedResponse = {
        status: response.status,
        retryAt: retryAfterMs === undefined ? undefined : performance.now() + retryAfterMs
      };
    }
    let value;
    try {
      value = await response.json();
    } catch (error) {
      if (requestSignal?.aborted) throw requestSignal.reason;
      if (response.ok) throw Object.assign(new Error("response is not valid JSON", { cause: error }), { code: "EINVALIDJSON" });
      if (!(error instanceof SyntaxError)) {
        const interrupted = new Error(`could not read HTTP ${response.status} response body`, { cause: error });
        interrupted.code = "ERESPONSEBODY";
        throw attachHttpFailure(interrupted, failedResponse);
      }
      value = {};
    }
    if (failedResponse) {
      const message = typeof value?.error === "string" ? value.error : `request failed: ${response.status}`;
      const error = new Error(message);
      throw attachHttpFailure(error, failedResponse);
    }
    return value;
  } catch (error) {
    if (timedOut) {
      const timeoutError = new Error(`request timed out after ${normalizedTimeoutMs}ms`);
      timeoutError.code = "ETIMEDOUT";
      throw attachHttpFailure(timeoutError, failedResponse);
    }
    throw error;
  } finally {
    if (timer) clearTimeout(timer);
  }
}

function attachHttpFailure(error, failure) {
  if (!failure) return error;
  error.status = failure.status;
  if (failure.retryAt !== undefined) error.retryAfterMs = Math.max(0, Math.ceil(failure.retryAt - performance.now()));
  return error;
}

const MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ");

export function retryAfterDelayMs(header) {
  const value = header?.trim();
  if (!value) return undefined;
  if (/^\d+$/.test(value)) return Number(value) * 1000;
  const now = Date.now();

  const match = /^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun), (?<day>\d{2}) (?<month>[A-Z][a-z]{2}) (?<year>\d{4}) (?<time>\d{2}:\d{2}:\d{2}) GMT$/.exec(value)
    ?? /^(?:Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), (?<day>\d{2})-(?<month>[A-Z][a-z]{2})-(?<year>\d{2}) (?<time>\d{2}:\d{2}:\d{2}) GMT$/.exec(value)
    ?? /^(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun) (?<month>[A-Z][a-z]{2}) (?<day>\d{2}| \d) (?<time>\d{2}:\d{2}:\d{2}) (?<year>\d{4})$/.exec(value);
  if (!match) return undefined;

  const { day, month, year, time } = match.groups;
  const [hour, minute, second] = time.split(":").map(Number);
  const monthIndex = MONTHS.indexOf(month);
  const monthDay = Number(day);
  if (monthIndex < 0 || monthDay < 1 || hour > 23 || minute > 59 || second > 60) return undefined;

  const date = new Date(0);
  date.setUTCHours(hour, minute, Math.min(second, 59), 0);
  if (year.length === 2) {
    // RFC 850 dates use a rolling window that extends 50 years ahead.
    const latest = new Date(now);
    latest.setUTCFullYear(latest.getUTCFullYear() + 50);
    const fullYear = Math.floor(latest.getUTCFullYear() / 100) * 100 + Number(year);
    date.setUTCFullYear(fullYear, monthIndex, monthDay);
    if (date > latest) date.setUTCFullYear(fullYear - 100, monthIndex, monthDay);
  } else {
    date.setUTCFullYear(Number(year), monthIndex, monthDay);
  }
  if (date.getUTCMonth() !== monthIndex || date.getUTCDate() !== monthDay) return undefined;
  return Math.max(0, date.getTime() + (second === 60 ? 1000 : 0) - now);
}
