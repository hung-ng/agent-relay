export const MAX_JSON_BYTES = 1_048_576;
export const MAX_JSON_DEPTH = 128;

export async function readJsonBody(request, { maxBytes = MAX_JSON_BYTES } = {}) {
  const declaredLength = Number(request.headers?.["content-length"]);
  if (Number.isFinite(declaredLength) && declaredLength > maxBytes) {
    throw bodyError(`request body exceeds ${maxBytes} bytes`, 413);
  }

  const chunks = [];
  let size = 0;
  for await (const chunk of request) {
    size += chunk.length;
    if (size > maxBytes) {
      throw bodyError(`request body exceeds ${maxBytes} bytes`, 413, { closeConnection: true });
    }
    chunks.push(chunk);
  }
  let text;
  try {
    text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(Buffer.concat(chunks));
  } catch {
    throw bodyError("request body must contain valid UTF-8", 400);
  }
  if (!text) return {};
  let value;
  try {
    value = JSON.parse(text);
  } catch {
    throw bodyError("request body must be valid JSON", 400);
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) {
    throw bodyError("request body must be a JSON object", 400);
  }
  if (jsonExceedsDepth(value)) {
    throw bodyError(`request body exceeds ${MAX_JSON_DEPTH} levels of nesting`, 400);
  }
  return value;
}

export function jsonExceedsDepth(value) {
  if (value === null || typeof value !== "object") return false;
  const pending = [{ value, depth: 1 }];
  while (pending.length) {
    const { value: current, depth } = pending.pop();
    for (const child of Object.values(current)) {
      if (child !== null && typeof child === "object") {
        if (depth === MAX_JSON_DEPTH) return true;
        pending.push({ value: child, depth: depth + 1 });
      }
    }
  }
  return false;
}

function bodyError(message, status, options) {
  return Object.assign(new Error(message), { status }, options);
}
