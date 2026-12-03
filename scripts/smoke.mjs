#!/usr/bin/env node
import { assertRelayCheck, normalizeRelayBaseUrl, requestJson, stringifyRelayJson } from "../src/http.js";
const baseUrl = normalizeRelayBaseUrl(process.env.AGENT_RELAY_URL ?? "http://127.0.0.1:8787", "AGENT_RELAY_URL");
const headers = process.env.AGENT_RELAY_TOKEN
  ? { authorization: `Bearer ${process.env.AGENT_RELAY_TOKEN}` }
  : {};

for (const path of ["/healthz", "/readyz", "/v1/agents"]) {
  const body = await requestJson(`${baseUrl}${path}`, { headers });
  assertRelayCheck(path, body);
  console.log(`${path}: ${stringifyRelayJson(body)}`);
}
