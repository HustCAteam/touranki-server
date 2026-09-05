import assert from "node:assert/strict";
import test from "node:test";

import { isSystemStatusDto, SYSTEM_ENDPOINT } from "@hustcateam/protocol";

import { routeAuthorityRequest } from "../src/index.ts";

test("authority service publishes only its public system contract", () => {
  const response = routeAuthorityRequest("GET", SYSTEM_ENDPOINT);
  assert.equal(response.status, 200);
  assert.equal(response.headers["cache-control"], "no-store");
  assert.equal(isSystemStatusDto(JSON.parse(response.body)), true);
});

test("authority service rejects unknown routes", () => {
  const response = routeAuthorityRequest("GET", "/api/secret-state");
  assert.equal(response.status, 404);
  assert.deepEqual(JSON.parse(response.body), { error: "not_found" });
});
