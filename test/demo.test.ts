import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { createAuthorityServer } from "../src/index.ts";
import type { DemoView } from "@hustcateam/protocol";

async function fixture(t: TestContext, options = {}) {
  const server = createAuthorityServer({ seed: 42, ...options });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }));
  const address = server.address();
  assert.ok(address && typeof address === "object");
  return `http://127.0.0.1:${address.port}/api/demo`;
}
const json = { "content-type": "application/json" };
test("real HTTP game: private cookie, resume, stale/replayed commands, isolation and full match", async t => {
  const base = await fixture(t);
  const created = await fetch(`${base}/session`, { method: "POST", headers: json, body: "{}" });
  assert.equal(created.status, 201);
  assert.match(created.headers.get("set-cookie")!, /HttpOnly; SameSite=Strict/);
  const cookie = created.headers.get("set-cookie")!.split(";")[0]!;
  const headers = { ...json, cookie };
  let view = await created.json() as DemoView;
  assert.equal(view.players.filter(p => p.team !== null).length, 1);
  assert.equal((await fetch(`${base}/session`)).status, 404);
  assert.equal((await fetch(`${base}/session`, { headers: { cookie: "touranki_demo=forged" } })).status, 404);
  const send = (body: unknown) => fetch(`${base}/command`, { method: "POST", headers, body: JSON.stringify(body) });
  const first = { demoVersion: 1, gameId: view.gameId, revision: view.revision, command: { type: "roll" } };
  assert.equal((await send({ ...first, actor: "p1" })).status, 400);
  assert.equal((await send({ ...first, demoVersion: 9 })).status, 400);
  assert.equal((await send({ ...first, command: { type: "attack", targetId: "p1" } })).status, 422);
  const accepted = await send(first); assert.equal(accepted.status, 200); view = await accepted.json() as DemoView;
  assert.equal((await send(first)).status, 409);
  const resumed = await fetch(`${base}/session`, { headers });
  assert.equal(resumed.headers.get("cache-control"), "no-store");
  assert.deepEqual(await resumed.json(), view);
  for (let i = 0; !view.outcome; i++) {
    assert.ok(i < 200);
    // Human consistently follows a legal move; bots must progress even if human never attacks.
    const action = view.actions.find(a => a.command.type === "end") ?? view.actions[0]!;
    const response = await send({ demoVersion: 1, gameId: view.gameId, revision: view.revision, command: action.command });
    assert.equal(response.status, 200); view = await response.json() as DemoView;
    assert.equal(JSON.stringify(view).includes('"rng"'), false);
  }
  assert.ok(view.outcome);
  const reset = await fetch(`${base}/session`, { method: "POST", headers, body: "{}" });
  assert.equal(reset.status, 201);
  assert.notEqual((await reset.json() as DemoView).gameId, view.gameId);
  assert.equal((await fetch(`${base}/session`, { headers })).status, 404);
});

test("request origin, body limits, capacity and idle expiry are enforced", async t => {
  let now = 0;
  const base = await fixture(t, { now: () => now, capacity: 1 });
  assert.equal((await fetch(`${base}/session`, { method: "POST", headers: { ...json, origin: "https://evil.example" }, body: "{}" })).status, 403);
  assert.equal((await fetch(`${base}/session`, { method: "POST", headers: json, body: "{" })).status, 400);
  assert.equal((await fetch(`${base}/session`, { method: "POST", headers: json, body: JSON.stringify({ value: "x".repeat(5000) }) })).status, 413);
  assert.equal((await fetch(`${base}/session`, { method: "POST", headers: json, body: "{}" })).status, 201);
  assert.equal((await fetch(`${base}/session`, { method: "POST", headers: json, body: "{}" })).status, 503);
  now = 2 * 60 * 60 * 1000 + 1;
  assert.equal((await fetch(`${base}/session`, { method: "POST", headers: json, body: "{}" })).status, 201);
});
