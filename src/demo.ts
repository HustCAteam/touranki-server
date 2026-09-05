import { randomBytes, randomInt, randomUUID } from "node:crypto";
import type { IncomingMessage, ServerResponse } from "node:http";
import { createDemo, projectDemo, applyDemoCommand, advanceDemoBots, type DemoState } from "@hustcateam/domain";
import { isDemoCommand } from "@hustcateam/protocol";

const COOKIE = "touranki_demo";
const TTL = 2 * 60 * 60 * 1000;
class HttpError extends Error { constructor(readonly status: number, message: string) { super(message); } }
async function body(request: IncomingMessage): Promise<Record<string, unknown>> {
  if (!request.headers["content-type"]?.startsWith("application/json")) throw new HttpError(415, "请使用 JSON 请求");
  let raw = "";
  for await (const chunk of request) {
    raw += String(chunk);
    if (Buffer.byteLength(raw) > 4096) throw new HttpError(413, "请求过大");
  }
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) throw new Error();
    return parsed as Record<string, unknown>;
  } catch { throw new HttpError(400, "请求格式无效"); }
}
function reply(response: ServerResponse, status: number, value: unknown, cookie?: string): void {
  response.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store", "x-content-type-options": "nosniff", ...(cookie ? { "set-cookie": cookie } : {}) });
  response.end(JSON.stringify(value));
}
export function createDemoHandler(options: { seed?: number; now?: () => number; capacity?: number } = {}) {
  const sessions = new Map<string, { state: DemoState; touched: number }>();
  const now = options.now ?? Date.now;
  return async (request: IncomingMessage, response: ServerResponse): Promise<void> => {
    try {
      const route = request.url?.split("?")[0];
      if (route !== "/api/demo/session" && route !== "/api/demo/command") throw new HttpError(404, "接口不存在");
      if (request.method !== "GET" && request.method !== "POST") throw new HttpError(405, "不支持此操作");
      if (request.method === "POST") {
        const origin = request.headers.origin;
        const trusted = new Set([`http://${request.headers.host}`, `https://${request.headers.host}`, process.env.TOURANKI_WEB_ORIGIN ?? "http://127.0.0.1:5173", "http://localhost:5173"]);
        if (request.headers["sec-fetch-site"] === "cross-site" || (origin && !trusted.has(origin))) throw new HttpError(403, "请求来源不被允许");
      }
      const payload = request.method === "POST" ? await body(request) : null;
      for (const [key, session] of sessions) if (now() - session.touched >= TTL) sessions.delete(key);
      const token = request.headers.cookie?.split(";").map(v => v.trim()).find(v => v.startsWith(`${COOKIE}=`))?.slice(COOKIE.length + 1);
      const session = token ? sessions.get(token) : undefined;
      if (route === "/api/demo/session" && request.method === "POST") {
        if (Object.keys(payload!).length) throw new HttpError(400, "开局参数无效");
        if (!session && sessions.size >= (options.capacity ?? 128)) throw new HttpError(503, "体验房间已满，请稍后再试");
        const state = createDemo(randomUUID(), options.seed ?? randomInt(0x1_0000_0000));
        const newToken = randomBytes(32).toString("hex");
        if (token) sessions.delete(token);
        sessions.set(newToken, { state, touched: now() });
        reply(response, 201, projectDemo(state, "p0"), `${COOKIE}=${newToken}; HttpOnly; SameSite=Strict; Path=/api/demo; Max-Age=${TTL / 1000}`);
        return;
      }
      if (!session) throw new HttpError(404, "对局不存在或已过期，请重新开局");
      session.touched = now();
      if (route === "/api/demo/session" && request.method === "GET") {
        reply(response, 200, projectDemo(session.state, "p0")); return;
      }
      if (request.method !== "POST") throw new HttpError(405, "不支持此操作");
      if (Object.keys(payload!).sort().join(",") !== "command,demoVersion,gameId,revision" || payload!.demoVersion !== 1 || !Number.isSafeInteger(payload!.revision) || !isDemoCommand(payload!.command)) throw new HttpError(400, "命令格式或协议版本无效");
      if (payload!.gameId !== session.state.game.gameId || payload!.revision !== session.state.game.revision) {
        reply(response, 409, { error: "对局已更新，已恢复最新状态", view: projectDemo(session.state, "p0") }); return;
      }
      let next: DemoState;
      try { next = applyDemoCommand(session.state, "p0", payload!.command); }
      catch { throw new HttpError(422, "当前不能进行此操作"); }
      session.state = advanceDemoBots(next);
      reply(response, 200, projectDemo(session.state, "p0"));
    } catch (error) {
      if (error instanceof HttpError) reply(response, error.status, { error: error.message });
      else { console.error("Demo request failed", error); reply(response, 500, { error: "服务暂时不可用，请重试" }); }
    }
  };
}
