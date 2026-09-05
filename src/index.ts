import { createServer, type Server } from "node:http";
import { pathToFileURL } from "node:url";
import { createDemoHandler } from "./demo.ts";

import { describeAuthority } from "@hustcateam/domain";
import {
  PROTOCOL_VERSION,
  SYSTEM_ENDPOINT,
  type SystemStatusDto,
} from "@hustcateam/protocol";

const DEFAULT_HOST = "127.0.0.1";
const DEFAULT_PORT = 8787;

export interface AuthorityHttpResponse {
  readonly status: number;
  readonly headers: Readonly<Record<string, string>>;
  readonly body: string;
}

export function routeAuthorityRequest(method: string | undefined, url: string | undefined): AuthorityHttpResponse {
  if (method === "GET" && url === SYSTEM_ENDPOINT) {
    const payload: SystemStatusDto = {
      protocolVersion: PROTOCOL_VERSION,
      service: "touranki-authority",
      status: "ok",
      dataMode: "canonical_layers",
      authority: describeAuthority(),
    };
    return {
      status: 200,
      headers: {
        "content-type": "application/json; charset=utf-8",
        "cache-control": "no-store",
      },
      body: JSON.stringify(payload),
    };
  }
  return {
    status: 404,
    headers: { "content-type": "application/json; charset=utf-8" },
    body: JSON.stringify({ error: "not_found" }),
  };
}

export function createAuthorityServer(options: Parameters<typeof createDemoHandler>[0] = {}): Server {
  const demo = createDemoHandler(options);
  return createServer((request, response) => {
    if (request.url?.startsWith("/api/demo/")) {
      void demo(request, response);
      return;
    }
    const routed = routeAuthorityRequest(request.method, request.url);
    response.writeHead(routed.status, routed.headers);
    response.end(routed.body);
  });
}

export async function startAuthorityServer(
  host = process.env.TOURANKI_SERVER_HOST ?? DEFAULT_HOST,
  port = Number.parseInt(process.env.TOURANKI_SERVER_PORT ?? `${DEFAULT_PORT}`, 10),
): Promise<Server> {
  if (!Number.isInteger(port) || port < 0 || port > 65_535) {
    throw new Error(`Invalid TOURANKI_SERVER_PORT: ${String(port)}`);
  }
  const server = createAuthorityServer();
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(port, host, () => {
      server.off("error", reject);
      resolve();
    });
  });
  return server;
}

async function run(): Promise<void> {
  const server = await startAuthorityServer();
  const address = server.address();
  const display = typeof address === "object" && address ? `${address.address}:${address.port}` : String(address);
  console.log(`Touranki authority listening on http://${display}`);

  const stop = () => {
    server.close((error) => {
      if (error) {
        console.error(error);
        process.exitCode = 1;
      }
    });
  };
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
}

const entrypoint = process.argv[1];
if (entrypoint && import.meta.url === pathToFileURL(entrypoint).href) {
  await run();
}
