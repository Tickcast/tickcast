// Checks a running Tickcast end to end: connects over WebSocket, subscribes,
// publishes through the HTTP API and waits for the message to come back.
//
//   node deploy/smoke.mjs http://127.0.0.1:8080
//
// With a second URL it publishes there instead, which checks that two
// servers of a cluster share their channels:
//
//   node deploy/smoke.mjs http://127.0.0.1:8080 http://127.0.0.1:8081
//
// For a server with secrets, set TICKCAST_JWT_SECRET (a connection token is
// signed with it) and TICKCAST_API_KEY. Needs Node.js 22 or later, for its
// built-in WebSocket. Exits non-zero, saying why, if anything fails.
import { createHmac, randomUUID } from "node:crypto";

const base = new URL(process.argv[2] ?? "http://127.0.0.1:8080");
const publishBase = new URL(process.argv[3] ?? base);
const secret = process.env.TICKCAST_JWT_SECRET;
const apiKey = process.env.TICKCAST_API_KEY;
const channel = `smoke-${randomUUID()}`;
const marker = randomUUID();

function fail(message) {
  console.error(`smoke test failed: ${message}`);
  process.exit(1);
}

setTimeout(() => fail("no answer within 20 seconds"), 20_000).unref();

/** An HS256 token valid for five minutes, signed with `secret`. */
function token(secret) {
  const part = (value) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const unsigned = `${part({ alg: "HS256", typ: "JWT" })}.${part({
    sub: "smoke-test",
    exp: Math.floor(Date.now() / 1000) + 300,
  })}`;
  const signature = createHmac("sha256", secret).update(unsigned).digest("base64url");
  return `${unsigned}.${signature}`;
}

const wsUrl = new URL("/v1/ws", base);
wsUrl.protocol = base.protocol === "https:" ? "wss:" : "ws:";
if (secret) {
  wsUrl.searchParams.set("token", token(secret));
}

const health = await fetch(new URL("/healthz", base)).catch((error) => fail(`health check: ${error.message}`));
if (!health.ok) {
  fail(`health check answered HTTP ${health.status}`);
}

const socket = new WebSocket(wsUrl);
socket.addEventListener("error", () => fail(`cannot open ${wsUrl.origin}${wsUrl.pathname}`));
socket.addEventListener("close", (event) => fail(`connection closed (${event.code} ${event.reason})`));
socket.addEventListener("message", async (event) => {
  const frame = JSON.parse(event.data);
  switch (frame.op) {
    case "hello":
      socket.send(JSON.stringify({ op: "sub", ch: channel }));
      break;
    case "sub_ok": {
      const response = await fetch(new URL("/v1/publish", publishBase), {
        method: "POST",
        headers: {
          "content-type": "application/json",
          ...(apiKey ? { authorization: `Bearer ${apiKey}` } : {}),
        },
        body: JSON.stringify({ channel, data: { marker } }),
      });
      if (!response.ok) {
        fail(`publish answered HTTP ${response.status}: ${await response.text()}`);
      }
      break;
    }
    case "msg":
      if (frame.ch === channel && frame.data?.marker === marker) {
        const through = publishBase.origin === base.origin ? "" : `, published through ${publishBase.origin}`;
        console.log(`smoke test passed against ${base.origin}${through}`);
        process.exit(0);
      }
      break;
    case "err":
      fail(`server refused: ${frame.code} ${frame.msg}`);
      break;
    default:
      break;
  }
});
