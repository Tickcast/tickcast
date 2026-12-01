// The client against a real Tickcast server. Runs only when TICKCAST_BIN
// points at the `tickcast` binary; the unit tests cover everything else.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import type { ChildProcess } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import { after, test } from "node:test";

import { Tickcast } from "../src/index.ts";
import type { Gap, Message } from "../src/index.ts";

const binary = process.env.TICKCAST_BIN;
const running = new Set<ChildProcess>();

after(() => {
  for (const server of running) {
    server.kill("SIGKILL");
  }
});

async function freePort(): Promise<number> {
  const probe = createServer();
  probe.listen(0, "127.0.0.1");
  await once(probe, "listening");
  const address = probe.address();
  probe.close();
  await once(probe, "close");
  assert.ok(address !== null && typeof address === "object");
  return address.port;
}

async function startServer(port: number, ...flags: string[]): Promise<ChildProcess> {
  assert.ok(binary);
  const server = spawn(binary, ["--dev", "--listen", `127.0.0.1:${port}`, ...flags], { stdio: "ignore" });
  running.add(server);
  server.once("exit", () => running.delete(server));
  // Ready when the health check answers.
  await until(async () => {
    try {
      return (await fetch(`http://127.0.0.1:${port}/healthz`)).ok;
    } catch {
      return false;
    }
  }, "the server answers its health check");
  return server;
}

async function stopServer(server: ChildProcess): Promise<void> {
  server.kill("SIGTERM");
  await once(server, "exit");
}

/** Repeats `check` until it holds. Every attempt yields to the event loop. */
async function until(check: () => boolean | Promise<boolean>, what: string): Promise<void> {
  const deadline = Date.now() + 15_000;
  while (!(await check())) {
    assert.ok(Date.now() < deadline, `timed out waiting until ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

async function publish(port: number, channel: string, data: unknown): Promise<void> {
  const response = await fetch(`http://127.0.0.1:${port}/v1/publish`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ channel, data }),
  });
  assert.equal(response.status, 200);
}

test("receives published messages, the last value on subscribe, and survives a server restart", { skip: !binary }, async () => {
  const port = await freePort();
  let server = await startServer(port);
  await publish(port, "match:1", { home: 1.5 });

  const realtime = new Tickcast({ url: `ws://127.0.0.1:${port}/v1/ws`, minReconnectDelay: 50, maxReconnectDelay: 200 });
  const messages: Message<{ home: number }>[] = [];
  const gaps: Gap[] = [];
  let confirmations = 0;
  realtime.subscribe<{ home: number }>("match:1", {
    onMessage: (message) => messages.push(message),
    onGap: (gap) => gaps.push(gap),
    onSubscribed: () => confirmations++,
  });

  try {
    // The value published before subscribing arrives as the channel's last value.
    await until(() => messages.length === 1, "the retained message arrives");
    assert.deepEqual(messages[0], { channel: "match:1", seq: 1, data: { home: 1.5 } });

    await publish(port, "match:1", { home: 1.6 });
    await until(() => messages.length === 2, "the live message arrives");
    assert.deepEqual(messages[1], { channel: "match:1", seq: 2, data: { home: 1.6 } });
    assert.deepEqual(gaps, []);

    await stopServer(server);
    await until(() => realtime.state !== "open", "the client notices the server is gone");
    server = await startServer(port);
    await until(() => confirmations === 2, "the client subscribes again");
    assert.equal(realtime.state, "open");

    // A restarted server numbers the channel from 1 again, under another
    // epoch, so the client knows it cannot tell what it missed.
    await publish(port, "match:1", { home: 1.7 });
    await until(() => messages.length === 3, "a message arrives after the restart");
    assert.deepEqual(messages[2], { channel: "match:1", seq: 1, data: { home: 1.7 } });
    assert.deepEqual(gaps, [{ channel: "match:1", missed: undefined }]);
  } finally {
    realtime.close();
    await stopServer(server);
  }
});

test("gets what was published while it was disconnected", { skip: !binary }, async () => {
  const port = await freePort();
  // This client is the channel's only subscriber, so the server has to be
  // told to keep the channel's messages while nobody is there.
  const server = await startServer(port, "--buffer-idle-channels");
  const realtime = new Tickcast({ url: `ws://127.0.0.1:${port}/v1/ws`, minReconnectDelay: 50, maxReconnectDelay: 200 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  const confirmations: boolean[] = [];
  realtime.subscribe<number>("match:1", {
    onMessage: (message) => seen.push(message.data),
    onGap: (gap) => gaps.push(gap),
    onSubscribed: ({ recovered }) => confirmations.push(recovered),
  });

  try {
    await until(() => confirmations.length === 1, "the client subscribes");
    await publish(port, "match:1", 1);
    await until(() => seen.length === 1, "the first message arrives");

    realtime.close();
    await publish(port, "match:1", 2);
    await publish(port, "match:1", 3);
    realtime.connect();

    await until(() => seen.length === 3, "the missed messages arrive");
    assert.deepEqual(seen, [1, 2, 3]);
    assert.deepEqual(gaps, []);
    assert.deepEqual(confirmations, [false, true]);
  } finally {
    realtime.close();
    await stopServer(server);
  }
});
