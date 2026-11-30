// Pusher's own libraries against Tickcast: `pusher-js`, which browsers and
// Laravel Echo use, as the client, and `pusher`, the official Node.js server
// library, as the publisher. Nothing here knows the wire format; if these
// pass, an application built on those libraries works by changing its host.
//
// Needs TICKCAST_BIN, the path of the `tickcast` binary.
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { createServer } from "node:net";
import { after, before, test } from "node:test";

import PusherServer from "pusher";
import PusherClient from "pusher-js";

const binary = process.env.TICKCAST_BIN;
const app = { appId: "compat-app", key: "compat-key", secret: "compat-secret" };

let port;
let server;
let backend;
const clients = [];

async function freePort() {
  const probe = createServer();
  probe.listen(0, "127.0.0.1");
  await once(probe, "listening");
  const { port } = probe.address();
  probe.close();
  await once(probe, "close");
  return port;
}

/** Repeats `check` until it holds. Every attempt yields to the event loop. */
async function until(check, what) {
  const deadline = Date.now() + 15_000;
  while (!(await check())) {
    assert.ok(Date.now() < deadline, `timed out waiting until ${what}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

/** A `pusher-js` client pointed at the local server, connected. */
async function connect(options = {}) {
  const client = new PusherClient(options.key ?? app.key, {
    cluster: "unused",
    wsHost: "127.0.0.1",
    wsPort: port,
    forceTLS: false,
    enabledTransports: ["ws"],
    disableStats: true,
    // What an application's auth endpoint does, using the server library.
    channelAuthorization: {
      customHandler: ({ socketId, channelName }, callback) => {
        callback(null, (options.backend ?? backend).authorizeChannel(socketId, channelName));
      },
    },
  });
  clients.push(client);
  if (options.expectFailure) {
    return client;
  }
  await until(() => client.connection.state === "connected", "the client connects");
  return client;
}

/** Subscribes and waits for the server to confirm. */
async function subscribe(client, name) {
  const channel = client.subscribe(name);
  await new Promise((resolve, reject) => {
    channel.bind("pusher:subscription_succeeded", resolve);
    channel.bind("pusher:subscription_error", (error) =>
      reject(new Error(`subscription refused: ${JSON.stringify(error)}`)),
    );
  });
  return channel;
}

/** Collects every `event` the channel receives. */
function collect(channel, event) {
  const received = [];
  channel.bind(event, (data) => received.push(data));
  return received;
}

before(async () => {
  if (!binary) {
    return;
  }
  port = await freePort();
  server = spawn(
    binary,
    [
      "--dev",
      "--listen",
      `127.0.0.1:${port}`,
      "--pusher-app-id",
      app.appId,
      "--pusher-app-key",
      app.key,
      "--pusher-app-secret",
      app.secret,
    ],
    { stdio: "ignore" },
  );
  await until(async () => {
    try {
      return (await fetch(`http://127.0.0.1:${port}/healthz`)).ok;
    } catch {
      return false;
    }
  }, "the server answers its health check");
  backend = new PusherServer({ ...app, host: "127.0.0.1", port, useTLS: false });
});

after(() => {
  for (const client of clients) {
    client.disconnect();
  }
  server?.kill("SIGKILL");
});

const options = { skip: !binary && "set TICKCAST_BIN to run" };

test("an event triggered by the server library reaches a subscribed client", options, async () => {
  const client = await connect();
  const channel = await subscribe(client, "news");
  const received = collect(channel, "headline");

  const response = await backend.trigger("news", "headline", { title: "Goal", minute: 42 });
  assert.equal(response.status, 200);

  await until(() => received.length === 1, "the event arrives");
  assert.deepEqual(received[0], { title: "Goal", minute: 42 });
});

test("one trigger reaches several channels", options, async () => {
  const client = await connect();
  const first = collect(await subscribe(client, "scores-1"), "update");
  const second = collect(await subscribe(client, "scores-2"), "update");

  await backend.trigger(["scores-1", "scores-2"], "update", "2:1");

  await until(() => first.length === 1 && second.length === 1, "both channels get the event");
  assert.deepEqual([first[0], second[0]], ["2:1", "2:1"]);
});

test("a private channel accepts the server library's signature", options, async () => {
  const client = await connect();
  const channel = await subscribe(client, "private-account-7");
  const received = collect(channel, "balance");

  await backend.trigger("private-account-7", "balance", { amount: 10 });

  await until(() => received.length === 1, "the private event arrives");
  assert.deepEqual(received[0], { amount: 10 });
});

test("a private channel refuses a signature made with another secret", options, async () => {
  const impostor = new PusherServer({ ...app, secret: "not-the-secret", host: "127.0.0.1", port, useTLS: false });
  const client = await connect({ backend: impostor });

  await assert.rejects(subscribe(client, "private-account-7"), /subscription refused/);
});

test("socket_id keeps an event from the client that caused it", options, async () => {
  const sender = await connect();
  const other = await connect();
  const atSender = collect(await subscribe(sender, "chat"), "message");
  const atOther = collect(await subscribe(other, "chat"), "message");

  await backend.trigger("chat", "message", "first", { socket_id: sender.connection.socket_id });
  await backend.trigger("chat", "message", "second");

  await until(() => atOther.length === 2 && atSender.length === 1, "both events are delivered");
  assert.deepEqual(atOther, ["first", "second"]);
  assert.deepEqual(atSender, ["second"]);
});

test("a batch of events is delivered", options, async () => {
  const client = await connect();
  const channel = await subscribe(client, "batch");
  const first = collect(channel, "one");
  const second = collect(channel, "two");

  await backend.triggerBatch([
    { channel: "batch", name: "one", data: { n: 1 } },
    { channel: "batch", name: "two", data: { n: 2 } },
  ]);

  await until(() => first.length === 1 && second.length === 1, "the batch arrives");
  assert.deepEqual([first[0], second[0]], [{ n: 1 }, { n: 2 }]);
});

test("a cache channel gives a new subscriber its last event", options, async () => {
  await backend.trigger("cache-odds", "price", { home: 1.85 });
  const client = await connect();

  const channel = client.subscribe("cache-odds");
  const received = collect(channel, "price");
  await until(() => received.length === 1, "the cached event arrives");
  assert.deepEqual(received[0], { home: 1.85 });

  const empty = client.subscribe("cache-nothing-yet");
  const misses = collect(empty, "pusher:cache_miss");
  await until(() => misses.length === 1, "the cache miss arrives");
});

test("unsubscribing stops delivery", options, async () => {
  const client = await connect();
  const kept = collect(await subscribe(client, "kept"), "tick");
  const dropped = collect(await subscribe(client, "dropped"), "tick");

  client.unsubscribe("dropped");
  await backend.trigger("dropped", "tick", 1);
  // Published after it, on the channel still subscribed: once this arrives,
  // the first would have arrived too.
  await backend.trigger("kept", "tick", 2);

  await until(() => kept.length === 1, "the later event arrives");
  assert.deepEqual(dropped, []);
});

test("a client with an unknown key is told so and does not connect", options, async () => {
  const client = await connect({ key: "some-other-key", expectFailure: true });
  const errors = [];
  client.connection.bind("error", (error) => errors.push(error));

  await until(() => errors.length > 0, "the client reports an error");
  assert.equal(errors[0].data?.code ?? errors[0].error?.data?.code, 4001);
  assert.notEqual(client.connection.state, "connected");
});
