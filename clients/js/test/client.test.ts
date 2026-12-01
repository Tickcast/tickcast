// Behaviour of the client against a scripted socket and mocked timers.
import assert from "node:assert/strict";
import { afterEach, beforeEach, test } from "node:test";

import { Tickcast } from "../src/index.ts";
import type { Gap, Message, State, WebSocketLike } from "../src/index.ts";

/** A socket the test drives by hand. */
class FakeSocket implements WebSocketLike {
  static opened: FakeSocket[] = [];
  static get latest(): FakeSocket {
    const socket = FakeSocket.opened.at(-1);
    assert.ok(socket, "a socket was opened");
    return socket;
  }

  onopen: ((event: unknown) => void) | null = null;
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onclose: ((event: { code: number; reason: string }) => void) | null = null;
  onerror: ((event: unknown) => void) | null = null;
  readonly url: string;
  readonly sent: unknown[] = [];
  closedWith: { code?: number; reason?: string } | undefined;

  constructor(url: string) {
    this.url = url;
    FakeSocket.opened.push(this);
  }

  send(data: string): void {
    this.sent.push(JSON.parse(data));
  }

  close(code?: number, reason?: string): void {
    this.closedWith = { code, reason };
  }

  /** The server sends a frame. */
  receive(frame: object): void {
    this.onmessage?.({ data: JSON.stringify(frame) });
  }

  /** The server greets, as it does first on every connection. */
  hello(pingIntervalSeconds = 25): void {
    this.receive({ op: "hello", sid: 1, v: 1, ping_interval_s: pingIntervalSeconds });
  }

  /** The connection ends from the server's side. */
  drop(code = 1006, reason = ""): void {
    this.onclose?.({ code, reason });
  }
}

/** Lets promise callbacks run, such as the one that resolves the token. */
const settle = () => new Promise<void>((resolve) => setImmediate(resolve));

const created: Tickcast[] = [];

function client(options: Partial<ConstructorParameters<typeof Tickcast>[0]> = {}): Tickcast {
  const realtime = new Tickcast({ url: "ws://gateway.test/v1/ws", WebSocket: FakeSocket, ...options });
  created.push(realtime);
  return realtime;
}

beforeEach(() => {
  FakeSocket.opened = [];
});

afterEach(() => {
  // An open client keeps timers running, which would keep the test process alive.
  for (const realtime of created.splice(0)) {
    realtime.close();
  }
});

test("connects with the token and subscribes after the greeting", async () => {
  const realtime = client({ token: "abc" });
  const states: State[] = [];
  realtime.on("state", (state) => states.push(state));
  realtime.subscribe("match:1", () => {});
  await settle();

  const socket = FakeSocket.latest;
  assert.equal(socket.url, "ws://gateway.test/v1/ws?token=abc");
  assert.deepEqual(socket.sent, [], "nothing is sent before the greeting");

  socket.hello();
  assert.deepEqual(socket.sent, [{ op: "sub", ch: "match:1" }]);
  assert.equal(realtime.state, "open");
  assert.deepEqual(states, ["open"]);
});

test("delivers messages to every subscription of a channel over one server subscription", async () => {
  const realtime = client();
  const first: Message[] = [];
  const second: Message[] = [];
  const one = realtime.subscribe("odds", (message) => first.push(message));
  const two = realtime.subscribe("odds", (message) => second.push(message));
  await settle();
  const socket = FakeSocket.latest;
  socket.hello();
  socket.receive({ op: "sub_ok", ch: "odds", seq: 0 });
  socket.receive({ op: "msg", ch: "odds", seq: 1, data: { home: 1.85 } });

  assert.deepEqual(first, [{ channel: "odds", seq: 1, data: { home: 1.85 } }]);
  assert.deepEqual(second, first);
  assert.deepEqual(socket.sent, [{ op: "sub", ch: "odds" }]);

  one.unsubscribe();
  assert.equal(socket.sent.length, 1, "the channel still has a subscriber");
  two.unsubscribe();
  one.unsubscribe();
  assert.deepEqual(socket.sent.at(-1), { op: "unsub", ch: "odds" });
  assert.equal(socket.sent.length, 2);

  socket.receive({ op: "msg", ch: "odds", seq: 2, data: null });
  assert.equal(first.length, 1, "nothing is delivered after unsubscribing");
});

test("reconnects, subscribes again and does not deliver the replayed last value twice", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100, maxReconnectDelay: 1000 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  let confirmations = 0;
  realtime.subscribe("odds", {
    onMessage: (message) => seen.push(message.seq),
    onGap: (gap) => gaps.push(gap),
    onSubscribed: () => confirmations++,
  });
  await settle();
  const first = FakeSocket.latest;
  first.hello();
  first.receive({ op: "sub_ok", ch: "odds", seq: 4 });
  first.receive({ op: "msg", ch: "odds", seq: 4, data: 1 });
  first.receive({ op: "msg", ch: "odds", seq: 5, data: 2 });

  first.drop();
  assert.equal(realtime.state, "waiting");
  t.mock.timers.tick(100);
  await settle();
  const second = FakeSocket.latest;
  assert.notEqual(second, first);
  second.hello();
  assert.deepEqual(second.sent, [{ op: "sub", ch: "odds" }]);

  // Nothing was published meanwhile: the server replays seq 5.
  second.receive({ op: "sub_ok", ch: "odds", seq: 5 });
  second.receive({ op: "msg", ch: "odds", seq: 5, data: 2 });
  second.receive({ op: "msg", ch: "odds", seq: 6, data: 3 });

  assert.deepEqual(seen, [4, 5, 6]);
  assert.deepEqual(gaps, []);
  assert.equal(confirmations, 2);
});

test("reports how many messages were missed", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  realtime.subscribe("odds", { onMessage: (message) => seen.push(message.seq), onGap: (gap) => gaps.push(gap) });
  await settle();
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 1, data: null });
  // The server dropped 2 and 3 because this client was slow.
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 4, data: null });

  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  // Three were published while disconnected; the last of them is replayed.
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 7 });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 7, data: null });

  assert.deepEqual(seen, [1, 4, 7]);
  assert.deepEqual(gaps, [
    { channel: "odds", missed: 2 },
    { channel: "odds", missed: 2 },
  ]);
});

test("reports a gap of unknown size when the channel's numbering starts again", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  realtime.subscribe("odds", { onMessage: (message) => seen.push(message.seq), onGap: (gap) => gaps.push(gap) });
  await settle();
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 40, data: null });

  // The server restarts.
  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 2 });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 2, data: null });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 3, data: null });

  assert.deepEqual(gaps, [{ channel: "odds", missed: undefined }]);
  assert.deepEqual(seen, [40, 2, 3]);
});

test("asks to resume on reconnect and reports no gap when the server recovers", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  const confirmations: boolean[] = [];
  realtime.subscribe("odds", {
    onMessage: (message) => seen.push(message.seq),
    onGap: (gap) => gaps.push(gap),
    onSubscribed: ({ recovered }) => confirmations.push(recovered),
  });
  await settle();
  FakeSocket.latest.hello();
  assert.deepEqual(FakeSocket.latest.sent, [{ op: "sub", ch: "odds" }], "nothing to resume from yet");
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 0, epoch: 77 });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 1, data: null });

  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  FakeSocket.latest.hello();
  assert.deepEqual(FakeSocket.latest.sent, [{ op: "sub", ch: "odds", since: 1, epoch: 77 }]);

  // Three were published meanwhile and the server still has them all.
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 4, epoch: 77, recovered: true });
  for (const seq of [2, 3, 4]) {
    FakeSocket.latest.receive({ op: "msg", ch: "odds", seq, data: null });
  }

  assert.deepEqual(seen, [1, 2, 3, 4]);
  assert.deepEqual(gaps, []);
  assert.deepEqual(confirmations, [false, true]);
});

test("reports the gap when the server could not recover", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  realtime.subscribe("odds", { onMessage: (message) => seen.push(message.seq), onGap: (gap) => gaps.push(gap) });
  await settle();
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 0, epoch: 77 });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 1, data: null });

  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  FakeSocket.latest.hello();
  // Same run of numbers, but the channel no longer has 2 to 8: only the
  // last value comes.
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 9, epoch: 77, recovered: false });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 9, data: null });

  assert.deepEqual(seen, [1, 9]);
  assert.deepEqual(gaps, [{ channel: "odds", missed: 7 }]);
});

test("reports a gap of unknown size when the channel's epoch changed", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  realtime.subscribe("odds", { onMessage: (message) => seen.push(message.seq), onGap: (gap) => gaps.push(gap) });
  await settle();
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 0, epoch: 77 });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 3, data: null });

  // The server restarts and, this time, has counted past where the client
  // was. Only the epoch shows that these are other numbers.
  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 8, epoch: 78, recovered: false });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 8, data: null });

  assert.deepEqual(gaps, [{ channel: "odds", missed: undefined }]);
  assert.deepEqual(seen, [3, 8]);

  // The next reconnect resumes from the new numbers.
  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  FakeSocket.latest.hello();
  assert.deepEqual(FakeSocket.latest.sent, [{ op: "sub", ch: "odds", since: 8, epoch: 78 }]);
});

test("treats epoch 0 as no numbering: no resume, and a gap if it had messages", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  const seen: number[] = [];
  const gaps: Gap[] = [];
  realtime.subscribe("odds", { onMessage: (message) => seen.push(message.seq), onGap: (gap) => gaps.push(gap) });
  await settle();
  FakeSocket.latest.hello();
  // A cluster server that has not seen the channel numbered yet.
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 0, epoch: 0 });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 12, data: null });

  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  FakeSocket.latest.hello();
  assert.deepEqual(FakeSocket.latest.sent, [{ op: "sub", ch: "odds" }], "no resume under epoch 0");
  // Another server that does not know the channel's numbers either.
  FakeSocket.latest.receive({ op: "sub_ok", ch: "odds", seq: 0, epoch: 0 });
  FakeSocket.latest.receive({ op: "msg", ch: "odds", seq: 3, data: null });

  assert.deepEqual(seen, [12, 3], "a lower number is not taken for a duplicate");
  assert.deepEqual(gaps, [{ channel: "odds", missed: undefined }]);
});

test("asks for a fresh token on every connection", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  let issued = 0;
  client({ token: async () => `token-${++issued}`, minReconnectDelay: 100 });
  await settle();
  assert.equal(FakeSocket.latest.url, "ws://gateway.test/v1/ws?token=token-1");
  FakeSocket.latest.hello();

  FakeSocket.latest.drop(1008, "token expired");
  t.mock.timers.tick(100);
  await settle();
  assert.equal(FakeSocket.latest.url, "ws://gateway.test/v1/ws?token=token-2");
});

test("retries when the token cannot be fetched", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  let attempts = 0;
  const realtime = client({
    token: () => {
      attempts += 1;
      if (attempts === 1) {
        throw new Error("auth service is down");
      }
      return "ok";
    },
    minReconnectDelay: 100,
  });
  const errors: Error[] = [];
  realtime.on("error", (error) => errors.push(error));
  await settle();

  assert.equal(FakeSocket.opened.length, 0);
  assert.equal(realtime.state, "waiting");
  assert.equal(errors.length, 1);
  t.mock.timers.tick(100);
  await settle();
  assert.equal(FakeSocket.latest.url, "ws://gateway.test/v1/ws?token=ok");
});

test("waits longer after every failed attempt, up to the maximum, and starts over after a greeting", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  client({ minReconnectDelay: 100, maxReconnectDelay: 400 });
  await settle();

  // Each wait is between half its ceiling and the ceiling: 100, 200, 400, 400.
  for (const ceiling of [100, 200, 400, 400]) {
    const before = FakeSocket.opened.length;
    FakeSocket.latest.drop();
    t.mock.timers.tick(ceiling / 2 - 1);
    await settle();
    assert.equal(FakeSocket.opened.length, before, `no retry before ${ceiling / 2} ms`);
    t.mock.timers.tick(ceiling / 2 + 1);
    await settle();
    assert.equal(FakeSocket.opened.length, before + 1, `retry within ${ceiling} ms`);
  }

  FakeSocket.latest.hello();
  const before = FakeSocket.opened.length;
  FakeSocket.latest.drop();
  t.mock.timers.tick(100);
  await settle();
  assert.equal(FakeSocket.opened.length, before + 1, "the first wait is short again");
});

test("pings every interval and reconnects when the server stops answering", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  await settle();
  const socket = FakeSocket.latest;
  socket.hello(10);

  // A frame arrived during the interval, so the connection is alive.
  socket.receive({ op: "pong" });
  t.mock.timers.tick(10_000);
  assert.deepEqual(socket.sent, [{ op: "ping" }]);
  assert.equal(realtime.state, "open");

  // Nothing arrives during the next one.
  t.mock.timers.tick(10_000);
  assert.equal(socket.closedWith?.code, 4000);
  assert.equal(realtime.state, "waiting");
  t.mock.timers.tick(100);
  await settle();
  assert.notEqual(FakeSocket.latest, socket);
});

test("reports a refused subscription and keeps the connection", async () => {
  const realtime = client();
  const refused: unknown[] = [];
  const general: Error[] = [];
  realtime.subscribe("admin", { onMessage: () => {}, onError: (error) => refused.push(error) });
  realtime.on("error", (error) => general.push(error));
  await settle();
  FakeSocket.latest.hello();
  FakeSocket.latest.receive({ op: "err", code: "forbidden", msg: "token does not grant this channel", ch: "admin" });
  FakeSocket.latest.receive({ op: "err", code: "bad_request", msg: "unrecognised frame" });

  assert.deepEqual(refused, [
    { channel: "admin", code: "forbidden", message: "token does not grant this channel" },
  ]);
  assert.equal(general.length, 1);
  assert.equal(realtime.state, "open");
});

test("close stops reconnecting, and connect resumes with the same subscriptions", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout", "setInterval"] });
  const realtime = client({ minReconnectDelay: 100 });
  realtime.subscribe("odds", () => {});
  await settle();
  const socket = FakeSocket.latest;
  socket.hello();

  realtime.close();
  assert.equal(socket.closedWith?.code, 1000);
  assert.equal(realtime.state, "closed");
  t.mock.timers.tick(60_000);
  await settle();
  assert.equal(FakeSocket.opened.length, 1, "no reconnect after close");

  realtime.connect();
  await settle();
  FakeSocket.latest.hello();
  assert.deepEqual(FakeSocket.latest.sent, [{ op: "sub", ch: "odds" }]);
});

test("does not connect until asked when autoConnect is off", async () => {
  const realtime = client({ autoConnect: false });
  await settle();
  assert.equal(FakeSocket.opened.length, 0);
  assert.equal(realtime.state, "closed");

  realtime.connect();
  await settle();
  assert.equal(FakeSocket.opened.length, 1);
});
