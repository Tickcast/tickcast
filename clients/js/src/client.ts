import type { ClientFrame, ErrorCode, ServerFrame } from "./protocol.ts";

/** A published message. */
export interface Message<T = unknown> {
  channel: string;
  /** Per-channel sequence number, increasing by one per message. */
  seq: number;
  /** The payload, as published. */
  data: T;
}

/**
 * Messages this client did not receive on a channel: it was disconnected,
 * or too slow and the server dropped them.
 */
export interface Gap {
  channel: string;
  /**
   * How many messages were missed. `undefined` when it cannot be known,
   * because the channel's numbering started again (the server restarted or
   * forgot the idle channel).
   */
  missed: number | undefined;
}

/** A subscription the server refused. */
export interface SubscriptionError {
  channel: string;
  code: ErrorCode;
  message: string;
}

/** Callbacks of one subscription. Only `onMessage` is required. */
export interface SubscriptionHandlers<T = unknown> {
  onMessage: (message: Message<T>) => void;
  /** Messages were missed; refetch state from your backend if you need it. */
  onGap?: (gap: Gap) => void;
  /**
   * The server confirmed the subscription, after every (re)connect.
   * `recovered` is `true` when the client had been subscribed before and the
   * server is sending exactly the messages it missed, so nothing was lost.
   */
  onSubscribed?: (info: { recovered: boolean }) => void;
  /** The server refused the subscription. It is retried on reconnect. */
  onError?: (error: SubscriptionError) => void;
}

/** Returned by {@link Tickcast.subscribe}. */
export interface Subscription {
  readonly channel: string;
  /** Stops delivering to this subscription's callbacks. */
  unsubscribe(): void;
}

/**
 * - `connecting`: opening the socket or waiting for the server's greeting
 * - `open`: connected; subscriptions are active or being confirmed
 * - `waiting`: disconnected, a reconnect is scheduled
 * - `closed`: not connected and not trying, before `connect()` or after `close()`
 */
export type State = "connecting" | "open" | "waiting" | "closed";

/** The part of the WebSocket API this client uses. */
export interface WebSocketLike {
  onopen: ((event: unknown) => void) | null;
  onmessage: ((event: { data: unknown }) => void) | null;
  onclose: ((event: { code: number; reason: string }) => void) | null;
  onerror: ((event: unknown) => void) | null;
  send(data: string): void;
  close(code?: number, reason?: string): void;
}

/** A token, or a function that returns a fresh one for every connection. */
export type TokenSource = string | (() => string | Promise<string>);

export interface TickcastOptions {
  /** WebSocket URL of the gateway, for example `wss://rt.example.com/v1/ws`. */
  url: string;
  /**
   * Connection token. The server closes a connection when its token
   * expires, so pass a function unless the token outlives the page.
   */
  token?: TokenSource;
  /** Connect on construction. Default `true`. */
  autoConnect?: boolean;
  /** Shortest wait before reconnecting, in milliseconds. Default 500. */
  minReconnectDelay?: number;
  /** Longest wait before reconnecting, in milliseconds. Default 30,000. */
  maxReconnectDelay?: number;
  /** WebSocket implementation, for runtimes without a global `WebSocket`. */
  WebSocket?: new (url: string) => WebSocketLike;
}

type ResolvedOptions = Pick<TickcastOptions, "url" | "token" | "WebSocket"> &
  Required<Pick<TickcastOptions, "minReconnectDelay" | "maxReconnectDelay">>;

interface ClientEvents {
  state: State;
  /** A problem not tied to one subscription: bad token, protocol error. */
  error: Error;
}

interface Channel {
  handlers: Set<SubscriptionHandlers<never>>;
  /** Sequence number of the last message delivered to the handlers. */
  lastSeq: number | undefined;
  /**
   * The epoch `lastSeq` belongs to. Sequence numbers start over when the
   * server restarts or forgets a channel, and the epoch changes with them.
   */
  epoch: number | undefined;
}

const NORMAL_CLOSURE = 1000;
/** Close code for a connection this client gave up on. Private use range. */
const CLOSE_UNRESPONSIVE = 4000;

/**
 * A connection to a Tickcast gateway.
 *
 * It reconnects by itself with exponential backoff, subscribes again after
 * every reconnect asking for the messages it missed, drops the duplicate the
 * server replays as the channel's last value, and reports messages that
 * could not be recovered.
 */
export class Tickcast {
  readonly #options: ResolvedOptions;
  readonly #channels = new Map<string, Channel>();
  readonly #listeners: { [E in keyof ClientEvents]: Set<(value: ClientEvents[E]) => void> } = {
    state: new Set(),
    error: new Set(),
  };
  #state: State = "closed";
  #socket: WebSocketLike | undefined;
  /** Changes on every connect and close, so late callbacks can tell they are stale. */
  #generation = 0;
  #failures = 0;
  #reconnectTimer: ReturnType<typeof setTimeout> | undefined;
  #keepaliveTimer: ReturnType<typeof setInterval> | undefined;
  #heardFromServer = false;

  constructor(options: TickcastOptions) {
    this.#options = {
      url: options.url,
      token: options.token,
      WebSocket: options.WebSocket,
      minReconnectDelay: options.minReconnectDelay ?? 500,
      maxReconnectDelay: options.maxReconnectDelay ?? 30_000,
    };
    if (options.autoConnect ?? true) {
      this.connect();
    }
  }

  /** Current connection state. */
  get state(): State {
    return this.#state;
  }

  /** Starts connecting. Does nothing unless the client is `closed`. */
  connect(): void {
    if (this.#state !== "closed") {
      return;
    }
    this.#failures = 0;
    void this.#open();
  }

  /** Disconnects and stops reconnecting. Subscriptions are kept for `connect()`. */
  close(): void {
    this.#generation += 1;
    clearTimeout(this.#reconnectTimer);
    this.#dropSocket(NORMAL_CLOSURE, "client closed");
    this.#setState("closed");
  }

  /**
   * Subscribes to a channel. Several subscriptions to one channel share a
   * single server subscription. Safe to call in any state: the subscription
   * is sent as soon as the connection is open.
   */
  subscribe<T = unknown>(
    channel: string,
    handler: SubscriptionHandlers<T> | ((message: Message<T>) => void),
  ): Subscription {
    const handlers = (typeof handler === "function" ? { onMessage: handler } : handler) as SubscriptionHandlers<never>;
    let entry = this.#channels.get(channel);
    if (!entry) {
      entry = { handlers: new Set(), lastSeq: undefined, epoch: undefined };
      this.#channels.set(channel, entry);
      this.#sendSubscribe(channel, entry);
    }
    entry.handlers.add(handlers);

    return {
      channel,
      unsubscribe: () => {
        const current = this.#channels.get(channel);
        if (!current?.handlers.delete(handlers) || current.handlers.size > 0) {
          return;
        }
        this.#channels.delete(channel);
        this.#send({ op: "unsub", ch: channel });
      },
    };
  }

  /** Listens for state changes or connection-level errors. Returns a function that stops listening. */
  on<E extends keyof ClientEvents>(event: E, listener: (value: ClientEvents[E]) => void): () => void {
    this.#listeners[event].add(listener);
    return () => this.#listeners[event].delete(listener);
  }

  async #open(): Promise<void> {
    const generation = ++this.#generation;
    this.#setState("connecting");

    let url: string;
    try {
      url = await this.#urlWithToken();
    } catch (cause) {
      if (generation === this.#generation) {
        this.#emit("error", new Error("could not get a connection token", { cause }));
        this.#retryLater();
      }
      return;
    }
    // `close()` or another `connect()` may have happened while waiting.
    if (generation !== this.#generation) {
      return;
    }

    const Socket = this.#options.WebSocket ?? (globalThis as { WebSocket?: new (url: string) => WebSocketLike }).WebSocket;
    if (!Socket) {
      // Retrying cannot help: this runtime has no WebSocket at all.
      this.#setState("closed");
      this.#emit("error", new Error("no WebSocket implementation: pass one in the `WebSocket` option"));
      return;
    }
    const socket = new Socket(url);
    this.#socket = socket;
    socket.onmessage = (event) => {
      if (socket === this.#socket && typeof event.data === "string") {
        this.#receive(event.data);
      }
    };
    socket.onclose = () => {
      if (socket === this.#socket) {
        this.#socket = undefined;
        clearInterval(this.#keepaliveTimer);
        this.#retryLater();
      }
    };
    // A failed connection also fires `close`, which does the work.
    socket.onerror = null;
    socket.onopen = null;
  }

  async #urlWithToken(): Promise<string> {
    const source = this.#options.token;
    const token = typeof source === "function" ? await source() : source;
    if (token === undefined) {
      return this.#options.url;
    }
    const url = new URL(this.#options.url);
    url.searchParams.set("token", token);
    return url.toString();
  }

  #receive(text: string): void {
    let frame: ServerFrame;
    try {
      frame = JSON.parse(text) as ServerFrame;
    } catch {
      this.#emit("error", new Error("the server sent a frame that is not JSON"));
      return;
    }
    this.#heardFromServer = true;

    switch (frame.op) {
      case "hello":
        this.#failures = 0;
        this.#setState("open");
        this.#startKeepalive(frame.ping_interval_s);
        for (const [name, channel] of this.#channels) {
          this.#sendSubscribe(name, channel);
        }
        break;
      case "sub_ok": {
        const channel = this.#channels.get(frame.ch);
        if (!channel) {
          break;
        }
        const recovered = frame.recovered === true;
        // The numbering started again if the epoch changed. Epoch 0 means
        // the server has no numbering for the channel yet, which says
        // nothing about what came before, so it counts as a restart too. A
        // server from before epochs shows it only by counting from a lower
        // number.
        const known = (epoch: number | undefined) => epoch !== undefined && epoch !== 0;
        const restarted =
          frame.epoch === 0
            ? channel.lastSeq !== undefined
            : known(channel.epoch) && frame.epoch !== undefined
              ? frame.epoch !== channel.epoch
              : channel.lastSeq !== undefined && frame.seq < channel.lastSeq;
        if (restarted && channel.lastSeq !== undefined) {
          // Nothing can be said about what was published in between.
          channel.lastSeq = undefined;
          this.#each(channel, (handlers) => handlers.onGap?.({ channel: frame.ch, missed: undefined }));
        }
        channel.epoch = frame.epoch;
        // Recovered or not, what comes next is checked the same way: a
        // message that does not follow the last one seen is a gap.
        this.#each(channel, (handlers) => handlers.onSubscribed?.({ recovered }));
        break;
      }
      case "msg": {
        const channel = this.#channels.get(frame.ch);
        if (!channel) {
          break;
        }
        if (channel.lastSeq !== undefined) {
          if (frame.seq <= channel.lastSeq) {
            // The channel's last value, replayed after a reconnect.
            break;
          }
          const missed = frame.seq - channel.lastSeq - 1;
          if (missed > 0) {
            this.#each(channel, (handlers) => handlers.onGap?.({ channel: frame.ch, missed }));
          }
        }
        channel.lastSeq = frame.seq;
        const message = { channel: frame.ch, seq: frame.seq, data: frame.data };
        this.#each(channel, (handlers) => handlers.onMessage(message as Message<never>));
        break;
      }
      case "err": {
        const channel = frame.ch === undefined ? undefined : this.#channels.get(frame.ch);
        if (channel && frame.ch !== undefined) {
          const error = { channel: frame.ch, code: frame.code, message: frame.msg };
          this.#each(channel, (handlers) => handlers.onError?.(error));
        } else {
          this.#emit("error", new Error(`${frame.code}: ${frame.msg}`));
        }
        break;
      }
      default:
        // `pong`, `unsub_ok` and anything a newer server adds.
        break;
    }
  }

  /**
   * Browsers answer the server's pings without telling the page, so the
   * client cannot see them. It sends its own, and treats a whole interval
   * without a single frame as a dead connection.
   */
  #startKeepalive(intervalSeconds: number): void {
    clearInterval(this.#keepaliveTimer);
    this.#heardFromServer = false;
    this.#keepaliveTimer = setInterval(() => {
      if (!this.#heardFromServer) {
        const socket = this.#socket;
        this.#socket = undefined;
        clearInterval(this.#keepaliveTimer);
        this.#closeQuietly(socket, CLOSE_UNRESPONSIVE, "no answer from server");
        this.#retryLater();
        return;
      }
      this.#heardFromServer = false;
      this.#send({ op: "ping" });
    }, intervalSeconds * 1000);
  }

  #retryLater(): void {
    this.#setState("waiting");
    const { minReconnectDelay, maxReconnectDelay } = this.#options;
    const ceiling = Math.min(maxReconnectDelay, minReconnectDelay * 2 ** this.#failures);
    this.#failures += 1;
    // Between half the ceiling and the ceiling, so that clients cut off
    // together do not all come back in the same instant.
    const delay = ceiling / 2 + Math.random() * (ceiling / 2);
    const generation = this.#generation;
    this.#reconnectTimer = setTimeout(() => {
      if (generation === this.#generation) {
        void this.#open();
      }
    }, delay);
  }

  /**
   * Subscribes, asking for what was missed if this client has been on the
   * channel before. The server sends it when it still has it.
   */
  #sendSubscribe(name: string, channel: Channel): void {
    // Epoch 0 promises nothing, so there is nothing to resume.
    if (channel.lastSeq !== undefined && channel.epoch !== undefined && channel.epoch !== 0) {
      this.#send({ op: "sub", ch: name, since: channel.lastSeq, epoch: channel.epoch });
    } else {
      this.#send({ op: "sub", ch: name });
    }
  }

  #send(frame: ClientFrame): void {
    if (this.#state === "open") {
      this.#socket?.send(JSON.stringify(frame));
    }
  }

  #dropSocket(code: number, reason: string): void {
    const socket = this.#socket;
    this.#socket = undefined;
    clearInterval(this.#keepaliveTimer);
    this.#closeQuietly(socket, code, reason);
  }

  #closeQuietly(socket: WebSocketLike | undefined, code: number, reason: string): void {
    if (!socket) {
      return;
    }
    socket.onmessage = null;
    socket.onclose = null;
    try {
      socket.close(code, reason);
    } catch {
      // Closing a socket that never opened may throw; it is gone either way.
    }
  }

  #each(channel: Channel, call: (handlers: SubscriptionHandlers<never>) => void): void {
    // Copied, so a callback may unsubscribe while being called.
    for (const handlers of [...channel.handlers]) {
      call(handlers);
    }
  }

  #setState(state: State): void {
    if (state !== this.#state) {
      this.#state = state;
      this.#emit("state", state);
    }
  }

  #emit<E extends keyof ClientEvents>(event: E, value: ClientEvents[E]): void {
    for (const listener of [...this.#listeners[event]]) {
      listener(value);
    }
  }
}
