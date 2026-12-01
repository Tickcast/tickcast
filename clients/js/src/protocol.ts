// Wire types of Tickcast protocol version 1. The specification is
// docs/protocol.md; the server-side source of truth is the
// `tickcast-protocol` crate.

/** Protocol version this client speaks. */
export const PROTOCOL_VERSION = 1;

/** Machine-readable reason carried by an `err` frame. */
export type ErrorCode =
  | "bad_request"
  | "invalid_channel"
  | "forbidden"
  | "limit_exceeded";

/** A frame the client sends. */
export type ClientFrame =
  | { op: "sub"; ch: string; since?: number; epoch?: number }
  | { op: "unsub"; ch: string }
  | { op: "ping" };

/** A frame the server sends. */
export type ServerFrame =
  | { op: "hello"; sid: number; v: number; ping_interval_s: number }
  | { op: "sub_ok"; ch: string; seq: number; epoch?: number; recovered?: boolean }
  | { op: "unsub_ok"; ch: string }
  | { op: "msg"; ch: string; seq: number; data: unknown }
  | { op: "pong" }
  | { op: "err"; code: ErrorCode; msg: string; ch?: string };

/** WebSocket close code the server uses for policy closes. */
export const CLOSE_POLICY_VIOLATION = 1008;
