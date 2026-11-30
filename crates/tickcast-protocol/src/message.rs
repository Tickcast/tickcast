use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// A frame sent by a client.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ClientMsg {
    /// Subscribe to a channel.
    Sub {
        /// Channel name.
        ch: String,
        /// Optional request id echoed in the reply.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<u64>,
        /// Sequence number of the last message the client received on this
        /// channel, to get what it missed since. Needs `epoch`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        since: Option<u64>,
        /// The `epoch` of the `sub_ok` that `since` belongs to.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        epoch: Option<u64>,
    },
    /// Unsubscribe from a channel.
    Unsub {
        /// Channel name.
        ch: String,
        /// Optional request id echoed in the reply.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        id: Option<u64>,
    },
    /// Application-level keepalive; the server answers with `pong`.
    Ping,
}

/// Machine-readable reason carried by an `err` frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// The frame was not valid JSON or not a known operation.
    BadRequest,
    /// The channel name is not legal.
    InvalidChannel,
    /// The connection's token does not grant this channel.
    Forbidden,
    /// A per-connection or server-wide limit was hit.
    LimitExceeded,
}

/// A frame sent by the server.
///
/// This type only serializes. Clients should deserialize into
/// [`ServerFrame`], which keeps `data` as raw JSON.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ServerMsg {
    /// First frame on every connection.
    Hello {
        /// Server-assigned connection id.
        sid: u64,
        /// Protocol version.
        v: u32,
        /// Seconds between server pings.
        ping_interval_s: u64,
    },
    /// The subscription is active.
    SubOk {
        /// Channel name.
        ch: String,
        /// Sequence number of the channel's latest message.
        seq: u64,
        /// Identifies this run of the channel's sequence numbers. They start
        /// over, and the epoch changes, when the server restarts or forgets
        /// a channel nobody was using.
        epoch: u64,
        /// Present when the `sub` carried `since`: whether the messages after
        /// it follow this frame, with none missing.
        #[serde(skip_serializing_if = "Option::is_none")]
        recovered: Option<bool>,
        /// Request id from the `sub` frame.
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<u64>,
    },
    /// The subscription was removed.
    UnsubOk {
        /// Channel name.
        ch: String,
        /// Request id from the `unsub` frame.
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<u64>,
    },
    /// A published message.
    Msg {
        /// Channel name.
        ch: String,
        /// Per-channel sequence number, increasing by one per message.
        seq: u64,
        /// The payload exactly as it was published.
        data: Box<RawValue>,
    },
    /// Reply to a client `ping`.
    Pong,
    /// A request failed. The connection stays open.
    Err {
        /// Machine-readable reason.
        code: ErrorCode,
        /// Human-readable detail.
        msg: String,
        /// Channel the error refers to, if any.
        #[serde(skip_serializing_if = "Option::is_none")]
        ch: Option<String>,
        /// Request id of the failed frame, if it had one.
        #[serde(skip_serializing_if = "Option::is_none")]
        id: Option<u64>,
    },
}

/// Flat, client-side view of any server frame.
///
/// Which fields are present depends on `op`; see [`ServerMsg`].
#[derive(Debug, Clone, Deserialize)]
pub struct ServerFrame {
    /// Operation name: `hello`, `sub_ok`, `unsub_ok`, `msg`, `pong` or `err`.
    pub op: String,
    /// Channel name.
    #[serde(default)]
    pub ch: Option<String>,
    /// Sequence number.
    #[serde(default)]
    pub seq: Option<u64>,
    /// Epoch of the channel's sequence numbers, from `sub_ok`.
    #[serde(default)]
    pub epoch: Option<u64>,
    /// Whether a `sub` with `since` was given what it missed, from `sub_ok`.
    #[serde(default)]
    pub recovered: Option<bool>,
    /// Message payload as raw JSON.
    #[serde(default)]
    pub data: Option<Box<RawValue>>,
    /// Request id.
    #[serde(default)]
    pub id: Option<u64>,
    /// Connection id from `hello`.
    #[serde(default)]
    pub sid: Option<u64>,
    /// Error code from `err`.
    #[serde(default)]
    pub code: Option<ErrorCode>,
    /// Error detail from `err`.
    #[serde(default)]
    pub msg: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_frames_parse() {
        let sub: ClientMsg =
            serde_json::from_str(r#"{"op":"sub","ch":"match:1","id":7}"#).expect("sub parses");
        assert_eq!(
            sub,
            ClientMsg::Sub {
                ch: "match:1".into(),
                id: Some(7),
                since: None,
                epoch: None,
            }
        );
        let resume: ClientMsg =
            serde_json::from_str(r#"{"op":"sub","ch":"match:1","since":41,"epoch":9001}"#)
                .expect("sub with since parses");
        assert_eq!(
            resume,
            ClientMsg::Sub {
                ch: "match:1".into(),
                id: None,
                since: Some(41),
                epoch: Some(9001),
            }
        );
        let ping: ClientMsg = serde_json::from_str(r#"{"op":"ping"}"#).expect("ping parses");
        assert_eq!(ping, ClientMsg::Ping);
        assert!(serde_json::from_str::<ClientMsg>(r#"{"op":"nope"}"#).is_err());
    }

    #[test]
    fn msg_frame_keeps_payload_bytes_verbatim() {
        let payload = r#"{"home": 1.85,"away":2.10}"#;
        let data = RawValue::from_string(payload.to_owned()).expect("valid json");
        let encoded = serde_json::to_string(&ServerMsg::Msg {
            ch: "match:1".into(),
            seq: 3,
            data,
        })
        .expect("encodes");

        assert_eq!(
            encoded,
            format!(r#"{{"op":"msg","ch":"match:1","seq":3,"data":{payload}}}"#)
        );

        let frame: ServerFrame = serde_json::from_str(&encoded).expect("decodes");
        assert_eq!(frame.op, "msg");
        assert_eq!(frame.seq, Some(3));
        assert_eq!(frame.data.expect("data").get(), payload);
    }

    #[test]
    fn sub_ok_carries_the_epoch_and_says_recovered_only_when_asked() {
        let plain = serde_json::to_string(&ServerMsg::SubOk {
            ch: "match:1".into(),
            seq: 17,
            epoch: 9001,
            recovered: None,
            id: Some(1),
        })
        .expect("encodes");
        assert_eq!(
            plain,
            r#"{"op":"sub_ok","ch":"match:1","seq":17,"epoch":9001,"id":1}"#
        );

        let resumed = serde_json::to_string(&ServerMsg::SubOk {
            ch: "match:1".into(),
            seq: 17,
            epoch: 9001,
            recovered: Some(true),
            id: None,
        })
        .expect("encodes");
        assert_eq!(
            resumed,
            r#"{"op":"sub_ok","ch":"match:1","seq":17,"epoch":9001,"recovered":true}"#
        );
        let frame: ServerFrame = serde_json::from_str(&resumed).expect("decodes");
        assert_eq!((frame.epoch, frame.recovered), (Some(9001), Some(true)));
    }

    #[test]
    fn err_frame_omits_absent_fields() {
        let encoded = serde_json::to_string(&ServerMsg::Err {
            code: ErrorCode::Forbidden,
            msg: "nope".into(),
            ch: None,
            id: None,
        })
        .expect("encodes");
        assert_eq!(encoded, r#"{"op":"err","code":"forbidden","msg":"nope"}"#);
    }
}
