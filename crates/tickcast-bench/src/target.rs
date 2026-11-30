//! The server under test: how to connect, subscribe, read messages and
//! publish for each supported wire protocol.
//!
//! Tickcast's own protocol is the default. The Centrifugo and Pusher
//! protocols exist so the same generator, with the same load, can be pointed
//! at other gateways for a like-for-like comparison.

use std::time::{SystemTime, UNIX_EPOCH};

use clap::ValueEnum;
use hmac::{Hmac, Mac};
use md5::{Digest, Md5};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::Sha256;

/// Wire protocol spoken by the server under test.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum Protocol {
    /// Tickcast protocol v1.
    Tickcast,
    /// Centrifugo bidirectional JSON protocol.
    Centrifugo,
    /// Pusher Channels protocol v7 (Sockudo, Soketi, Laravel Reverb, Pusher).
    Pusher,
}

/// Id of the first subscribe request on a Centrifugo connection. Replies
/// with this id or a later one acknowledge a subscription.
const CENTRIFUGO_FIRST_SUBSCRIBE_ID: u32 = 2;

/// Event name used for messages published through the Pusher protocol.
const PUSHER_EVENT: &str = "tick";

/// Payload published by the generator.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct Payload {
    /// Publish time, microseconds since the Unix epoch.
    pub(crate) t: u64,
    /// Padding to reach the requested payload size.
    pub(crate) pad: String,
}

/// What one incoming text frame meant.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Incoming {
    /// Subscriptions acknowledged by this frame.
    pub(crate) subscribed: usize,
    /// The server rejected something; the connection is useless.
    pub(crate) error: Option<String>,
    /// A frame the client must send back (keepalive answer).
    pub(crate) reply: Option<&'static str>,
}

/// Connection details of the server under test.
#[derive(Debug, Clone)]
pub(crate) struct Target {
    pub(crate) protocol: Protocol,
    /// Base URL, for example `http://127.0.0.1:8080`, without a trailing slash.
    pub(crate) server: String,
    pub(crate) token: Option<String>,
    pub(crate) api_key: Option<String>,
    pub(crate) app_id: String,
    pub(crate) app_key: String,
    pub(crate) app_secret: String,
}

impl Target {
    /// URL subscribers connect to.
    pub(crate) fn ws_url(&self) -> anyhow::Result<String> {
        let base = if let Some(rest) = self.server.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = self.server.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            anyhow::bail!("--server must start with http:// or https://");
        };
        Ok(match self.protocol {
            Protocol::Tickcast => match &self.token {
                Some(token) => format!("{base}/v1/ws?token={token}"),
                None => format!("{base}/v1/ws"),
            },
            Protocol::Centrifugo => format!("{base}/connection/websocket"),
            Protocol::Pusher => format!(
                "{base}/app/{}?protocol=7&client=tickcast-bench&version=0&flash=false",
                self.app_key
            ),
        })
    }

    /// Frames a client sends right after the socket opens to end up
    /// subscribed to `channels`.
    pub(crate) fn subscribe_frames(&self, channels: &[String]) -> Vec<String> {
        match self.protocol {
            Protocol::Tickcast => channels
                .iter()
                .map(|channel| serde_json::json!({"op": "sub", "ch": channel}).to_string())
                .collect(),
            Protocol::Centrifugo => {
                let connect = match &self.token {
                    Some(token) => serde_json::json!({"id": 1, "connect": {"token": token}}),
                    None => serde_json::json!({"id": 1, "connect": {}}),
                };
                // Request 1 connects; every later id is a subscription.
                let subscribes =
                    channels
                        .iter()
                        .zip(CENTRIFUGO_FIRST_SUBSCRIBE_ID..)
                        .map(|(channel, id)| {
                            serde_json::json!({"id": id, "subscribe": {"channel": channel}})
                                .to_string()
                        });
                std::iter::once(connect.to_string())
                    .chain(subscribes)
                    .collect()
            }
            Protocol::Pusher => channels
                .iter()
                .map(|channel| {
                    serde_json::json!({
                        "event": "pusher:subscribe",
                        "data": {"channel": channel},
                    })
                    .to_string()
                })
                .collect(),
        }
    }

    /// Interprets one incoming text frame. Publish timestamps of any
    /// messages it carries are appended to `sent_at`.
    pub(crate) fn read(&self, text: &str, sent_at: &mut Vec<u64>) -> Incoming {
        match self.protocol {
            Protocol::Tickcast => read_tickcast(text, sent_at),
            Protocol::Centrifugo => read_centrifugo(text, sent_at),
            Protocol::Pusher => read_pusher(text, sent_at),
        }
    }

    /// Builds the HTTP request that publishes `payload` to `channel`.
    pub(crate) fn publish(
        &self,
        client: &reqwest::Client,
        channel: &str,
        payload: &Payload,
    ) -> anyhow::Result<reqwest::RequestBuilder> {
        Ok(match self.protocol {
            Protocol::Tickcast => {
                let request = client
                    .post(format!("{}/v1/publish", self.server))
                    .json(&serde_json::json!({"channel": channel, "data": payload}));
                match &self.api_key {
                    Some(key) => request.bearer_auth(key),
                    None => request,
                }
            }
            Protocol::Centrifugo => {
                let request = client
                    .post(format!("{}/api/publish", self.server))
                    .json(&serde_json::json!({"channel": channel, "data": payload}));
                match &self.api_key {
                    Some(key) => request.header("X-API-Key", key),
                    None => request,
                }
            }
            Protocol::Pusher => {
                // Pusher carries the payload as a JSON string inside the event.
                let body = serde_json::json!({
                    "name": PUSHER_EVENT,
                    "channel": channel,
                    "data": serde_json::to_string(payload)?,
                })
                .to_string();
                let path = format!("/apps/{}/events", self.app_id);
                let timestamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
                let query =
                    pusher_signed_query(&self.app_key, &self.app_secret, &path, &body, timestamp);
                client
                    .post(format!("{}{path}?{query}", self.server))
                    .header("content-type", "application/json")
                    .body(body)
            }
        })
    }
}

fn payload_time(raw: &str) -> Option<u64> {
    serde_json::from_str::<Payload>(raw).ok().map(|p| p.t)
}

fn read_tickcast(text: &str, sent_at: &mut Vec<u64>) -> Incoming {
    #[derive(Deserialize)]
    struct Frame<'a> {
        op: &'a str,
        #[serde(borrow, default)]
        data: Option<&'a RawValue>,
        #[serde(default)]
        msg: Option<String>,
    }
    let mut incoming = Incoming::default();
    let Ok(frame) = serde_json::from_str::<Frame>(text) else {
        return incoming;
    };
    match frame.op {
        "msg" => sent_at.extend(frame.data.and_then(|data| payload_time(data.get()))),
        "sub_ok" => incoming.subscribed = 1,
        "err" => incoming.error = Some(frame.msg.unwrap_or_default()),
        _ => {}
    }
    incoming
}

fn read_centrifugo(text: &str, sent_at: &mut Vec<u64>) -> Incoming {
    #[derive(Deserialize)]
    struct Reply<'a> {
        #[serde(default)]
        id: Option<u32>,
        #[serde(default)]
        error: Option<serde_json::Value>,
        #[serde(borrow, default)]
        push: Option<Push<'a>>,
    }
    #[derive(Deserialize)]
    struct Push<'a> {
        #[serde(borrow, default, rename = "pub")]
        publication: Option<Publication<'a>>,
    }
    #[derive(Deserialize)]
    struct Publication<'a> {
        #[serde(borrow)]
        data: &'a RawValue,
    }

    let mut incoming = Incoming::default();
    // Centrifugo may batch several replies in one frame, one JSON per line.
    for line in text.lines() {
        let line = line.trim();
        if line == "{}" {
            // Server ping; it expects an empty object back.
            incoming.reply = Some("{}");
            continue;
        }
        let Ok(reply) = serde_json::from_str::<Reply>(line) else {
            continue;
        };
        if let Some(error) = reply.error {
            incoming.error = Some(error.to_string());
        } else if reply
            .id
            .is_some_and(|id| id >= CENTRIFUGO_FIRST_SUBSCRIBE_ID)
        {
            incoming.subscribed += 1;
        } else if let Some(publication) = reply.push.and_then(|push| push.publication) {
            sent_at.extend(payload_time(publication.data.get()));
        }
    }
    incoming
}

fn read_pusher(text: &str, sent_at: &mut Vec<u64>) -> Incoming {
    #[derive(Deserialize)]
    struct Frame<'a> {
        event: &'a str,
        #[serde(borrow, default)]
        data: Option<&'a RawValue>,
    }
    let mut incoming = Incoming::default();
    let Ok(frame) = serde_json::from_str::<Frame>(text) else {
        return incoming;
    };
    match frame.event {
        PUSHER_EVENT => {
            // `data` is normally a JSON string holding the payload; accept a
            // plain object too.
            let time =
                frame
                    .data
                    .and_then(|data| match serde_json::from_str::<String>(data.get()) {
                        Ok(inner) => payload_time(&inner),
                        Err(_) => payload_time(data.get()),
                    });
            sent_at.extend(time);
        }
        "pusher_internal:subscription_succeeded" => incoming.subscribed = 1,
        "pusher:ping" => incoming.reply = Some(r#"{"event":"pusher:pong","data":"{}"}"#),
        "pusher:error" => {
            incoming.error = Some(frame.data.map(|d| d.get().to_owned()).unwrap_or_default());
        }
        _ => {}
    }
    incoming
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, byte| {
        // Writing to a String cannot fail.
        let _ = write!(out, "{byte:02x}");
        out
    })
}

/// Query string that authenticates a Pusher REST API `POST`.
fn pusher_signed_query(key: &str, secret: &str, path: &str, body: &str, timestamp: u64) -> String {
    let body_md5 = hex(&Md5::digest(body.as_bytes()));
    let query =
        format!("auth_key={key}&auth_timestamp={timestamp}&auth_version=1.0&body_md5={body_md5}");
    let to_sign = format!("POST\n{path}\n{query}");
    // HMAC accepts keys of any length, so this cannot fail.
    let signature = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .map(|mut mac| {
            mac.update(to_sign.as_bytes());
            hex(&mac.finalize().into_bytes())
        })
        .unwrap_or_default();
    format!("{query}&auth_signature={signature}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn target(protocol: Protocol) -> Target {
        Target {
            protocol,
            server: "http://127.0.0.1:8080".into(),
            token: None,
            api_key: None,
            app_id: "app-id".into(),
            app_key: "app-key".into(),
            app_secret: "app-secret".into(),
        }
    }

    #[test]
    fn websocket_urls_follow_each_protocol() {
        let url = |p| target(p).ws_url().expect("valid server url");
        assert_eq!(url(Protocol::Tickcast), "ws://127.0.0.1:8080/v1/ws");
        assert_eq!(
            url(Protocol::Centrifugo),
            "ws://127.0.0.1:8080/connection/websocket"
        );
        assert_eq!(
            url(Protocol::Pusher),
            "ws://127.0.0.1:8080/app/app-key?protocol=7&client=tickcast-bench&version=0&flash=false"
        );
    }

    #[test]
    fn subscribe_frames_cover_every_channel() {
        let channels = ["a".to_owned(), "b".to_owned()];
        let frames = |p| target(p).subscribe_frames(&channels);
        assert_eq!(
            frames(Protocol::Tickcast),
            [r#"{"ch":"a","op":"sub"}"#, r#"{"ch":"b","op":"sub"}"#]
        );
        assert_eq!(
            frames(Protocol::Centrifugo),
            [
                r#"{"connect":{},"id":1}"#,
                r#"{"id":2,"subscribe":{"channel":"a"}}"#,
                r#"{"id":3,"subscribe":{"channel":"b"}}"#,
            ]
        );
        assert_eq!(frames(Protocol::Pusher).len(), 2);
    }

    #[test]
    fn tickcast_frames_are_understood() {
        let target = target(Protocol::Tickcast);
        let mut times = Vec::new();
        assert_eq!(
            target
                .read(r#"{"op":"sub_ok","ch":"bench-0","seq":0}"#, &mut times)
                .subscribed,
            1
        );
        target.read(
            r#"{"op":"msg","ch":"bench-0","seq":1,"data":{"t":42,"pad":"x"}}"#,
            &mut times,
        );
        assert_eq!(times, [42]);
        let refused = target.read(r#"{"op":"err","code":"forbidden","msg":"no"}"#, &mut times);
        assert_eq!(refused.error.as_deref(), Some("no"));
    }

    #[test]
    fn centrifugo_frames_are_understood_including_batches_and_pings() {
        let target = target(Protocol::Centrifugo);
        let mut times = Vec::new();
        let batch = concat!(
            r#"{"id":1,"connect":{"client":"c","ping":25,"pong":true}}"#,
            "\n",
            r#"{"id":2,"subscribe":{}}"#,
            "\n",
            r#"{"id":3,"subscribe":{}}"#,
            "\n",
            r#"{"push":{"channel":"bench-0","pub":{"data":{"t":7,"pad":""}}}}"#,
        );
        assert_eq!(target.read(batch, &mut times).subscribed, 2);
        assert_eq!(times, [7]);
        assert_eq!(target.read("{}", &mut times).reply, Some("{}"));
        let refused = target.read(
            r#"{"id":2,"error":{"code":103,"message":"permission denied"}}"#,
            &mut times,
        );
        assert!(refused.error.is_some());
        assert_eq!(refused.subscribed, 0);
    }

    #[test]
    fn pusher_frames_are_understood() {
        let target = target(Protocol::Pusher);
        let mut times = Vec::new();
        assert_eq!(
            target
                .read(
                    r#"{"event":"pusher_internal:subscription_succeeded","channel":"bench-0","data":"{}"}"#,
                    &mut times
                )
                .subscribed,
            1
        );
        target.read(
            r#"{"event":"tick","channel":"bench-0","data":"{\"t\":9,\"pad\":\"x\"}"}"#,
            &mut times,
        );
        assert_eq!(times, [9]);
        assert!(target
            .read(r#"{"event":"pusher:ping","data":{}}"#, &mut times)
            .reply
            .is_some());
    }

    #[test]
    fn pusher_signature_matches_the_documented_example() {
        // Worked example from the Pusher REST API reference.
        let body = r#"{"name":"foo","channels":["project-3"],"data":"{\"some\":\"data\"}"}"#;
        let query = pusher_signed_query(
            "278d425bdf160c739803",
            "7ad3773142a6692b25b8",
            "/apps/3/events",
            body,
            1_353_088_179,
        );
        assert_eq!(
            query,
            "auth_key=278d425bdf160c739803&auth_timestamp=1353088179&auth_version=1.0\
             &body_md5=ec365a775a4cd0599faeb73354201b6f\
             &auth_signature=da454824c97ba181a32ccc17a72625ba02771f50b50e1e7430e47a1f3f457e6c"
        );
    }
}
