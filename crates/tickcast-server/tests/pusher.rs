//! End-to-end tests of Pusher compatibility: a real server on an ephemeral
//! port, WebSocket clients speaking the Pusher protocol, and HTTP requests
//! signed the way Pusher's server libraries sign them.

use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use md5::{Digest, Md5};
use serde_json::{json, Value};
use sha2::Sha256;
use tickcast_server::{Config, Server};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

const APP_ID: &str = "app-id";
const APP_KEY: &str = "app-key";
const APP_SECRET: &str = "app-secret";

struct TestServer {
    addr: SocketAddr,
    // Dropping the sender shuts the server down.
    _stop: oneshot::Sender<()>,
}

async fn start(args: &[&str]) -> TestServer {
    let mut argv = vec!["tickcast", "--listen", "127.0.0.1:0", "--dev"];
    argv.extend_from_slice(args);
    let server = Server::bind(Config::parse_from(argv))
        .await
        .expect("server binds");
    let addr = server.local_addr().expect("local addr");
    let (stop, stopped) = oneshot::channel::<()>();
    tokio::spawn(server.serve(async move {
        let _ = stopped.await;
    }));
    TestServer { addr, _stop: stop }
}

/// A server that answers for the Pusher application of these tests.
async fn start_pusher() -> TestServer {
    start(&[
        "--pusher-app-id",
        APP_ID,
        "--pusher-app-key",
        APP_KEY,
        "--pusher-app-secret",
        APP_SECRET,
    ])
    .await
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sign(secret: &str, message: &str) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("any key length works");
    mac.update(message.as_bytes());
    hex(&mac.finalize().into_bytes())
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is after epoch")
        .as_secs()
}

/// Next JSON frame from the server, skipping WebSocket control frames.
async fn next_frame(client: &mut Client) -> Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .expect("frame arrives in time")
            .expect("stream is open")
            .expect("frame is readable");
        if let Message::Text(text) = message {
            return serde_json::from_str(text.as_str()).expect("frame is valid JSON");
        }
    }
}

async fn send(client: &mut Client, frame: Value) {
    client
        .send(Message::text(frame.to_string()))
        .await
        .expect("frame is sent");
}

/// Connects the way a Pusher client does and returns the socket id from the
/// server's greeting.
async fn connect(addr: SocketAddr) -> (Client, String) {
    let url = format!("ws://{addr}/app/{APP_KEY}?protocol=7&client=js&version=8.4.0&flash=false");
    let (mut client, _) = connect_async(url).await.expect("websocket connects");
    let greeting = next_frame(&mut client).await;
    assert_eq!(greeting["event"], "pusher:connection_established");
    // The greeting's data is JSON inside a string, as in every Pusher frame.
    let data: Value =
        serde_json::from_str(greeting["data"].as_str().expect("data is a string")).expect("JSON");
    let socket_id = data["socket_id"].as_str().expect("socket id").to_owned();
    assert!(data["activity_timeout"].as_u64().is_some());
    (client, socket_id)
}

/// Subscribes and returns the server's first answer.
async fn subscribe(client: &mut Client, channel: &str, auth: Option<String>) -> Value {
    let mut data = json!({"channel": channel});
    if let Some(auth) = auth {
        data["auth"] = json!(auth);
    }
    send(client, json!({"event": "pusher:subscribe", "data": data})).await;
    next_frame(client).await
}

/// Proves that nothing else is waiting for `client`: the next frame is the
/// answer to a ping sent now.
async fn expect_silence(client: &mut Client) {
    send(client, json!({"event": "pusher:ping", "data": {}})).await;
    assert_eq!(next_frame(client).await["event"], "pusher:pong");
}

/// A request to Pusher's HTTP API, signed like its server libraries do.
struct Request {
    path: String,
    body: String,
    secret: &'static str,
    key: &'static str,
    timestamp: u64,
}

impl Request {
    fn new(path: &str, body: Value) -> Self {
        Self {
            path: path.to_owned(),
            body: body.to_string(),
            secret: APP_SECRET,
            key: APP_KEY,
            timestamp: now(),
        }
    }

    async fn send(&self, addr: SocketAddr) -> reqwest::Response {
        let query = format!(
            "auth_key={}&auth_timestamp={}&auth_version=1.0&body_md5={}",
            self.key,
            self.timestamp,
            hex(&Md5::digest(self.body.as_bytes()))
        );
        let signature = sign(self.secret, &format!("POST\n{}\n{query}", self.path));
        self.send_with(
            addr,
            &format!("{query}&auth_signature={signature}"),
            &self.body,
        )
        .await
    }

    async fn send_with(&self, addr: SocketAddr, query: &str, body: &str) -> reqwest::Response {
        reqwest::Client::new()
            .post(format!("http://{addr}{}?{query}", self.path))
            .header("content-type", "application/json")
            .body(body.to_owned())
            .send()
            .await
            .expect("request completes")
    }
}

/// Publishes one event through the API and checks that it was accepted.
async fn trigger(addr: SocketAddr, channel: &str, name: &str, data: Value) {
    let body = json!({"name": name, "channels": [channel], "data": data.to_string()});
    let response = Request::new(&format!("/apps/{APP_ID}/events"), body)
        .send(addr)
        .await;
    assert_eq!(response.status(), 200);
    assert_eq!(response.text().await.expect("body"), "{}");
}

#[tokio::test]
async fn subscriber_receives_an_event_triggered_through_the_api() {
    let server = start_pusher().await;
    let (mut client, socket_id) = connect(server.addr).await;
    let (instance, conn) = socket_id.split_once('.').expect("two parts");
    assert!(instance.parse::<u64>().is_ok() && conn.parse::<u64>().is_ok());

    let answer = subscribe(&mut client, "news", None).await;
    assert_eq!(
        answer,
        json!({"event": "pusher_internal:subscription_succeeded", "channel": "news", "data": "{}"})
    );

    trigger(server.addr, "news", "headline", json!({"title": "Goal"})).await;
    assert_eq!(
        next_frame(&mut client).await,
        json!({"event": "headline", "channel": "news", "data": "{\"title\":\"Goal\"}"})
    );
}

#[tokio::test]
async fn unsubscribed_client_stops_receiving() {
    let server = start_pusher().await;
    let (mut client, _) = connect(server.addr).await;
    subscribe(&mut client, "news", None).await;
    send(
        &mut client,
        json!({"event": "pusher:unsubscribe", "data": {"channel": "news"}}),
    )
    .await;
    // The protocol does not acknowledge an unsubscribe; a ping after it
    // shows the server has handled it.
    expect_silence(&mut client).await;

    trigger(server.addr, "news", "headline", json!(1)).await;
    expect_silence(&mut client).await;
}

#[tokio::test]
async fn only_a_cache_channel_replays_its_last_event() {
    let server = start_pusher().await;
    trigger(server.addr, "news", "headline", json!("old")).await;
    trigger(server.addr, "cache-odds", "price", json!({"home": 1.85})).await;
    let (mut client, _) = connect(server.addr).await;

    // An ordinary channel starts silent, as on Pusher.
    assert_eq!(
        subscribe(&mut client, "news", None).await["event"],
        "pusher_internal:subscription_succeeded"
    );
    expect_silence(&mut client).await;

    // A cache channel gives the last event, or says it has none.
    subscribe(&mut client, "cache-odds", None).await;
    assert_eq!(
        next_frame(&mut client).await,
        json!({"event": "price", "channel": "cache-odds", "data": "{\"home\":1.85}"})
    );
    subscribe(&mut client, "cache-empty", None).await;
    assert_eq!(
        next_frame(&mut client).await,
        json!({"event": "pusher:cache_miss", "channel": "cache-empty"})
    );
}

#[tokio::test]
async fn private_channel_needs_a_signature_for_this_socket() {
    let server = start_pusher().await;
    let (mut client, socket_id) = connect(server.addr).await;
    let auth = |socket_id: &str, secret: &str| {
        let signature = sign(secret, &format!("{socket_id}:private-chat"));
        Some(format!("{APP_KEY}:{signature}"))
    };

    for refused in [
        None,
        auth(&socket_id, "wrong-secret"),
        auth("1.1", APP_SECRET),
    ] {
        let answer = subscribe(&mut client, "private-chat", refused).await;
        assert_eq!(answer["event"], "pusher:subscription_error");
        assert_eq!(answer["channel"], "private-chat");
        assert_eq!(answer["data"]["type"], "AuthError");
    }
    trigger(server.addr, "private-chat", "message", json!("secret")).await;
    expect_silence(&mut client).await;

    let answer = subscribe(&mut client, "private-chat", auth(&socket_id, APP_SECRET)).await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    trigger(server.addr, "private-chat", "message", json!("hello")).await;
    assert_eq!(next_frame(&mut client).await["data"], "\"hello\"");
}

#[tokio::test]
async fn what_is_not_supported_is_refused_with_a_reason() {
    let server = start_pusher().await;
    let (mut client, _) = connect(server.addr).await;

    for channel in ["presence-room", "private-encrypted-vault"] {
        let answer = subscribe(&mut client, channel, None).await;
        assert_eq!(answer["event"], "pusher:subscription_error");
        assert_eq!(answer["data"]["type"], "UnsupportedChannel");
    }
    let answer = subscribe(&mut client, "no spaces", None).await;
    assert_eq!(answer["data"]["type"], "InvalidChannel");

    send(
        &mut client,
        json!({"event": "client-typing", "channel": "news", "data": {}}),
    )
    .await;
    let answer = next_frame(&mut client).await;
    assert_eq!(answer["event"], "pusher:error");
    assert_eq!(answer["data"]["message"], "client events are not supported");

    // None of that closed the connection.
    expect_silence(&mut client).await;
}

#[tokio::test]
async fn socket_id_keeps_an_event_from_the_connection_that_caused_it() {
    let server = start_pusher().await;
    let (mut sender, sender_socket) = connect(server.addr).await;
    let (mut other, _) = connect(server.addr).await;
    subscribe(&mut sender, "chat", None).await;
    subscribe(&mut other, "chat", None).await;

    let body = json!({
        "name": "message",
        "channel": "chat",
        "data": "\"hi\"",
        "socket_id": sender_socket,
    });
    let response = Request::new(&format!("/apps/{APP_ID}/events"), body)
        .send(server.addr)
        .await;
    assert_eq!(response.status(), 200);

    assert_eq!(next_frame(&mut other).await["event"], "message");
    expect_silence(&mut sender).await;
}

#[tokio::test]
async fn batch_publishes_every_event_or_none() {
    let server = start_pusher().await;
    let (mut client, _) = connect(server.addr).await;
    subscribe(&mut client, "a", None).await;
    subscribe(&mut client, "b", None).await;
    let path = format!("/apps/{APP_ID}/batch_events");

    let rejected = json!({"batch": [
        {"name": "one", "channel": "a", "data": "1"},
        {"name": "two", "channel": "not valid", "data": "2"},
    ]});
    assert_eq!(
        Request::new(&path, rejected)
            .send(server.addr)
            .await
            .status(),
        400
    );
    expect_silence(&mut client).await;

    let accepted = json!({"batch": [
        {"name": "one", "channel": "a", "data": "1"},
        {"name": "two", "channel": "b", "data": "2"},
    ]});
    assert_eq!(
        Request::new(&path, accepted)
            .send(server.addr)
            .await
            .status(),
        200
    );
    assert_eq!(next_frame(&mut client).await["event"], "one");
    assert_eq!(next_frame(&mut client).await["event"], "two");
}

#[tokio::test]
async fn api_accepts_only_correctly_signed_requests() {
    let server = start_pusher().await;
    let path = format!("/apps/{APP_ID}/events");
    let body = json!({"name": "e", "channels": ["news"], "data": "1"});
    let request = || Request::new(&path, body.clone());

    assert_eq!(request().send(server.addr).await.status(), 200);

    // No signature at all.
    assert_eq!(
        request()
            .send_with(server.addr, "", &body.to_string())
            .await
            .status(),
        401
    );

    let wrong_secret = Request {
        secret: "wrong-secret",
        ..request()
    };
    assert_eq!(wrong_secret.send(server.addr).await.status(), 401);

    let wrong_key = Request {
        key: "other-key",
        ..request()
    };
    assert_eq!(wrong_key.send(server.addr).await.status(), 401);

    // A request replayed long after it was signed.
    let stale = Request {
        timestamp: now() - 3600,
        ..request()
    };
    assert_eq!(stale.send(server.addr).await.status(), 401);

    // A body changed after signing.
    let signed = request();
    let query = format!(
        "auth_key={APP_KEY}&auth_timestamp={}&auth_version=1.0&body_md5={}",
        signed.timestamp,
        hex(&Md5::digest(signed.body.as_bytes()))
    );
    let signature = sign(APP_SECRET, &format!("POST\n{path}\n{query}"));
    let tampered = json!({"name": "e", "channels": ["admin"], "data": "1"}).to_string();
    let response = signed
        .send_with(
            server.addr,
            &format!("{query}&auth_signature={signature}"),
            &tampered,
        )
        .await;
    assert_eq!(response.status(), 401);

    // Another application's id.
    let other_app = Request::new("/apps/other/events", body.clone());
    assert_eq!(other_app.send(server.addr).await.status(), 404);
}

#[tokio::test]
async fn api_validates_what_it_is_asked_to_publish() {
    let server = start(&[
        "--pusher-app-id",
        APP_ID,
        "--pusher-app-key",
        APP_KEY,
        "--pusher-app-secret",
        APP_SECRET,
        "--max-payload-bytes",
        "16",
    ])
    .await;
    let post = |body: Value| async move {
        Request::new(&format!("/apps/{APP_ID}/events"), body)
            .send(server.addr)
            .await
            .status()
    };

    assert_eq!(
        post(json!({"name": "e", "channels": ["a"], "data": "1"})).await,
        200
    );
    assert_eq!(
        post(json!({"name": "e", "channels": [], "data": "1"})).await,
        400
    );
    assert_eq!(
        post(json!({"name": "", "channels": ["a"], "data": "1"})).await,
        400
    );
    assert_eq!(
        post(json!({"name": "e", "channels": ["a b"], "data": "1"})).await,
        400
    );
    // Pusher's data is a string; an object is a mistake in the caller.
    assert_eq!(
        post(json!({"name": "e", "channels": ["a"], "data": {"x": 1}})).await,
        400
    );
    let too_large = "x".repeat(17);
    assert_eq!(
        post(json!({"name": "e", "channels": ["a"], "data": too_large})).await,
        413
    );
}

#[tokio::test]
async fn api_refuses_events_that_would_mislead_or_flood_subscribers() {
    let server = start(&[
        "--pusher-app-id",
        APP_ID,
        "--pusher-app-key",
        APP_KEY,
        "--pusher-app-secret",
        APP_SECRET,
        "--max-payload-bytes",
        "64",
    ])
    .await;
    let events = format!("/apps/{APP_ID}/events");
    let post = |path: String, body: Value| async move {
        Request::new(&path, body).send(server.addr).await.status()
    };

    // Names the protocol uses for its own frames.
    for name in ["pusher:error", "pusher_internal:subscription_succeeded"] {
        let body = json!({"name": name, "channels": ["a"], "data": "1"});
        assert_eq!(post(events.clone(), body).await, 400, "{name}");
    }
    // One channel named twice.
    let body = json!({"name": "e", "channels": ["a", "a"], "data": "1"});
    assert_eq!(post(events.clone(), body).await, 400);
    // Data that fits the limit as sent, but not once it is escaped into a
    // frame: every one of these characters takes six bytes there.
    let body = json!({"name": "e", "channels": ["a"], "data": "\u{1}".repeat(40)});
    assert_eq!(post(events.clone(), body).await, 413);
    // A batch entry that fans out by itself.
    let body = json!({"batch": [{"name": "e", "channels": ["a", "b"], "data": "1"}]});
    assert_eq!(
        post(format!("/apps/{APP_ID}/batch_events"), body).await,
        400
    );
}

#[tokio::test]
async fn unsigned_request_is_refused_before_its_body_is_read() {
    let server = start(&[
        "--pusher-app-id",
        APP_ID,
        "--pusher-app-key",
        APP_KEY,
        "--pusher-app-secret",
        APP_SECRET,
        "--max-payload-bytes",
        "16",
    ])
    .await;
    // Too large to be accepted, so the status shows which check ran first.
    let oversized = json!({"name": "e", "channels": ["a"], "data": "x".repeat(4096)});
    let request = Request::new(&format!("/apps/{APP_ID}/events"), oversized.clone());

    let unsigned = request
        .send_with(server.addr, "auth_key=app-key", &oversized.to_string())
        .await;
    assert_eq!(unsigned.status(), 401);
    assert_eq!(request.send(server.addr).await.status(), 413);
}

#[tokio::test]
async fn pusher_clients_have_their_own_connection_limit() {
    let server = start(&[
        "--pusher-app-id",
        APP_ID,
        "--pusher-app-key",
        APP_KEY,
        "--pusher-app-secret",
        APP_SECRET,
        "--pusher-max-connections",
        "1",
    ])
    .await;
    let url = format!("ws://{}/app/{APP_KEY}?protocol=7", server.addr);
    let (first, _) = connect(server.addr).await;

    let (mut second, _) = connect_async(url.as_str())
        .await
        .expect("websocket connects");
    let error = next_frame(&mut second).await;
    assert_eq!(error["event"], "pusher:error");
    assert_eq!(error["data"]["code"], 4100);
    let closed = tokio::time::timeout(Duration::from_secs(5), second.next())
        .await
        .expect("server closes the connection");
    match closed {
        Some(Ok(Message::Close(Some(frame)))) => assert_eq!(u16::from(frame.code), 4100),
        other => panic!("expected a close frame, got {other:?}"),
    }

    // Tickcast's own clients are not counted against it.
    let (mut native, _) = connect_async(format!("ws://{}/v1/ws", server.addr))
        .await
        .expect("websocket connects");
    assert_eq!(next_frame(&mut native).await["op"], "hello");

    // The place comes back when the first client leaves. Each attempt is a
    // real connection, so this waits for the server without sleeping.
    drop(first);
    let reconnected = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let (mut client, _) = connect_async(url.as_str())
                .await
                .expect("websocket connects");
            if next_frame(&mut client).await["event"] == "pusher:connection_established" {
                break;
            }
        }
    })
    .await;
    assert!(reconnected.is_ok(), "the place was never given back");
}

#[tokio::test]
async fn pusher_subscriptions_cannot_use_up_every_channel() {
    let server = start(&[
        "--pusher-app-id",
        APP_ID,
        "--pusher-app-key",
        APP_KEY,
        "--pusher-app-secret",
        APP_SECRET,
        "--max-channels",
        "3",
        "--pusher-max-channels",
        "2",
    ])
    .await;
    let (mut pusher, _) = connect(server.addr).await;
    for channel in ["one", "two"] {
        let answer = subscribe(&mut pusher, channel, None).await;
        assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    }
    let answer = subscribe(&mut pusher, "three", None).await;
    assert_eq!(answer["event"], "pusher:subscription_error");
    assert_eq!(answer["data"]["type"], "LimitError");

    // The room that is left is for Tickcast's own channels.
    let (mut native, _) = connect_async(format!("ws://{}/v1/ws", server.addr))
        .await
        .expect("websocket connects");
    assert_eq!(next_frame(&mut native).await["op"], "hello");
    send(&mut native, json!({"op": "sub", "ch": "odds"})).await;
    assert_eq!(next_frame(&mut native).await["op"], "sub_ok");
}

#[tokio::test]
async fn unknown_application_key_is_told_and_closed_with_4001() {
    let server = start_pusher().await;
    let url = format!("ws://{}/app/some-other-key?protocol=7", server.addr);
    let (mut client, _) = connect_async(url).await.expect("websocket connects");

    let error = next_frame(&mut client).await;
    assert_eq!(error["event"], "pusher:error");
    assert_eq!(error["data"]["code"], 4001);

    let closed = tokio::time::timeout(Duration::from_secs(5), client.next())
        .await
        .expect("server closes the connection");
    match closed {
        Some(Ok(Message::Close(Some(frame)))) => assert_eq!(u16::from(frame.code), 4001),
        other => panic!("expected a close frame, got {other:?}"),
    }
}

#[tokio::test]
async fn pusher_and_tickcast_channels_of_the_same_name_do_not_meet() {
    let server = start_pusher().await;
    let (mut pusher, _) = connect(server.addr).await;
    subscribe(&mut pusher, "news", None).await;
    let (mut native, _) = connect_async(format!("ws://{}/v1/ws", server.addr))
        .await
        .expect("websocket connects");
    assert_eq!(next_frame(&mut native).await["op"], "hello");
    send(&mut native, json!({"op": "sub", "ch": "news"})).await;
    assert_eq!(next_frame(&mut native).await["op"], "sub_ok");

    // Published through Tickcast's API: only the Tickcast client gets it.
    let response = reqwest::Client::new()
        .post(format!("http://{}/v1/publish", server.addr))
        .json(&json!({"channel": "news", "data": 1}))
        .send()
        .await
        .expect("publish completes");
    assert_eq!(response.status(), 200);
    assert_eq!(next_frame(&mut native).await["op"], "msg");
    expect_silence(&mut pusher).await;

    // Published through Pusher's API: only the Pusher client gets it.
    trigger(server.addr, "news", "headline", json!(2)).await;
    assert_eq!(next_frame(&mut pusher).await["event"], "headline");
    send(&mut native, json!({"op": "ping"})).await;
    assert_eq!(next_frame(&mut native).await["op"], "pong");
}

#[tokio::test]
async fn pusher_endpoints_exist_only_when_an_application_is_configured() {
    let server = start(&[]).await;

    let url = format!("ws://{}/app/{APP_KEY}?protocol=7", server.addr);
    assert!(connect_async(url).await.is_err());
    let body = json!({"name": "e", "channels": ["news"], "data": "1"});
    let response = Request::new(&format!("/apps/{APP_ID}/events"), body)
        .send(server.addr)
        .await;
    assert_eq!(response.status(), 404);
}

#[tokio::test]
async fn pusher_settings_go_together() {
    for args in [
        vec!["--pusher-app-id", APP_ID],
        vec![
            "--pusher-app-key",
            APP_KEY,
            "--pusher-app-secret",
            APP_SECRET,
        ],
        vec![
            "--pusher-app-id",
            APP_ID,
            "--pusher-app-key",
            "",
            "--pusher-app-secret",
            APP_SECRET,
        ],
    ] {
        let mut argv = vec!["tickcast", "--listen", "127.0.0.1:0", "--dev"];
        argv.extend_from_slice(&args);
        assert!(
            Server::bind(Config::parse_from(argv)).await.is_err(),
            "{args:?}"
        );
    }
}
