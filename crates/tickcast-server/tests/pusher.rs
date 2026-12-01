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
    start_pusher_with(&[]).await
}

/// The same, with more settings.
async fn start_pusher_with(extra: &[&str]) -> TestServer {
    let mut args = vec![
        "--pusher-app-id",
        APP_ID,
        "--pusher-app-key",
        APP_KEY,
        "--pusher-app-secret",
        APP_SECRET,
    ];
    args.extend_from_slice(extra);
    start(&args).await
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

    for channel in ["presence-cache-room", "private-encrypted-vault"] {
        let answer = subscribe(&mut client, channel, None).await;
        assert_eq!(answer["event"], "pusher:subscription_error");
        assert_eq!(answer["data"]["type"], "UnsupportedChannel");
    }
    let answer = subscribe(&mut client, "no spaces", None).await;
    assert_eq!(answer["data"]["type"], "InvalidChannel");

    // Client events are off unless the server is started with them.
    send(
        &mut client,
        json!({"event": "client-typing", "channel": "private-chat", "data": {}}),
    )
    .await;
    let answer = next_frame(&mut client).await;
    assert_eq!(answer["event"], "pusher:error");
    assert_eq!(
        answer["data"]["message"],
        "client events are not enabled on this server"
    );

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

/// The `auth` a backend gives a client for a private channel.
fn private_auth(socket_id: &str, channel: &str) -> Option<String> {
    let signature = sign(APP_SECRET, &format!("{socket_id}:{channel}"));
    Some(format!("{APP_KEY}:{signature}"))
}

/// Subscribes to a presence channel as `user_id`, with what a backend would
/// sign for it, and returns the server's first answer.
async fn join_presence(
    client: &mut Client,
    socket_id: &str,
    channel: &str,
    user_id: &str,
) -> Value {
    let channel_data =
        json!({"user_id": user_id, "user_info": {"name": format!("user {user_id}")}}).to_string();
    let signature = sign(APP_SECRET, &format!("{socket_id}:{channel}:{channel_data}"));
    let data = json!({
        "channel": channel,
        "auth": format!("{APP_KEY}:{signature}"),
        "channel_data": channel_data,
    });
    send(client, json!({"event": "pusher:subscribe", "data": data})).await;
    next_frame(client).await
}

/// The `data` of a frame, which Pusher sends as JSON inside a string.
fn data_of(frame: &Value) -> Value {
    serde_json::from_str(frame["data"].as_str().expect("data is a string")).expect("data is JSON")
}

/// A `GET` to Pusher's HTTP API, signed like its server libraries do.
async fn get(addr: SocketAddr, path: &str) -> (u16, Value) {
    let query = format!(
        "auth_key={APP_KEY}&auth_timestamp={}&auth_version=1.0",
        now()
    );
    let signature = sign(APP_SECRET, &format!("GET\n{path}\n{query}"));
    let response = reqwest::get(format!(
        "http://{addr}{path}?{query}&auth_signature={signature}"
    ))
    .await
    .expect("request completes");
    let status = response.status().as_u16();
    let body = response.text().await.expect("body");
    (status, serde_json::from_str(&body).expect("body is JSON"))
}

async fn unsubscribe(client: &mut Client, channel: &str) {
    send(
        client,
        json!({"event": "pusher:unsubscribe", "data": {"channel": channel}}),
    )
    .await;
}

#[tokio::test]
async fn presence_channel_lists_its_members_and_tells_them_of_changes() {
    let server = start_pusher().await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    let answer = join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    assert_eq!(answer["channel"], "presence-room");
    assert_eq!(
        data_of(&answer),
        json!({"presence": {"ids": ["1"], "hash": {"1": {"name": "user 1"}}, "count": 1}})
    );

    let (mut bob, bob_socket) = connect(server.addr).await;
    let answer = join_presence(&mut bob, &bob_socket, "presence-room", "2").await;
    let members = data_of(&answer)["presence"].clone();
    assert_eq!(members["count"], 2);
    assert_eq!(members["hash"]["1"], json!({"name": "user 1"}));
    assert_eq!(members["hash"]["2"], json!({"name": "user 2"}));
    let added = next_frame(&mut alice).await;
    assert_eq!(added["event"], "pusher_internal:member_added");
    assert_eq!(added["channel"], "presence-room");
    assert_eq!(
        data_of(&added),
        json!({"user_id": "2", "user_info": {"name": "user 2"}})
    );
    // Bob learns of himself from the list, not from an event.
    expect_silence(&mut bob).await;

    // Bob on a second connection is still one member, and leaving on it
    // leaves him on the channel.
    let (mut bob_again, bob_again_socket) = connect(server.addr).await;
    let answer = join_presence(&mut bob_again, &bob_again_socket, "presence-room", "2").await;
    assert_eq!(data_of(&answer)["presence"]["count"], 2);
    unsubscribe(&mut bob_again, "presence-room").await;
    expect_silence(&mut bob_again).await;
    expect_silence(&mut alice).await;

    // His last connection goes: the others are told.
    drop(bob);
    let removed = next_frame(&mut alice).await;
    assert_eq!(removed["event"], "pusher_internal:member_removed");
    assert_eq!(data_of(&removed), json!({"user_id": "2"}));

    let path = format!("/apps/{APP_ID}/channels/presence-room/users");
    assert_eq!(
        get(server.addr, &path).await,
        (200, json!({"users": [{"id": "1"}]}))
    );
}

#[tokio::test]
async fn presence_subscription_needs_a_signature_that_covers_its_user() {
    let server = start_pusher().await;
    let (mut client, socket_id) = connect(server.addr).await;
    let channel_data = r#"{"user_id":"1"}"#;
    let signed = |message: String| format!("{APP_KEY}:{}", sign(APP_SECRET, &message));
    let for_user_1 = signed(format!("{socket_id}:presence-room:{channel_data}"));

    for (auth, data) in [
        (None, Some(channel_data)),
        // What a private channel takes: it does not name the user.
        (
            Some(signed(format!("{socket_id}:presence-room"))),
            Some(channel_data),
        ),
        // Signed for user 1, presented as user 2.
        (Some(for_user_1.clone()), Some(r#"{"user_id":"2"}"#)),
        (Some(for_user_1), None),
    ] {
        let mut request = json!({"channel": "presence-room"});
        if let Some(auth) = auth {
            request["auth"] = json!(auth);
        }
        if let Some(data) = data {
            request["channel_data"] = json!(data);
        }
        send(
            &mut client,
            json!({"event": "pusher:subscribe", "data": request}),
        )
        .await;
        let answer = next_frame(&mut client).await;
        assert_eq!(answer["event"], "pusher:subscription_error", "{request}");
        assert_eq!(answer["data"]["type"], "AuthError", "{request}");
    }

    // Correctly signed, but not a user.
    let nobody = r#"{"name":"x"}"#;
    let request = json!({
        "channel": "presence-room",
        "auth": signed(format!("{socket_id}:presence-room:{nobody}")),
        "channel_data": nobody,
    });
    send(
        &mut client,
        json!({"event": "pusher:subscribe", "data": request}),
    )
    .await;
    assert_eq!(
        next_frame(&mut client).await["data"]["type"],
        "InvalidChannelData"
    );

    let path = format!("/apps/{APP_ID}/channels/presence-room/users");
    assert_eq!(get(server.addr, &path).await, (200, json!({"users": []})));
}

#[tokio::test]
async fn presence_channel_takes_no_users_beyond_its_limit() {
    let server = start_pusher_with(&["--pusher-max-presence-members", "1"]).await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    let (mut bob, bob_socket) = connect(server.addr).await;
    let answer = join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");

    let answer = join_presence(&mut bob, &bob_socket, "presence-room", "2").await;
    assert_eq!(answer["event"], "pusher:subscription_error");
    assert_eq!(answer["data"]["type"], "LimitError");

    // Alice on another connection is no new member.
    let (mut alice_again, alice_again_socket) = connect(server.addr).await;
    let answer = join_presence(&mut alice_again, &alice_again_socket, "presence-room", "1").await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");

    // Bob was not left subscribed.
    trigger(server.addr, "presence-room", "news", json!(1)).await;
    assert_eq!(next_frame(&mut alice).await["event"], "news");
    expect_silence(&mut bob).await;
}

#[tokio::test]
async fn users_api_answers_for_presence_channels_and_signed_requests_only() {
    let server = start_pusher().await;
    let (status, body) = get(server.addr, &format!("/apps/{APP_ID}/channels/news/users")).await;
    assert_eq!(status, 400, "{body}");

    let unsigned = reqwest::get(format!(
        "http://{}/apps/{APP_ID}/channels/presence-room/users",
        server.addr
    ))
    .await
    .expect("request completes");
    assert_eq!(unsigned.status(), 401);
}

#[tokio::test]
async fn client_events_reach_the_other_subscribers_but_not_the_sender() {
    let server = start_pusher_with(&["--pusher-client-events"]).await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    let (mut bob, bob_socket) = connect(server.addr).await;
    for (client, socket_id) in [(&mut alice, &alice_socket), (&mut bob, &bob_socket)] {
        let answer = subscribe(
            client,
            "private-chat",
            private_auth(socket_id, "private-chat"),
        )
        .await;
        assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    }

    send(
        &mut alice,
        json!({"event": "client-typing", "channel": "private-chat", "data": {"typing": true}}),
    )
    .await;
    assert_eq!(
        next_frame(&mut bob).await,
        json!({"event": "client-typing", "channel": "private-chat", "data": "{\"typing\":true}"})
    );
    expect_silence(&mut alice).await;

    // Larger than any other frame a client sends, as long as Pusher allows.
    let text = "x".repeat(8000);
    send(
        &mut alice,
        json!({"event": "client-note", "channel": "private-chat", "data": text}),
    )
    .await;
    let note = next_frame(&mut bob).await;
    assert_eq!(note["data"], json!(text), "a string is sent on as it is");

    // On a presence channel, the event says who sent it.
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    join_presence(&mut bob, &bob_socket, "presence-room", "2").await;
    assert_eq!(
        next_frame(&mut alice).await["event"],
        "pusher_internal:member_added"
    );
    send(
        &mut bob,
        json!({"event": "client-wave", "channel": "presence-room", "data": {}}),
    )
    .await;
    assert_eq!(
        next_frame(&mut alice).await,
        json!({"event": "client-wave", "channel": "presence-room", "data": "{}", "user_id": "2"})
    );
}

#[tokio::test]
async fn client_events_go_only_where_they_are_allowed() {
    let server = start_pusher_with(&["--pusher-client-events"]).await;
    let (mut client, socket_id) = connect(server.addr).await;
    subscribe(&mut client, "news", None).await;
    let cached = "private-cache-odds";
    let answer = subscribe(&mut client, cached, private_auth(&socket_id, cached)).await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    // A cache channel with no event yet says so.
    assert_eq!(next_frame(&mut client).await["event"], "pusher:cache_miss");

    for (event, refusal) in [
        (
            json!({"event": "client-x", "channel": "news", "data": {}}),
            "client events can only be sent on private and presence channels",
        ),
        (
            json!({"event": "client-x", "channel": "private-elsewhere", "data": {}}),
            "a client event needs a subscription to its channel",
        ),
        (
            json!({"event": "client-x", "channel": cached, "data": {}}),
            "client events are not supported on cache channels",
        ),
        (
            json!({"event": "client-x", "data": {}}),
            "a client event needs a channel",
        ),
    ] {
        send(&mut client, event.clone()).await;
        let answer = next_frame(&mut client).await;
        assert_eq!(answer["event"], "pusher:error", "{event}");
        assert_eq!(answer["data"]["message"], refusal, "{event}");
    }
    expect_silence(&mut client).await;
}

#[tokio::test]
async fn client_events_over_the_rate_are_refused_with_4301() {
    let server =
        start_pusher_with(&["--pusher-client-events", "--pusher-client-event-rate", "2"]).await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    let (mut bob, bob_socket) = connect(server.addr).await;
    for (client, socket_id) in [(&mut alice, &alice_socket), (&mut bob, &bob_socket)] {
        subscribe(
            client,
            "private-chat",
            private_auth(socket_id, "private-chat"),
        )
        .await;
    }

    for n in 0..3 {
        send(
            &mut alice,
            json!({"event": "client-n", "channel": "private-chat", "data": n}),
        )
        .await;
    }
    let refused = next_frame(&mut alice).await;
    assert_eq!(refused["event"], "pusher:error");
    assert_eq!(refused["data"]["code"], 4301);

    assert_eq!(next_frame(&mut bob).await["data"], "0");
    assert_eq!(next_frame(&mut bob).await["data"], "1");
    expect_silence(&mut bob).await;
}

#[tokio::test]
async fn presence_members_see_every_change_even_when_the_server_conflates() {
    let server = start_pusher_with(&["--slow-consumer", "conflate"]).await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    let (mut bob, bob_socket) = connect(server.addr).await;
    join_presence(&mut bob, &bob_socket, "presence-room", "2").await;
    assert_eq!(
        data_of(&next_frame(&mut alice).await)["user_id"],
        "2",
        "Bob's arrival"
    );

    // Ten events published in one request land together; conflation would
    // hand Alice the last alone. On a presence channel, where a skipped
    // frame could be a member event, nothing is skipped.
    let batch: Vec<Value> = (0..10)
        .map(|n| json!({"name": "n", "channel": "presence-room", "data": n.to_string()}))
        .collect();
    let response = Request::new(
        &format!("/apps/{APP_ID}/batch_events"),
        json!({"batch": batch}),
    )
    .send(server.addr)
    .await;
    assert_eq!(response.status(), 200);
    for n in 0..10 {
        assert_eq!(next_frame(&mut alice).await["data"], n.to_string());
    }

    // Other channels are conflated as configured.
    subscribe(&mut alice, "odds", None).await;
    let batch: Vec<Value> = (0..10)
        .map(|n| json!({"name": "n", "channel": "odds", "data": n.to_string()}))
        .collect();
    let response = Request::new(
        &format!("/apps/{APP_ID}/batch_events"),
        json!({"batch": batch}),
    )
    .send(server.addr)
    .await;
    assert_eq!(response.status(), 200);
    let mut last = next_frame(&mut alice).await;
    while last["data"] != "9" {
        last = next_frame(&mut alice).await;
    }
}

#[tokio::test]
async fn joining_presence_channels_too_often_is_refused() {
    let server = start_pusher_with(&["--pusher-presence-join-rate", "2"]).await;
    let (mut client, socket_id) = connect(server.addr).await;
    for _ in 0..2 {
        let answer = join_presence(&mut client, &socket_id, "presence-room", "1").await;
        assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
        unsubscribe(&mut client, "presence-room").await;
    }
    let answer = join_presence(&mut client, &socket_id, "presence-room", "1").await;
    assert_eq!(answer["event"], "pusher:subscription_error");
    assert_eq!(answer["data"]["type"], "LimitError");
}

#[tokio::test]
async fn a_member_list_must_fit_in_the_payload_limit() {
    let server = start_pusher_with(&["--max-payload-bytes", "200"]).await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    let (mut bob, bob_socket) = connect(server.addr).await;
    let answer = join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");

    // With a long id, which the list holds three times, Bob would make it
    // larger than 200 bytes.
    let long_id = "b".repeat(100);
    let answer = join_presence(&mut bob, &bob_socket, "presence-room", &long_id).await;
    assert_eq!(answer["event"], "pusher:subscription_error");
    assert_eq!(answer["data"]["type"], "LimitError");

    // Nobody was told, and Bob was not left subscribed.
    trigger(server.addr, "presence-room", "news", json!(1)).await;
    assert_eq!(next_frame(&mut alice).await["event"], "news");
    expect_silence(&mut bob).await;
}

#[tokio::test]
async fn client_events_are_held_to_the_payload_limit() {
    let server = start_pusher_with(&["--pusher-client-events", "--max-payload-bytes", "100"]).await;
    let (mut client, socket_id) = connect(server.addr).await;
    subscribe(
        &mut client,
        "private-chat",
        private_auth(&socket_id, "private-chat"),
    )
    .await;
    send(
        &mut client,
        json!({"event": "client-x", "channel": "private-chat", "data": "x".repeat(2000)}),
    )
    .await;
    let answer = next_frame(&mut client).await;
    assert_eq!(answer["event"], "pusher:error");
    assert_eq!(
        answer["data"]["message"],
        "a client event's data may be at most --max-payload-bytes"
    );
}

/// A backend's webhook endpoint: checks each request's signature and hands
/// over its body. The first `fail_first` requests are answered with 500.
struct Webhooks {
    url: String,
    bodies: tokio::sync::mpsc::UnboundedReceiver<Value>,
    attempts: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

async fn webhook_receiver(fail_first: usize) -> Webhooks {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};

    type Shared = (
        tokio::sync::mpsc::UnboundedSender<Value>,
        Arc<AtomicUsize>,
        usize,
    );
    async fn receive(
        State((bodies, attempts, fail_first)): State<Shared>,
        headers: HeaderMap,
        body: String,
    ) -> StatusCode {
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_owned()
        };
        assert_eq!(header("x-pusher-key"), APP_KEY);
        assert_eq!(
            header("x-pusher-signature"),
            sign(APP_SECRET, &body),
            "signed like Pusher signs webhooks"
        );
        assert_eq!(header("content-type"), "application/json");
        if attempts.fetch_add(1, Ordering::SeqCst) < fail_first {
            return StatusCode::INTERNAL_SERVER_ERROR;
        }
        let _ = bodies.send(serde_json::from_str(&body).expect("body is JSON"));
        StatusCode::OK
    }

    let (sender, bodies) = tokio::sync::mpsc::unbounded_channel();
    let attempts = Arc::new(AtomicUsize::new(0));
    let router = axum::Router::new()
        .route("/hooks", axum::routing::post(receive))
        .with_state((sender, attempts.clone(), fail_first));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("receiver binds");
    let addr = listener.local_addr().expect("receiver address");
    tokio::spawn(async move { axum::serve(listener, router).await });
    Webhooks {
        url: format!("http://{addr}/hooks"),
        bodies,
        attempts,
    }
}

impl Webhooks {
    /// The next request's body.
    async fn next_body(&mut self) -> Value {
        let body = tokio::time::timeout(Duration::from_secs(5), self.bodies.recv())
            .await
            .expect("a webhook arrives in time")
            .expect("receiver is running");
        assert!(body["time_ms"].as_u64().is_some(), "{body}");
        body
    }

    /// The only event of the next request.
    async fn next_event(&mut self) -> Value {
        let body = self.next_body().await;
        let events = body["events"].as_array().expect("events");
        assert_eq!(events.len(), 1, "one event per request: {body}");
        events[0].clone()
    }
}

/// A Pusher server sending webhooks to `hooks`, with a short delay before
/// `channel_vacated` and `member_removed`.
async fn start_with_webhooks(hooks: &Webhooks, delay_ms: &str, extra: &[&str]) -> TestServer {
    let mut args = vec![
        "--pusher-webhook-url",
        hooks.url.as_str(),
        "--pusher-webhook-delay-ms",
        delay_ms,
    ];
    args.extend_from_slice(extra);
    start_pusher_with(&args).await
}

#[tokio::test]
async fn webhooks_report_a_channel_occupied_and_vacated() {
    let mut hooks = webhook_receiver(0).await;
    let server = start_with_webhooks(&hooks, "200", &[]).await;
    let (mut alice, _) = connect(server.addr).await;
    let (mut bob, _) = connect(server.addr).await;

    subscribe(&mut alice, "news", None).await;
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "channel_occupied", "channel": "news"})
    );
    // A second subscriber, and the first one leaving, change nothing.
    subscribe(&mut bob, "news", None).await;
    unsubscribe(&mut alice, "news").await;
    expect_silence(&mut alice).await;

    unsubscribe(&mut bob, "news").await;
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "channel_vacated", "channel": "news"})
    );
    subscribe(&mut bob, "sports", None).await;
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "channel_occupied", "channel": "sports"}),
        "nothing else was sent in between"
    );
}

#[tokio::test]
async fn a_channel_occupied_again_within_the_delay_sends_no_webhook() {
    let mut hooks = webhook_receiver(0).await;
    let server = start_with_webhooks(&hooks, "500", &[]).await;
    let (mut alice, _) = connect(server.addr).await;
    subscribe(&mut alice, "news", None).await;
    assert_eq!(hooks.next_event().await["name"], "channel_occupied");

    // A page reload: the connection goes, and a new one subscribes again.
    alice.close(None).await.expect("closes");
    let (mut again, _) = connect(server.addr).await;
    subscribe(&mut again, "news", None).await;
    unsubscribe(&mut again, "news").await;

    assert_eq!(
        hooks.next_event().await,
        json!({"name": "channel_vacated", "channel": "news"}),
        "no vacated and occupied for the reload"
    );
    subscribe(&mut again, "sports", None).await;
    assert_eq!(hooks.next_event().await["channel"], "sports");
}

#[tokio::test]
async fn webhooks_report_members_added_and_removed() {
    let mut hooks = webhook_receiver(0).await;
    let events = ["--pusher-webhook-events", "member_added,member_removed"];
    let server = start_with_webhooks(&hooks, "200", &events).await;
    let (mut phone, phone_socket) = connect(server.addr).await;
    let (mut laptop, laptop_socket) = connect(server.addr).await;

    join_presence(&mut phone, &phone_socket, "presence-room", "1").await;
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "member_added", "channel": "presence-room", "user_id": "1"})
    );
    // The same user on a second connection is the same member.
    join_presence(&mut laptop, &laptop_socket, "presence-room", "1").await;
    unsubscribe(&mut phone, "presence-room").await;
    expect_silence(&mut phone).await;

    laptop.close(None).await.expect("closes");
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "member_removed", "channel": "presence-room", "user_id": "1"})
    );
    join_presence(&mut phone, &phone_socket, "presence-room", "2").await;
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "member_added", "channel": "presence-room", "user_id": "2"}),
        "nothing else was sent in between"
    );
}

#[tokio::test]
async fn a_member_back_within_the_delay_sends_no_webhook() {
    let mut hooks = webhook_receiver(0).await;
    let events = ["--pusher-webhook-events", "member_added,member_removed"];
    let server = start_with_webhooks(&hooks, "500", &events).await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    assert_eq!(hooks.next_event().await["name"], "member_added");

    alice.close(None).await.expect("closes");
    let (mut again, again_socket) = connect(server.addr).await;
    join_presence(&mut again, &again_socket, "presence-room", "1").await;
    unsubscribe(&mut again, "presence-room").await;

    assert_eq!(
        hooks.next_event().await,
        json!({"name": "member_removed", "channel": "presence-room", "user_id": "1"}),
        "no removed and added for the reconnection"
    );
}

#[tokio::test]
async fn webhooks_report_client_events_and_cache_misses() {
    let mut hooks = webhook_receiver(0).await;
    let extra = [
        "--pusher-client-events",
        "--pusher-webhook-events",
        "client_event,cache_miss",
    ];
    let server = start_with_webhooks(&hooks, "200", &extra).await;
    let (mut alice, alice_socket) = connect(server.addr).await;
    let (mut bob, bob_socket) = connect(server.addr).await;
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    join_presence(&mut bob, &bob_socket, "presence-room", "2").await;

    send(
        &mut bob,
        json!({"event": "client-wave", "channel": "presence-room", "data": {"x": 1}}),
    )
    .await;
    assert_eq!(
        hooks.next_event().await,
        json!({
            "name": "client_event",
            "channel": "presence-room",
            "event": "client-wave",
            "data": "{\"x\":1}",
            "socket_id": bob_socket,
            "user_id": "2",
        })
    );

    subscribe(&mut alice, "cache-scores", None).await;
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "cache_miss", "channel": "cache-scores"})
    );
    // A crowd meeting the same empty channel at once is one miss.
    subscribe(&mut bob, "cache-scores", None).await;
    send(
        &mut alice,
        json!({"event": "client-wave", "channel": "presence-room", "data": "hi"}),
    )
    .await;
    let next = hooks.next_event().await;
    assert_eq!(next["name"], "client_event", "no second cache_miss: {next}");
    assert_eq!(next["data"], "hi");
}

#[tokio::test]
async fn a_webhook_the_receiver_fails_is_sent_again() {
    let mut hooks = webhook_receiver(1).await;
    let server = start_with_webhooks(&hooks, "200", &[]).await;
    let (mut alice, _) = connect(server.addr).await;
    subscribe(&mut alice, "news", None).await;
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "channel_occupied", "channel": "news"})
    );
    assert_eq!(
        hooks.attempts.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "refused once, then sent again"
    );
}

#[tokio::test]
async fn batch_webhooks_carry_several_events() {
    let mut hooks = webhook_receiver(0).await;
    let extra = [
        "--pusher-webhook-batch",
        "--pusher-webhook-events",
        "channel_vacated",
    ];
    let server = start_with_webhooks(&hooks, "200", &extra).await;
    let (mut alice, _) = connect(server.addr).await;
    for channel in ["a", "b", "c"] {
        subscribe(&mut alice, channel, None).await;
    }
    alice.close(None).await.expect("closes");

    let body = hooks.next_body().await;
    let mut channels: Vec<&str> = body["events"]
        .as_array()
        .expect("events")
        .iter()
        .map(|event| event["channel"].as_str().expect("channel"))
        .collect();
    channels.sort_unstable();
    assert_eq!(channels, ["a", "b", "c"], "one request: {body}");
}

#[tokio::test]
async fn shutdown_sends_the_webhooks_still_waiting_for_their_delay() {
    let mut hooks = webhook_receiver(0).await;
    let server = start_with_webhooks(&hooks, "600000", &[]).await;
    let (mut alice, _) = connect(server.addr).await;
    subscribe(&mut alice, "news", None).await;
    assert_eq!(hooks.next_event().await["name"], "channel_occupied");

    // The client answers the server's close, as clients do.
    tokio::spawn(async move { while let Some(Ok(_)) = alice.next().await {} });
    drop(server);
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "channel_vacated", "channel": "news"})
    );
}

#[test]
fn webhook_settings_are_checked() {
    let config = |extra: &[&str]| {
        let mut argv = vec![
            "tickcast",
            "--dev",
            "--pusher-app-id",
            APP_ID,
            "--pusher-app-key",
            APP_KEY,
            "--pusher-app-secret",
            APP_SECRET,
        ];
        argv.extend_from_slice(extra);
        Config::try_parse_from(argv).map_err(|error| error.to_string())
    };
    let valid =
        |extra: &[&str]| config(extra).and_then(|c| c.validate().map_err(|e| e.to_string()));

    assert!(valid(&["--pusher-webhook-url", "https://app.example.com/hooks"]).is_ok());
    assert!(valid(&["--pusher-webhook-url", "app.example.com/hooks"]).is_err());
    assert!(
        config(&["--pusher-webhook-events", "member_added,channel_occupid"]).is_err(),
        "an unknown event name is refused"
    );
    let cluster = [
        "--pusher-webhook-url",
        "http://app/hooks",
        "--cluster-redis-url",
        "redis://127.0.0.1:1",
    ];
    assert!(valid(&cluster).is_ok(), "the default leaves occupancy out");
    let mut occupancy = cluster.to_vec();
    occupancy.extend(["--pusher-webhook-events", "channel_occupied"]);
    let refused = valid(&occupancy).expect_err("not in a cluster yet");
    assert!(refused.contains("not available in a cluster"), "{refused}");
    let no_app = Config::try_parse_from(["tickcast", "--dev", "--pusher-webhook-url", "http://a/"])
        .expect("parses");
    assert!(no_app.validate().is_err(), "webhooks need the application");
}
