//! End-to-end tests: a real server on an ephemeral port, real WebSocket
//! clients and real HTTP publishes.

use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use jsonwebtoken::{encode, EncodingKey, Header};
use serde_json::json;
use tickcast_protocol::{ErrorCode, ServerFrame};
use tickcast_server::{Config, Server};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

const SECRET: &str = "test-secret";
const API_KEY: &str = "test-key";

struct TestServer {
    addr: SocketAddr,
    // Dropping the sender shuts the server down.
    _stop: oneshot::Sender<()>,
}

async fn start(args: &[&str]) -> TestServer {
    let mut argv = vec!["tickcast", "--listen", "127.0.0.1:0"];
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

async fn connect(addr: SocketAddr, token: Option<&str>) -> Client {
    let query = token.map(|t| format!("?token={t}")).unwrap_or_default();
    let (client, _) = connect_async(format!("ws://{addr}/v1/ws{query}"))
        .await
        .expect("websocket connects");
    client
}

/// Next JSON frame from the server, skipping WebSocket control frames.
async fn next_frame(client: &mut Client) -> ServerFrame {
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

async fn send(client: &mut Client, frame: serde_json::Value) {
    client
        .send(Message::text(frame.to_string()))
        .await
        .expect("frame is sent");
}

async fn publish(
    addr: SocketAddr,
    key: Option<&str>,
    body: serde_json::Value,
) -> reqwest::Response {
    let mut request = reqwest::Client::new()
        .post(format!("http://{addr}/v1/publish"))
        .json(&body);
    if let Some(key) = key {
        request = request.bearer_auth(key);
    }
    request.send().await.expect("publish request completes")
}

fn token(channels: Option<&[&str]>, ttl_secs: i64) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is after epoch")
        .as_secs() as i64;
    let mut claims = json!({ "sub": "user-1", "exp": now + ttl_secs });
    if let Some(channels) = channels {
        claims["channels"] = json!(channels);
    }
    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .expect("token encodes")
}

#[tokio::test]
async fn published_message_reaches_subscriber_and_is_retained() {
    let server = start(&["--dev"]).await;

    let mut first = connect(server.addr, None).await;
    assert_eq!(next_frame(&mut first).await.op, "hello");
    send(&mut first, json!({"op": "sub", "ch": "match:1", "id": 1})).await;
    let sub_ok = next_frame(&mut first).await;
    assert_eq!(
        (sub_ok.op.as_str(), sub_ok.id, sub_ok.seq),
        ("sub_ok", Some(1), Some(0))
    );

    let response = publish(
        server.addr,
        None,
        json!({"channel": "match:1", "data": {"home": 1.85}}),
    )
    .await;
    assert_eq!(response.status(), 200);
    let outcome: serde_json::Value = response.json().await.expect("json body");
    assert_eq!(outcome, json!({"seq": 1, "delivered": 1, "dropped": 0}));

    let msg = next_frame(&mut first).await;
    assert_eq!((msg.op.as_str(), msg.seq), ("msg", Some(1)));
    assert_eq!(msg.ch.as_deref(), Some("match:1"));
    assert_eq!(msg.data.expect("payload").get(), r#"{"home":1.85}"#);

    // A late subscriber immediately gets the last value.
    let mut late = connect(server.addr, None).await;
    assert_eq!(next_frame(&mut late).await.op, "hello");
    send(&mut late, json!({"op": "sub", "ch": "match:1"})).await;
    assert_eq!(next_frame(&mut late).await.seq, Some(1));
    let retained = next_frame(&mut late).await;
    assert_eq!((retained.op.as_str(), retained.seq), ("msg", Some(1)));
}

#[tokio::test]
async fn unsubscribed_client_stops_receiving() {
    let server = start(&["--dev"]).await;
    let mut client = connect(server.addr, None).await;
    next_frame(&mut client).await;
    send(&mut client, json!({"op": "sub", "ch": "a"})).await;
    next_frame(&mut client).await;
    send(&mut client, json!({"op": "unsub", "ch": "a"})).await;
    assert_eq!(next_frame(&mut client).await.op, "unsub_ok");

    let response = publish(server.addr, None, json!({"channel": "a", "data": 1})).await;
    let outcome: serde_json::Value = response.json().await.expect("json body");
    assert_eq!(outcome["delivered"], 0);

    send(&mut client, json!({"op": "ping"})).await;
    assert_eq!(next_frame(&mut client).await.op, "pong");
}

#[tokio::test]
async fn connection_requires_a_valid_token() {
    let server = start(&["--jwt-secret", SECRET, "--api-key", API_KEY]).await;
    let url = format!("ws://{}/v1/ws", server.addr);

    assert!(connect_async(url.as_str()).await.is_err(), "no token");
    assert!(
        connect_async(format!("{url}?token=garbage")).await.is_err(),
        "malformed token"
    );
    assert!(
        connect_async(format!("{url}?token={}", token(None, -3600)))
            .await
            .is_err(),
        "expired token"
    );

    let mut client = connect(server.addr, Some(&token(None, 3600))).await;
    assert_eq!(next_frame(&mut client).await.op, "hello");
}

#[tokio::test]
async fn connection_is_closed_when_its_token_expires() {
    let server = start(&["--jwt-secret", SECRET, "--api-key", API_KEY]).await;
    let mut client = connect(server.addr, Some(&token(None, 2))).await;
    assert_eq!(next_frame(&mut client).await.op, "hello");

    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match client.next().await {
                Some(Ok(Message::Close(frame))) => break frame,
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break None,
            }
        }
    })
    .await
    .expect("server closes the connection");
    let frame = closed.expect("close frame carries a reason");
    assert_eq!(u16::from(frame.code), 1008);
    assert_eq!(frame.reason.as_str(), "token expired");
}

#[tokio::test]
async fn token_limits_which_channels_can_be_subscribed() {
    let server = start(&["--jwt-secret", SECRET, "--api-key", API_KEY]).await;
    let mut client = connect(server.addr, Some(&token(Some(&["match:*"]), 3600))).await;
    next_frame(&mut client).await;

    send(&mut client, json!({"op": "sub", "ch": "match:7"})).await;
    assert_eq!(next_frame(&mut client).await.op, "sub_ok");

    send(&mut client, json!({"op": "sub", "ch": "admin", "id": 9})).await;
    let denied = next_frame(&mut client).await;
    assert_eq!(denied.op, "err");
    assert_eq!(denied.code, Some(ErrorCode::Forbidden));
    assert_eq!(denied.id, Some(9));

    send(&mut client, json!({"op": "sub", "ch": "bad channel"})).await;
    assert_eq!(
        next_frame(&mut client).await.code,
        Some(ErrorCode::InvalidChannel)
    );
}

#[tokio::test]
async fn publish_api_enforces_key_and_validates_input() {
    let server = start(&["--jwt-secret", SECRET, "--api-key", API_KEY]).await;
    let body = json!({"channel": "a", "data": 1});

    assert_eq!(publish(server.addr, None, body.clone()).await.status(), 401);
    assert_eq!(
        publish(server.addr, Some("wrong"), body.clone())
            .await
            .status(),
        401
    );
    assert_eq!(
        publish(server.addr, Some(API_KEY), body).await.status(),
        200
    );
    assert_eq!(
        publish(
            server.addr,
            Some(API_KEY),
            json!({"channel": "no spaces", "data": 1})
        )
        .await
        .status(),
        400
    );
    assert_eq!(
        publish(server.addr, Some(API_KEY), json!({"channel": "a"}))
            .await
            .status(),
        400
    );
}

#[tokio::test]
async fn subscription_limit_is_per_connection() {
    let server = start(&["--dev", "--max-subscriptions", "1"]).await;
    let mut client = connect(server.addr, None).await;
    next_frame(&mut client).await;

    send(&mut client, json!({"op": "sub", "ch": "a"})).await;
    assert_eq!(next_frame(&mut client).await.op, "sub_ok");
    send(&mut client, json!({"op": "sub", "ch": "b"})).await;
    assert_eq!(
        next_frame(&mut client).await.code,
        Some(ErrorCode::LimitExceeded)
    );
}

#[tokio::test]
async fn metrics_and_health_endpoints_respond() {
    let server = start(&["--dev"]).await;
    let health = reqwest::get(format!("http://{}/healthz", server.addr))
        .await
        .expect("healthz responds");
    assert_eq!(health.text().await.expect("body"), "ok");

    let metrics = reqwest::get(format!("http://{}/metrics", server.addr))
        .await
        .expect("metrics responds")
        .text()
        .await
        .expect("body");
    assert!(metrics.contains("tickcast_connections 0"));
    assert!(metrics.contains("# TYPE tickcast_messages_published_total counter"));
}

#[tokio::test]
async fn refuses_to_start_without_secrets_unless_dev() {
    let config = Config::parse_from(["tickcast", "--listen", "127.0.0.1:0"]);
    assert!(Server::bind(config).await.is_err());
}
