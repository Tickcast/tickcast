//! End-to-end tests: a real server on an ephemeral port, real WebSocket
//! clients and real HTTP publishes.

use std::future::Future;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use jsonwebtoken::{encode, EncodingKey, Header};
use serde_json::json;
use tickcast_protocol::{ErrorCode, ServerFrame};
use tickcast_server::{Config, Server};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{client_async, connect_async, MaybeTlsStream, WebSocketStream};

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

/// Repeats `check` until it returns `true`. Every attempt is a real round
/// trip to the server, so this waits for the server without sleeping.
async fn until<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let repeated = async { while !check().await {} };
    if tokio::time::timeout(Duration::from_secs(30), repeated)
        .await
        .is_err()
    {
        panic!("timed out waiting until {what}");
    }
}

/// Current value of one series on `/metrics`.
async fn metric(http: &reqwest::Client, addr: SocketAddr, name: &str) -> u64 {
    let body = http
        .get(format!("http://{addr}/metrics"))
        .send()
        .await
        .expect("metrics responds")
        .text()
        .await
        .expect("metrics body");
    body.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no metric {name}"))
}

/// Publishes `data` over a kept-alive connection and returns the outcome.
async fn publish_outcome(
    http: &reqwest::Client,
    addr: SocketAddr,
    key: Option<&str>,
    channel: &str,
    data: &serde_json::Value,
) -> serde_json::Value {
    let mut request = http
        .post(format!("http://{addr}/v1/publish"))
        .json(&json!({"channel": channel, "data": data}));
    if let Some(key) = key {
        request = request.bearer_auth(key);
    }
    let response = request.send().await.expect("publish request completes");
    assert_eq!(response.status(), 200);
    response.json().await.expect("json body")
}

/// A payload large enough that a few dozen of them fill the socket buffers
/// of a client that is not reading.
fn bulky() -> serde_json::Value {
    json!("x".repeat(60_000))
}

/// Connects with a small socket receive buffer. A client like this that
/// stops reading blocks the server's writes after a few frames on any
/// machine, however large the kernel's default buffers are.
async fn connect_with_small_buffer(addr: SocketAddr, token: Option<&str>) -> Client {
    let socket = TcpSocket::new_v4().expect("socket opens");
    socket
        .set_recv_buffer_size(32 * 1024)
        .expect("receive buffer is set");
    let stream = socket.connect(addr).await.expect("tcp connects");
    let query = token.map(|t| format!("?token={t}")).unwrap_or_default();
    let (client, _) = client_async(
        format!("ws://{addr}/v1/ws{query}"),
        MaybeTlsStream::Plain(stream),
    )
    .await
    .expect("websocket connects");
    client
}

/// Subscribes a client to `channel` and then never reads from it again.
/// The returned client must be kept alive: dropping it closes the socket.
async fn subscribe_then_stop_reading(
    addr: SocketAddr,
    token: Option<&str>,
    channel: &str,
) -> Client {
    let mut client = connect_with_small_buffer(addr, token).await;
    assert_eq!(next_frame(&mut client).await.op, "hello");
    send(&mut client, json!({"op": "sub", "ch": channel})).await;
    assert_eq!(next_frame(&mut client).await.op, "sub_ok");
    client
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
    assert_eq!(outcome, json!({"seq": 1, "subscribers": 1}));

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
    assert_eq!(outcome["subscribers"], 0);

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

/// Messages published by [`flood`]: about 15 MB, far more than the socket
/// buffers between the server and a client hold.
const FLOOD: u64 = 250;

/// Publishes [`FLOOD`] bulky messages to `channel`. A subscriber that is not
/// reading has the server stuck writing to it well before the last one.
async fn flood(http: &reqwest::Client, addr: SocketAddr, key: Option<&str>, channel: &str) {
    let payload = bulky();
    for _ in 0..FLOOD {
        publish_outcome(http, addr, key, channel, &payload).await;
    }
}

/// Reads until the message with sequence number [`FLOOD`] arrives and
/// returns the sequence numbers received, which must be increasing.
async fn read_to_end_of_flood(client: &mut Client) -> Vec<u64> {
    let mut seen = Vec::new();
    loop {
        let frame = next_frame(client).await;
        assert_eq!(frame.op, "msg");
        let seq = frame.seq.expect("msg has a seq");
        assert!(
            seen.last().is_none_or(|last| *last < seq),
            "{seen:?} then {seq}"
        );
        seen.push(seq);
        if seq == FLOOD {
            return seen;
        }
    }
}

#[tokio::test]
async fn client_that_stops_reading_is_closed_after_the_write_timeout() {
    let server = start(&["--dev", "--write-timeout-secs", "1"]).await;
    let http = reqwest::Client::new();
    let _stalled = subscribe_then_stop_reading(server.addr, None, "odds").await;

    // The socket buffers fill up, the server gets stuck writing to the
    // client, and only the write timeout can end that.
    let payload = bulky();
    until("the stalled client is disconnected", || async {
        publish_outcome(&http, server.addr, None, "odds", &payload).await["subscribers"] == 0
    })
    .await;
    assert_eq!(
        metric(&http, server.addr, "tickcast_write_timeouts_total").await,
        1
    );
}

#[tokio::test]
async fn slow_client_misses_messages_under_the_drop_policy() {
    let server = start(&["--dev", "--channel-buffer", "4"]).await;
    let http = reqwest::Client::new();
    let mut slow = subscribe_then_stop_reading(server.addr, None, "odds").await;
    flood(&http, server.addr, None, "odds").await;

    // It gets what was already on its way, then what the channel still
    // keeps, and stays connected.
    let seen = read_to_end_of_flood(&mut slow).await;
    assert!(
        (seen.len() as u64) < FLOOD,
        "received all {} messages",
        seen.len()
    );
    assert!(metric(&http, server.addr, "tickcast_messages_dropped_total").await > 0);
    send(&mut slow, json!({"op": "ping"})).await;
    assert_eq!(next_frame(&mut slow).await.op, "pong");
}

#[tokio::test]
async fn slow_client_gets_only_the_newest_message_under_the_conflate_policy() {
    let server = start(&["--dev", "--slow-consumer", "conflate"]).await;
    let http = reqwest::Client::new();
    let mut slow = subscribe_then_stop_reading(server.addr, None, "odds").await;
    flood(&http, server.addr, None, "odds").await;

    // Everything written before the server got stuck, then straight to the
    // newest message, although the channel still keeps the ones in between.
    let seen = read_to_end_of_flood(&mut slow).await;
    assert!(
        (seen.len() as u64) < FLOOD,
        "received all {} messages",
        seen.len()
    );
    assert!(metric(&http, server.addr, "tickcast_messages_conflated_total").await > 0);
    assert_eq!(
        metric(&http, server.addr, "tickcast_messages_dropped_total").await,
        0
    );
}

#[tokio::test]
async fn disconnect_policy_closes_a_client_that_fell_behind() {
    let server = start(&[
        "--dev",
        "--channel-buffer",
        "4",
        "--slow-consumer",
        "disconnect",
        // Long enough that only the slow-consumer policy can close it.
        "--write-timeout-secs",
        "600",
    ])
    .await;
    let http = reqwest::Client::new();
    let mut slow = subscribe_then_stop_reading(server.addr, None, "odds").await;
    flood(&http, server.addr, None, "odds").await;

    // Once it reads again the server finds it has lost messages.
    let closed = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            match slow.next().await {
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
    assert_eq!(frame.reason.as_str(), "slow consumer");
    assert_eq!(
        metric(
            &http,
            server.addr,
            "tickcast_slow_consumers_disconnected_total"
        )
        .await,
        1
    );
    assert_eq!(
        metric(&http, server.addr, "tickcast_write_timeouts_total").await,
        0
    );
}

#[tokio::test]
async fn token_expiry_closes_a_client_that_is_not_reading() {
    let server = start(&[
        "--jwt-secret",
        SECRET,
        "--api-key",
        API_KEY,
        "--write-timeout-secs",
        "600",
    ])
    .await;
    let http = reqwest::Client::new();
    // The token must outlive the time it takes to get the server stuck.
    let _stalled = subscribe_then_stop_reading(server.addr, Some(&token(None, 5)), "odds").await;
    flood(&http, server.addr, Some(API_KEY), "odds").await;
    // The server could not hand everything to the socket, so it is stuck
    // writing and not simply waiting in its main loop.
    assert!(metric(&http, server.addr, "tickcast_messages_delivered_total").await < FLOOD);

    until("its connection is closed", || async {
        metric(&http, server.addr, "tickcast_connections").await == 0
    })
    .await;
}

#[tokio::test]
async fn retained_message_expires_after_its_ttl() {
    let server = start(&[
        "--dev",
        "--retain-ttl-secs",
        "1",
        // An unread message is also kept this long, whatever its TTL.
        "--channel-buffer-secs",
        "1",
    ])
    .await;
    let http = reqwest::Client::new();
    publish_outcome(&http, server.addr, None, "match:1", &json!({"home": 1.85})).await;

    let mut client = connect(server.addr, None).await;
    assert_eq!(next_frame(&mut client).await.op, "hello");

    // Subscribes and unsubscribes until `sub_ok` comes without the retained
    // message. That the message is retained before then is covered by
    // `published_message_reaches_subscriber_and_is_retained`; it is not
    // asserted here because a slow machine may get here after the TTL.
    loop {
        send(&mut client, json!({"op": "sub", "ch": "match:1"})).await;
        send(&mut client, json!({"op": "unsub", "ch": "match:1"})).await;
        let sub_ok = next_frame(&mut client).await;
        assert_eq!(sub_ok.op, "sub_ok");
        let after = next_frame(&mut client).await;
        if after.op == "unsub_ok" {
            // Expired. `seq` is 1, or 0 if the channel was already freed.
            break;
        }
        assert_eq!(sub_ok.seq, Some(1));
        assert_eq!((after.op.as_str(), after.seq), ("msg", Some(1)));
        assert_eq!(next_frame(&mut client).await.op, "unsub_ok");
    }

    // With nothing retained and nobody subscribed, the channel is freed.
    until("the idle channel is freed", || async {
        metric(&http, server.addr, "tickcast_channels").await == 0
    })
    .await;
    assert_eq!(
        metric(&http, server.addr, "tickcast_retained_expired_total").await,
        1
    );
}

#[tokio::test]
async fn slow_reader_that_keeps_reading_is_not_disconnected() {
    const FRAMES: u64 = 250;
    let server = start(&["--dev", "--write-timeout-secs", "1"]).await;
    let http = reqwest::Client::new();
    let mut client = connect_with_small_buffer(server.addr, None).await;
    assert_eq!(next_frame(&mut client).await.op, "hello");
    send(&mut client, json!({"op": "sub", "ch": "odds"})).await;
    assert_eq!(next_frame(&mut client).await.op, "sub_ok");

    // 15 MB arrives much faster than the client reads it, and it is more
    // than the socket buffers hold, so most of it waits in the server.
    let payload = bulky();
    let publisher = async {
        for _ in 0..FRAMES {
            let outcome = publish_outcome(&http, server.addr, None, "odds", &payload).await;
            assert_eq!(outcome["subscribers"], 1);
        }
    };
    // The pause is the slow client, not a wait for the server. Reading
    // everything takes several write timeouts, but the client never stops.
    let reader = async {
        for seq in 1..=FRAMES {
            let frame = next_frame(&mut client).await;
            assert_eq!((frame.op.as_str(), frame.seq), ("msg", Some(seq)));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::join!(publisher, reader);

    assert_eq!(
        metric(&http, server.addr, "tickcast_write_timeouts_total").await,
        0
    );
}

#[tokio::test]
async fn ping_flood_from_a_client_that_is_not_reading_is_cut_off() {
    let server = start(&[
        "--dev",
        // Long enough that only the write buffer ceiling can close it.
        "--write-timeout-secs",
        "600",
    ])
    .await;
    let http = reqwest::Client::new();
    let mut flooder = subscribe_then_stop_reading(server.addr, None, "odds").await;

    // The server answers every ping. The answers fill the socket first and
    // then the server's write buffer, up to its ceiling.
    let ping = Message::Ping(vec![0u8; 125].into());
    for _ in 0..64 {
        for _ in 0..1000 {
            flooder.feed(ping.clone()).await.expect("ping is queued");
        }
        flooder.flush().await.expect("pings are sent");
    }

    // A message no longer fits, so the connection is closed, not kept with
    // megabytes of answers waiting.
    publish_outcome(&http, server.addr, None, "odds", &bulky()).await;
    until("the flooding client is disconnected", || async {
        metric(&http, server.addr, "tickcast_connections").await == 0
    })
    .await;
}

#[tokio::test]
async fn connections_beyond_the_limit_are_refused() {
    let server = start(&["--dev", "--max-connections", "2"]).await;
    let url = format!("ws://{}/v1/ws", server.addr);
    let mut first = connect(server.addr, None).await;
    let mut second = connect(server.addr, None).await;
    assert_eq!(next_frame(&mut first).await.op, "hello");
    assert_eq!(next_frame(&mut second).await.op, "hello");

    assert!(
        connect_async(url.as_str()).await.is_err(),
        "third connection"
    );

    // Closed connections give their places back.
    drop(first);
    drop(second);
    until("a place is free again", || async {
        connect_async(url.as_str()).await.is_ok()
    })
    .await;
    let http = reqwest::Client::new();
    assert!(metric(&http, server.addr, "tickcast_connections_rejected_total").await >= 1);
}

#[tokio::test]
async fn http_connection_that_sends_no_request_is_closed() {
    let server = start(&["--dev", "--http-header-timeout-secs", "1"]).await;
    let mut idle = TcpStream::connect(server.addr).await.expect("tcp connects");
    idle.write_all(b"GET /healthz HTTP/1.1\r\n")
        .await
        .expect("partial request is sent");

    let mut response = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), idle.read_to_end(&mut response))
        .await
        .expect("server closes the connection")
        .expect("connection closes cleanly");
    assert!(
        response.is_empty() || response.starts_with(b"HTTP/1.1 408"),
        "unexpected response: {}",
        String::from_utf8_lossy(&response)
    );
}

#[tokio::test]
async fn publish_checks_the_key_before_reading_the_body() {
    let server = start(&[
        "--jwt-secret",
        SECRET,
        "--api-key",
        API_KEY,
        "--max-payload-bytes",
        "16",
    ])
    .await;
    // Too large to be accepted, so the status shows which check ran first.
    let oversized = json!({"channel": "a", "data": "x".repeat(4096)});

    assert_eq!(
        publish(server.addr, Some("wrong"), oversized.clone())
            .await
            .status(),
        401
    );
    assert_eq!(
        publish(server.addr, Some(API_KEY), oversized)
            .await
            .status(),
        413
    );
}

#[tokio::test]
async fn refuses_to_start_with_an_empty_secret() {
    let cases: [&[&str]; 3] = [
        &["--jwt-secret", "", "--api-key", API_KEY],
        &["--jwt-secret", SECRET, "--api-key", ""],
        // Development mode does not make an empty secret acceptable either.
        &["--dev", "--jwt-secret", ""],
    ];
    for args in cases {
        let mut argv = vec!["tickcast", "--listen", "127.0.0.1:0"];
        argv.extend_from_slice(args);
        assert!(
            Server::bind(Config::parse_from(argv)).await.is_err(),
            "{args:?}"
        );
    }
}

/// Connects, subscribes to `channel` and returns the client with the
/// `sub_ok` it got. `resume` is the `(since, epoch)` to ask to resume from.
async fn subscribed(
    addr: SocketAddr,
    channel: &str,
    resume: Option<(u64, u64)>,
) -> (Client, ServerFrame) {
    let mut client = connect(addr, None).await;
    assert_eq!(next_frame(&mut client).await.op, "hello");
    let mut sub = json!({"op": "sub", "ch": channel});
    if let Some((since, epoch)) = resume {
        sub["since"] = json!(since);
        sub["epoch"] = json!(epoch);
    }
    send(&mut client, sub).await;
    let sub_ok = next_frame(&mut client).await;
    assert_eq!(sub_ok.op, "sub_ok");
    (client, sub_ok)
}

/// Proves that nothing else is waiting for `client`.
async fn expect_nothing_more(client: &mut Client) {
    send(client, json!({"op": "ping"})).await;
    assert_eq!(next_frame(client).await.op, "pong");
}

#[tokio::test]
async fn reconnecting_client_gets_exactly_what_it_missed() {
    let server = start(&["--dev"]).await;
    let http = reqwest::Client::new();
    // Someone else stays subscribed, so the channel keeps its messages.
    let (_watcher, _) = subscribed(server.addr, "odds", None).await;
    let (mut client, sub_ok) = subscribed(server.addr, "odds", None).await;
    let epoch = sub_ok.epoch.expect("sub_ok carries the epoch");
    assert_eq!(sub_ok.recovered, None, "nothing was asked for");

    publish_outcome(&http, server.addr, None, "odds", &json!(1)).await;
    assert_eq!(next_frame(&mut client).await.seq, Some(1));
    drop(client);
    publish_outcome(&http, server.addr, None, "odds", &json!(2)).await;
    publish_outcome(&http, server.addr, None, "odds", &json!(3)).await;

    let (mut back, sub_ok) = subscribed(server.addr, "odds", Some((1, epoch))).await;
    assert_eq!(
        (sub_ok.seq, sub_ok.epoch, sub_ok.recovered),
        (Some(3), Some(epoch), Some(true))
    );
    for seq in [2, 3] {
        let frame = next_frame(&mut back).await;
        assert_eq!((frame.op.as_str(), frame.seq), ("msg", Some(seq)));
        assert_eq!(frame.data.expect("payload").get(), seq.to_string());
    }
    publish_outcome(&http, server.addr, None, "odds", &json!(4)).await;
    assert_eq!(next_frame(&mut back).await.seq, Some(4));
}

#[tokio::test]
async fn resuming_with_nothing_missed_sends_nothing_again() {
    let server = start(&["--dev"]).await;
    let http = reqwest::Client::new();
    let (mut watcher, sub_ok) = subscribed(server.addr, "odds", None).await;
    let epoch = sub_ok.epoch.expect("epoch");
    publish_outcome(&http, server.addr, None, "odds", &json!(1)).await;
    assert_eq!(next_frame(&mut watcher).await.seq, Some(1));

    let (mut back, sub_ok) = subscribed(server.addr, "odds", Some((1, epoch))).await;
    assert_eq!((sub_ok.seq, sub_ok.recovered), (Some(1), Some(true)));
    // Not even the last value: the client says it has it.
    expect_nothing_more(&mut back).await;
}

#[tokio::test]
async fn recovery_is_refused_when_the_channel_cannot_fill_the_gap() {
    let server = start(&["--dev", "--channel-buffer", "2"]).await;
    let http = reqwest::Client::new();
    let (_watcher, sub_ok) = subscribed(server.addr, "odds", None).await;
    let epoch = sub_ok.epoch.expect("epoch");
    for n in 1..=5 {
        publish_outcome(&http, server.addr, None, "odds", &json!(n)).await;
    }

    // Stopped at 1 with only 4 and 5 kept; an epoch from another run of the
    // channel; a place the channel has not reached.
    for resume in [(1, epoch), (4, epoch + 1), (9, epoch)] {
        let (mut back, sub_ok) = subscribed(server.addr, "odds", Some(resume)).await;
        assert_eq!(
            (sub_ok.seq, sub_ok.recovered),
            (Some(5), Some(false)),
            "{resume:?}"
        );
        // It starts like a new subscriber, with the last value.
        assert_eq!(next_frame(&mut back).await.seq, Some(5));
        expect_nothing_more(&mut back).await;
    }

    // `since` without the epoch it belongs to asks for nothing.
    let mut client = connect(server.addr, None).await;
    next_frame(&mut client).await;
    send(&mut client, json!({"op": "sub", "ch": "odds", "since": 4})).await;
    assert_eq!(next_frame(&mut client).await.recovered, None);
}

#[tokio::test]
async fn only_subscriber_of_a_channel_recovers_if_idle_channels_are_buffered() {
    for (args, recovers) in [
        // The buffer is large so that what is published while the server
        // has yet to notice the client leaving cannot push anything out.
        (vec!["--dev", "--channel-buffer", "100000"], false),
        (
            vec![
                "--dev",
                "--channel-buffer",
                "100000",
                "--buffer-idle-channels",
            ],
            true,
        ),
    ] {
        let server = start(&args).await;
        let http = reqwest::Client::new();
        let (mut only, sub_ok) = subscribed(server.addr, "odds", None).await;
        let epoch = sub_ok.epoch.expect("epoch");
        publish_outcome(&http, server.addr, None, "odds", &json!(1)).await;
        assert_eq!(next_frame(&mut only).await.seq, Some(1));
        drop(only);
        // Published while nobody is subscribed. The first of them is only
        // certain to find nobody once the server has seen the client go.
        until("the server notices the client left", || async {
            publish_outcome(&http, server.addr, None, "odds", &json!("x")).await["subscribers"] == 0
        })
        .await;
        let head = publish_outcome(&http, server.addr, None, "odds", &json!("y")).await["seq"]
            .as_u64()
            .expect("seq");

        let (mut back, sub_ok) = subscribed(server.addr, "odds", Some((1, epoch))).await;
        assert_eq!(sub_ok.recovered, Some(recovers), "{args:?}");
        if recovers {
            for seq in 2..=head {
                assert_eq!(next_frame(&mut back).await.seq, Some(seq));
            }
        } else {
            assert_eq!(next_frame(&mut back).await.seq, Some(head));
        }
        expect_nothing_more(&mut back).await;
    }
}
