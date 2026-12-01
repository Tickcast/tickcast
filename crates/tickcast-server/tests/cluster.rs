//! Several servers sharing their channels through Redis. These tests need a
//! Redis and run only when TICKCAST_TEST_REDIS names one, for example
//! redis://127.0.0.1:6379. Each test uses its own key prefix, so they can run
//! in parallel against one Redis.

use std::collections::hash_map::RandomState;
use std::hash::BuildHasher;
use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tickcast_protocol::ServerFrame;
use tickcast_server::{Config, Server};
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// The test Redis, or `None` to skip.
fn redis_url() -> Option<String> {
    std::env::var("TICKCAST_TEST_REDIS").ok()
}

/// A key prefix no other test uses.
fn fresh_prefix() -> String {
    let n = RandomState::new().hash_one(std::process::id());
    format!("test-{n:x}:")
}

struct TestServer {
    addr: SocketAddr,
    // Dropping the sender shuts the server down.
    _stop: oneshot::Sender<()>,
}

async fn start(prefix: &str, extra: &[&str]) -> TestServer {
    let url = redis_url().expect("TICKCAST_TEST_REDIS is set");
    let mut argv = vec![
        "tickcast",
        "--listen",
        "127.0.0.1:0",
        "--dev",
        "--cluster-redis-url",
        &url,
        "--cluster-prefix",
        prefix,
    ];
    argv.extend_from_slice(extra);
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

async fn next_frame(client: &mut Client) -> ServerFrame {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(10), client.next())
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

/// Connects, subscribes to `channel`, and returns the client and its `sub_ok`.
async fn subscribed(
    addr: SocketAddr,
    channel: &str,
    resume: Option<(u64, u64)>,
) -> (Client, ServerFrame) {
    let (mut client, _) = connect_async(format!("ws://{addr}/v1/ws"))
        .await
        .expect("websocket connects");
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

async fn publish(addr: SocketAddr, channel: &str, data: Value) -> Value {
    let response = reqwest::Client::new()
        .post(format!("http://{addr}/v1/publish"))
        .json(&json!({"channel": channel, "data": data}))
        .send()
        .await
        .expect("publish completes");
    assert_eq!(response.status(), 200);
    response.json().await.expect("json body")
}

/// The next `msg`, as (seq, data).
async fn next_msg(client: &mut Client) -> (u64, String) {
    let frame = next_frame(client).await;
    assert_eq!(frame.op, "msg", "{frame:?}");
    (
        frame.seq.expect("seq"),
        frame.data.expect("data").get().to_owned(),
    )
}

async fn expect_nothing_more(client: &mut Client) {
    send(client, json!({"op": "ping"})).await;
    assert_eq!(next_frame(client).await.op, "pong");
}

#[tokio::test]
async fn a_message_published_to_one_server_reaches_the_clients_of_every_server() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let (a, b) = (start(&prefix, &[]).await, start(&prefix, &[]).await);
    let (mut on_a, _) = subscribed(a.addr, "odds", None).await;
    let (mut on_b, _) = subscribed(b.addr, "odds", None).await;

    // Published alternately to both: one numbering, one order, everywhere.
    publish(a.addr, "odds", json!("first")).await;
    publish(b.addr, "odds", json!("second")).await;
    let outcome = publish(a.addr, "odds", json!("third")).await;
    assert_eq!(outcome["seq"], 3);

    for client in [&mut on_a, &mut on_b] {
        assert_eq!(next_msg(client).await, (1, r#""first""#.to_owned()));
        assert_eq!(next_msg(client).await, (2, r#""second""#.to_owned()));
        assert_eq!(next_msg(client).await, (3, r#""third""#.to_owned()));
    }

    // Both servers now report the same epoch and position.
    let (_, from_a) = subscribed(a.addr, "odds", None).await;
    let (_, from_b) = subscribed(b.addr, "odds", None).await;
    assert_eq!((from_a.epoch, from_a.seq), (from_b.epoch, from_b.seq));
    assert_eq!(from_a.seq, Some(3));
    assert_ne!(from_a.epoch, Some(0));
}

#[tokio::test]
async fn a_client_that_moves_to_another_server_recovers_what_it_missed() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let (a, b) = (start(&prefix, &[]).await, start(&prefix, &[]).await);
    // Someone else is on server b, so b keeps the channel's recent messages.
    let (mut watcher, _) = subscribed(b.addr, "odds", None).await;
    let (mut client, _) = subscribed(a.addr, "odds", None).await;
    publish(a.addr, "odds", json!(1)).await;
    assert_eq!(next_msg(&mut client).await.0, 1);
    let (_, sub_ok) = subscribed(a.addr, "odds", None).await;
    let epoch = sub_ok.epoch.expect("epoch");

    // Server a goes away with the client's connection.
    drop(client);
    drop(a);
    publish(b.addr, "odds", json!(2)).await;
    publish(b.addr, "odds", json!(3)).await;
    // Server b has all three once its own subscriber has them.
    for seq in 1..=3 {
        assert_eq!(next_msg(&mut watcher).await.0, seq);
    }

    let (mut moved, sub_ok) = subscribed(b.addr, "odds", Some((1, epoch))).await;
    assert_eq!((sub_ok.recovered, sub_ok.epoch), (Some(true), Some(epoch)));
    assert_eq!(next_msg(&mut moved).await, (2, "2".to_owned()));
    assert_eq!(next_msg(&mut moved).await, (3, "3".to_owned()));
    expect_nothing_more(&mut moved).await;
}

#[tokio::test]
async fn a_server_that_starts_late_has_every_channels_last_value() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let first = start(&prefix, &[]).await;
    let (mut watcher, _) = subscribed(first.addr, "odds", None).await;
    publish(first.addr, "odds", json!({"home": 1.85})).await;
    publish(first.addr, "odds", json!({"home": 1.9})).await;
    for seq in [1, 2] {
        assert_eq!(next_msg(&mut watcher).await.0, seq);
    }
    let (_, on_first) = subscribed(first.addr, "odds", None).await;

    let late = start(&prefix, &[]).await;
    let (mut client, sub_ok) = subscribed(late.addr, "odds", None).await;

    assert_eq!((sub_ok.epoch, sub_ok.seq), (on_first.epoch, Some(2)));
    assert_eq!(
        next_msg(&mut client).await,
        (2, r#"{"home":1.9}"#.to_owned())
    );
}

#[tokio::test]
async fn numbering_carries_on_when_redis_loses_a_channels_state() {
    let Some(url) = redis_url() else {
        return;
    };
    let prefix = fresh_prefix();
    let server = start(&prefix, &[]).await;
    let (mut client, _) = subscribed(server.addr, "odds", None).await;
    publish(server.addr, "odds", json!(1)).await;
    publish(server.addr, "odds", json!(2)).await;
    assert_eq!(next_msg(&mut client).await.0, 1);
    assert_eq!(next_msg(&mut client).await.0, 2);
    let (_, before) = subscribed(server.addr, "odds", None).await;

    // As after a Redis restart without persistence.
    let redis = redis::Client::open(url).expect("redis url");
    let mut connection = redis
        .get_multiplexed_async_connection()
        .await
        .expect("redis connects");
    let removed: u64 = redis::cmd("DEL")
        .arg(format!("{prefix}c:odds"))
        .query_async(&mut connection)
        .await
        .expect("DEL");
    assert_eq!(removed, 1);

    publish(server.addr, "odds", json!(3)).await;
    assert_eq!(next_msg(&mut client).await, (3, "3".to_owned()));
    let (_, after) = subscribed(server.addr, "odds", None).await;
    assert_eq!((after.epoch, after.seq), (before.epoch, Some(3)));
}

#[tokio::test]
async fn a_pusher_event_reaches_every_server_and_skips_the_sender_on_its_own() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let pusher = [
        "--pusher-app-id",
        "app-id",
        "--pusher-app-key",
        "app-key",
        "--pusher-app-secret",
        "app-secret",
    ];
    let (a, b) = (start(&prefix, &pusher).await, start(&prefix, &pusher).await);
    let connect_pusher = |addr: SocketAddr| async move {
        let (mut client, _) = connect_async(format!("ws://{addr}/app/app-key?protocol=7"))
            .await
            .expect("websocket connects");
        let greeting: Value = loop {
            if let Some(Ok(Message::Text(text))) = client.next().await {
                break serde_json::from_str(text.as_str()).expect("json");
            }
        };
        let data: Value =
            serde_json::from_str(greeting["data"].as_str().expect("data")).expect("json");
        let socket_id = data["socket_id"].as_str().expect("socket id").to_owned();
        client
            .send(Message::text(
                json!({"event": "pusher:subscribe", "data": {"channel": "chat"}}).to_string(),
            ))
            .await
            .expect("subscribe is sent");
        (client, socket_id)
    };
    let (mut sender, sender_socket) = connect_pusher(a.addr).await;
    let (mut beside, _) = connect_pusher(a.addr).await;
    let (mut other, _) = connect_pusher(b.addr).await;
    for client in [&mut sender, &mut beside, &mut other] {
        let answer = next_json(client).await;
        assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    }

    // Triggered through server b's API on behalf of the client on server a.
    let body =
        json!({"name": "message", "channel": "chat", "data": "\"hi\"", "socket_id": sender_socket});
    assert_eq!(pusher_trigger(b.addr, &body).await, 200);

    assert_eq!(next_json(&mut other).await["event"], "message");
    // Server a has applied it, since another client of its got it...
    assert_eq!(next_json(&mut beside).await["event"], "message");
    // ...and kept it from the client it names.
    client_ping(&mut sender).await;
}

async fn next_json(client: &mut Client) -> Value {
    loop {
        let message = tokio::time::timeout(Duration::from_secs(10), client.next())
            .await
            .expect("frame arrives in time")
            .expect("stream is open")
            .expect("frame is readable");
        if let Message::Text(text) = message {
            return serde_json::from_str(text.as_str()).expect("json");
        }
    }
}

/// Proves that nothing else is waiting for a Pusher client.
async fn client_ping(client: &mut Client) {
    client
        .send(Message::text(
            json!({"event": "pusher:ping", "data": {}}).to_string(),
        ))
        .await
        .expect("ping is sent");
    assert_eq!(next_json(client).await["event"], "pusher:pong");
}

/// Sends a signed request to Pusher's events API; returns the status.
async fn pusher_trigger(addr: SocketAddr, body: &Value) -> u16 {
    use hmac::{Hmac, Mac};
    use md5::{Digest, Md5};
    use sha2::Sha256;
    let hex = |bytes: &[u8]| {
        bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let body = body.to_string();
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_secs();
    let path = "/apps/app-id/events";
    let query = format!(
        "auth_key=app-key&auth_timestamp={timestamp}&auth_version=1.0&body_md5={}",
        hex(&Md5::digest(body.as_bytes()))
    );
    let mut mac = Hmac::<Sha256>::new_from_slice(b"app-secret").expect("any key length");
    mac.update(format!("POST\n{path}\n{query}").as_bytes());
    let signature = hex(&mac.finalize().into_bytes());
    reqwest::Client::new()
        .post(format!(
            "http://{addr}{path}?{query}&auth_signature={signature}"
        ))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .expect("request completes")
        .status()
        .as_u16()
}

#[tokio::test]
async fn a_server_that_cannot_reach_its_cluster_does_not_start() {
    let config = Config::parse_from([
        "tickcast",
        "--listen",
        "127.0.0.1:0",
        "--dev",
        "--cluster-redis-url",
        "redis://127.0.0.1:1",
    ]);
    let server = Server::bind(config).await.expect("binds");
    let served = tokio::time::timeout(
        Duration::from_secs(10),
        server.serve(std::future::pending()),
    )
    .await
    .expect("gives up in time");
    assert!(served.is_err());
}

#[tokio::test]
async fn a_cluster_does_not_take_raw_redis_messages() {
    let config = Config::parse_from([
        "tickcast",
        "--listen",
        "127.0.0.1:0",
        "--dev",
        "--cluster-redis-url",
        "redis://127.0.0.1:6379",
        "--redis-url",
        "redis://127.0.0.1:6379",
    ]);
    assert!(Server::bind(config).await.is_err());
}

#[tokio::test]
async fn a_client_whose_channel_is_renumbered_is_asked_to_reconnect() {
    let Some(url) = redis_url() else {
        return;
    };
    let prefix = fresh_prefix();
    // Without retention, a server keeps no channel nobody watches on it, so
    // server a has nothing to carry the numbering on from below.
    let (a, b) = (
        start(&prefix, &["--no-retain"]).await,
        start(&prefix, &["--no-retain"]).await,
    );
    let (mut client, _) = subscribed(b.addr, "odds", None).await;
    publish(a.addr, "odds", json!(1)).await;
    assert_eq!(next_msg(&mut client).await.0, 1);

    let redis = redis::Client::open(url).expect("redis url");
    let mut connection = redis
        .get_multiplexed_async_connection()
        .await
        .expect("redis connects");
    let _: u64 = redis::cmd("DEL")
        .arg(format!("{prefix}c:odds"))
        .query_async(&mut connection)
        .await
        .expect("DEL");
    publish(a.addr, "odds", json!(2)).await;

    let closed = tokio::time::timeout(Duration::from_secs(10), async {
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
    assert_eq!(u16::from(closed.expect("close frame").code), 1012);

    // Subscribed again, it follows the new numbering.
    let (mut again, _) = subscribed(b.addr, "odds", None).await;
    publish(a.addr, "odds", json!(3)).await;
    assert_eq!(next_msg(&mut again).await, (2, "3".to_owned()));
}

/// Sets a channel's newest sequence number in Redis, as Redis restored from
/// an older copy would have it.
async fn rewind(prefix: &str, channel: &str, seq: u64) {
    let url = redis_url().expect("TICKCAST_TEST_REDIS is set");
    let redis = redis::Client::open(url).expect("redis url");
    let mut connection = redis
        .get_multiplexed_async_connection()
        .await
        .expect("redis connects");
    let _: u64 = redis::cmd("HSET")
        .arg(format!("{prefix}c:{channel}"))
        .arg("s")
        .arg(seq)
        .query_async(&mut connection)
        .await
        .expect("HSET");
}

async fn metric(addr: SocketAddr, name: &str) -> u64 {
    let body = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .expect("metrics responds")
        .text()
        .await
        .expect("metrics body");
    body.lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no metric {name}"))
}

#[tokio::test]
async fn numbering_never_reuses_numbers_when_redis_comes_back_behind() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let server = start(&prefix, &[]).await;
    let (mut client, _) = subscribed(server.addr, "odds", None).await;
    for n in 1..=3 {
        publish(server.addr, "odds", json!(n)).await;
        assert_eq!(next_msg(&mut client).await.0, n);
    }

    // Redis restored from a copy taken after message 1.
    rewind(&prefix, "odds", 1).await;
    publish(server.addr, "odds", json!(4)).await;

    // Numbered after what the server had delivered, so delivered.
    assert_eq!(next_msg(&mut client).await, (4, "4".to_owned()));
}

#[tokio::test]
async fn numbers_reused_by_another_server_show_up_as_a_gap_not_as_silence() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    // Without retention, server a keeps no channel nobody watches on it, so
    // it has no numbering of its own to hold Redis to.
    let (a, b) = (
        start(&prefix, &["--no-retain"]).await,
        start(&prefix, &["--no-retain"]).await,
    );
    let (mut client, _) = subscribed(b.addr, "odds", None).await;
    for n in 1..=3 {
        publish(a.addr, "odds", json!(n)).await;
        assert_eq!(next_msg(&mut client).await.0, n);
    }

    rewind(&prefix, "odds", 1).await;
    // Numbered 2 by Redis, which server b already delivered: it cannot go
    // out under that number. Server b moves Redis past it, so what comes
    // next shows the client a gap.
    let received = tokio::time::timeout(Duration::from_secs(10), async {
        let mut n = 4;
        loop {
            publish(a.addr, "odds", json!(n)).await;
            let reply =
                tokio::time::timeout(Duration::from_millis(200), next_msg(&mut client)).await;
            if let Ok(message) = reply {
                break message;
            }
            n += 1;
        }
    })
    .await
    .expect("a message arrives");

    assert!(
        received.0 > 4,
        "received {received:?} with no gap before it"
    );
    assert!(metric(b.addr, "tickcast_cluster_stale_messages_total").await >= 1);
}

#[tokio::test]
async fn a_pusher_client_is_not_disconnected_when_numbering_starts_over() {
    let Some(url) = redis_url() else {
        return;
    };
    let prefix = fresh_prefix();
    let pusher = [
        "--pusher-app-id",
        "app-id",
        "--pusher-app-key",
        "app-key",
        "--pusher-app-secret",
        "app-secret",
    ];
    let (a, b) = (start(&prefix, &pusher).await, start(&prefix, &pusher).await);
    let (mut client, _) = connect_async(format!("ws://{}/app/app-key?protocol=7", b.addr))
        .await
        .expect("websocket connects");
    assert_eq!(
        next_json(&mut client).await["event"],
        "pusher:connection_established"
    );
    client
        .send(Message::text(
            json!({"event": "pusher:subscribe", "data": {"channel": "chat"}}).to_string(),
        ))
        .await
        .expect("subscribe is sent");
    assert_eq!(
        next_json(&mut client).await["event"],
        "pusher_internal:subscription_succeeded"
    );
    let event = |n: u64| json!({"name": "message", "channel": "chat", "data": n.to_string()});
    assert_eq!(pusher_trigger(a.addr, &event(1)).await, 200);
    assert_eq!(next_json(&mut client).await["data"], "1");

    // Redis forgets the channel, and server a, which nobody watches it on,
    // has no numbering to carry on from: a new epoch begins.
    let redis = redis::Client::open(url).expect("redis url");
    let mut connection = redis
        .get_multiplexed_async_connection()
        .await
        .expect("redis connects");
    let _: u64 = redis::cmd("DEL")
        .arg(format!("{prefix}c:#app-id#chat"))
        .query_async(&mut connection)
        .await
        .expect("DEL");
    assert_eq!(pusher_trigger(a.addr, &event(2)).await, 200);

    // A Pusher client never sees the numbers: it simply gets the event.
    assert_eq!(next_json(&mut client).await["data"], "2");
}

#[tokio::test]
async fn a_server_that_loses_the_bus_says_it_is_not_ready_until_it_is_back() {
    let Some(url) = redis_url() else {
        return;
    };
    let prefix = fresh_prefix();
    let server = start(&prefix, &["--cluster-heartbeat-ms", "100"]).await;
    let ready = || async {
        reqwest::get(format!("http://{}/readyz", server.addr))
            .await
            .expect("readyz responds")
            .status()
    };
    let (mut client, _) = subscribed(server.addr, "odds", None).await;
    assert_eq!(ready().await, 200);

    // Writes, and with them every message on the bus, stop for a second:
    // to the server the bus goes silent.
    let redis = redis::Client::open(url).expect("redis url");
    let mut connection = redis
        .get_multiplexed_async_connection()
        .await
        .expect("redis connects");
    let _: () = redis::cmd("CLIENT")
        .arg("PAUSE")
        .arg(1000)
        .arg("WRITE")
        .query_async(&mut connection)
        .await
        .expect("CLIENT PAUSE");

    let wait_for = |status: u16| async move {
        tokio::time::timeout(Duration::from_secs(10), async {
            while ready().await != status {}
        })
        .await
        .unwrap_or_else(|_| panic!("readyz never answered {status}"));
    };
    wait_for(503).await;
    wait_for(200).await;
    publish(server.addr, "odds", json!("after")).await;
    assert_eq!(next_msg(&mut client).await.1, r#""after""#);
}

#[tokio::test]
async fn servers_of_another_pusher_application_ignore_its_events() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let app = |id: &'static str| {
        [
            "--pusher-app-id",
            id,
            "--pusher-app-key",
            "app-key",
            "--pusher-app-secret",
            "app-secret",
        ]
    };
    // Same key and secret, so only the id tells the applications apart.
    let (ours, theirs) = (
        start(&prefix, &app("app-id")).await,
        start(&prefix, &app("other-app")).await,
    );
    let subscribe = |addr: SocketAddr| async move {
        let (mut client, _) = connect_async(format!("ws://{addr}/app/app-key?protocol=7"))
            .await
            .expect("websocket connects");
        next_json(&mut client).await;
        client
            .send(Message::text(
                json!({"event": "pusher:subscribe", "data": {"channel": "chat"}}).to_string(),
            ))
            .await
            .expect("subscribe is sent");
        next_json(&mut client).await;
        client
    };
    let (mut mine, mut foreign) = (subscribe(ours.addr).await, subscribe(theirs.addr).await);

    let body = json!({"name": "message", "channel": "chat", "data": "\"hi\""});
    assert_eq!(pusher_trigger(ours.addr, &body).await, 200);

    assert_eq!(next_json(&mut mine).await["event"], "message");
    client_ping(&mut foreign).await;
}

/// Settings for a Pusher application. The cluster's heartbeat stays at its
/// default: under the load of the whole test suite, a short one makes
/// servers take the bus for dead, and reloading disconnects presence clients.
const PUSHER: [&str; 6] = [
    "--pusher-app-id",
    "app-id",
    "--pusher-app-key",
    "app-key",
    "--pusher-app-secret",
    "app-secret",
];

/// A Pusher server of the cluster, with `extra` settings.
async fn start_pusher(prefix: &str, extra: &[&str]) -> TestServer {
    let mut args = PUSHER.to_vec();
    args.extend_from_slice(extra);
    start(prefix, &args).await
}

/// Hex HMAC-SHA256 under the application secret, as Pusher signs.
fn pusher_sign(message: &str) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(b"app-secret").expect("any key length works");
    mac.update(message.as_bytes());
    mac.finalize()
        .into_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A Pusher client of the server at `addr`, and its socket id.
async fn pusher_client(addr: SocketAddr) -> (Client, String) {
    let (mut client, _) = connect_async(format!("ws://{addr}/app/app-key?protocol=7"))
        .await
        .expect("websocket connects");
    let greeting = next_json(&mut client).await;
    assert_eq!(greeting["event"], "pusher:connection_established");
    let data: Value = serde_json::from_str(greeting["data"].as_str().expect("data")).expect("json");
    let socket_id = data["socket_id"].as_str().expect("socket id").to_owned();
    (client, socket_id)
}

async fn send_json(client: &mut Client, frame: Value) {
    client
        .send(Message::text(frame.to_string()))
        .await
        .expect("frame is sent");
}

/// Joins `channel` as `user_id`, signed as the backend would, and returns
/// the server's answer.
async fn join_presence(
    client: &mut Client,
    socket_id: &str,
    channel: &str,
    user_id: &str,
) -> Value {
    let channel_data = json!({"user_id": user_id, "user_info": {"name": user_id}}).to_string();
    let signature = pusher_sign(&format!("{socket_id}:{channel}:{channel_data}"));
    let data = json!({
        "channel": channel,
        "auth": format!("app-key:{signature}"),
        "channel_data": channel_data,
    });
    send_json(client, json!({"event": "pusher:subscribe", "data": data})).await;
    next_json(client).await
}

/// The `data` of a Pusher frame, which is JSON inside a string.
fn data_of(frame: &Value) -> Value {
    serde_json::from_str(frame["data"].as_str().expect("data is a string")).expect("data is JSON")
}

/// The user ids of a presence channel, sorted, from the API of `addr`.
async fn presence_users(addr: SocketAddr, channel: &str) -> Vec<String> {
    let path = format!("/apps/app-id/channels/{channel}/users");
    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock is after epoch")
        .as_secs();
    let query = format!("auth_key=app-key&auth_timestamp={timestamp}&auth_version=1.0");
    let signature = pusher_sign(&format!("GET\n{path}\n{query}"));
    let response = reqwest::get(format!(
        "http://{addr}{path}?{query}&auth_signature={signature}"
    ))
    .await
    .expect("request completes");
    assert_eq!(response.status(), 200);
    let body: Value = serde_json::from_str(&response.text().await.expect("body")).expect("json");
    let mut ids: Vec<String> = body["users"]
        .as_array()
        .expect("users")
        .iter()
        .map(|user| user["id"].as_str().expect("id").to_owned())
        .collect();
    ids.sort();
    ids
}

async fn redis_connection() -> redis::aio::MultiplexedConnection {
    let url = redis_url().expect("TICKCAST_TEST_REDIS is set");
    redis::Client::open(url)
        .expect("redis url")
        .get_multiplexed_async_connection()
        .await
        .expect("redis connects")
}

#[tokio::test]
async fn presence_members_are_the_same_on_every_server() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let (a, b) = (
        start_pusher(&prefix, &[]).await,
        start_pusher(&prefix, &[]).await,
    );
    let (mut alice, alice_socket) = pusher_client(a.addr).await;
    let answer = join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    assert_eq!(
        data_of(&answer),
        json!({"presence": {"ids": ["1"], "hash": {"1": {"name": "1"}}, "count": 1}})
    );

    // Bob, on the other server, sees Alice; Alice hears of Bob.
    let (mut bob, bob_socket) = pusher_client(b.addr).await;
    let list = data_of(&join_presence(&mut bob, &bob_socket, "presence-room", "2").await);
    assert_eq!(list["presence"]["count"], 2);
    assert_eq!(list["presence"]["hash"]["1"], json!({"name": "1"}));
    let added = next_json(&mut alice).await;
    assert_eq!(added["event"], "pusher_internal:member_added");
    assert_eq!(
        data_of(&added),
        json!({"user_id": "2", "user_info": {"name": "2"}})
    );
    // Bob learns of himself from the list only.
    client_ping(&mut bob).await;

    // Bob on a second connection, on Alice's server, is still one member.
    let (mut bob_again, bob_again_socket) = pusher_client(a.addr).await;
    let list =
        data_of(&join_presence(&mut bob_again, &bob_again_socket, "presence-room", "2").await);
    assert_eq!(list["presence"]["count"], 2);
    assert_eq!(presence_users(b.addr, "presence-room").await, ["1", "2"]);

    // He leaves on one connection, then on the other: one departure.
    drop(bob);
    send_json(
        &mut bob_again,
        json!({"event": "pusher:unsubscribe", "data": {"channel": "presence-room"}}),
    )
    .await;
    let removed = next_json(&mut alice).await;
    assert_eq!(removed["event"], "pusher_internal:member_removed");
    assert_eq!(data_of(&removed), json!({"user_id": "2"}));
    assert_eq!(presence_users(a.addr, "presence-room").await, ["1"]);
}

#[tokio::test]
async fn client_events_reach_the_clients_of_other_servers() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let events = ["--pusher-client-events"];
    let (a, b) = (
        start_pusher(&prefix, &events).await,
        start_pusher(&prefix, &events).await,
    );
    let (mut alice, alice_socket) = pusher_client(a.addr).await;
    let (mut bob, bob_socket) = pusher_client(b.addr).await;
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    join_presence(&mut bob, &bob_socket, "presence-room", "2").await;
    assert_eq!(
        next_json(&mut alice).await["event"],
        "pusher_internal:member_added"
    );

    send_json(
        &mut alice,
        json!({"event": "client-typing", "channel": "presence-room", "data": {"n": 1}}),
    )
    .await;
    assert_eq!(
        next_json(&mut bob).await,
        json!({"event": "client-typing", "channel": "presence-room", "data": "{\"n\":1}", "user_id": "1"})
    );

    // On a private channel, without a user.
    for (client, socket_id) in [(&mut alice, &alice_socket), (&mut bob, &bob_socket)] {
        let auth = format!(
            "app-key:{}",
            pusher_sign(&format!("{socket_id}:private-chat"))
        );
        send_json(
            client,
            json!({"event": "pusher:subscribe", "data": {"channel": "private-chat", "auth": auth}}),
        )
        .await;
        assert_eq!(
            next_json(client).await["event"],
            "pusher_internal:subscription_succeeded"
        );
    }
    send_json(
        &mut bob,
        json!({"event": "client-note", "channel": "private-chat", "data": "hi"}),
    )
    .await;
    assert_eq!(
        next_json(&mut alice).await,
        json!({"event": "client-note", "channel": "private-chat", "data": "hi"})
    );
    // Neither got its own event back.
    client_ping(&mut alice).await;
    client_ping(&mut bob).await;
}

#[tokio::test]
async fn the_members_of_a_server_gone_silent_are_taken_off() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    // A server that stopped without a word: its user 9 is on the channel,
    // and its last heartbeat is long past.
    let members = format!("{prefix}m:#app-id#presence-room");
    let removed = json!({
        "k": "p",
        "r": false,
        "c": "presence-room",
        "d": "{\"user_id\":\"9\"}",
        "e": "pusher_internal:member_removed",
        "a": "app-id",
    })
    .to_string();
    let mut redis = redis_connection().await;
    let () = redis::pipe()
        .cmd("HSET")
        .arg(&members)
        .arg("c:999:1")
        .arg("9")
        .arg("u:9")
        .arg(1)
        .arg("i:9")
        .arg("")
        .arg("r:9")
        .arg(&removed)
        .arg("w:9")
        .arg(10)
        .arg("n")
        .arg(1)
        .arg("b")
        .arg(10)
        .ignore()
        .cmd("SADD")
        .arg(format!("{prefix}sm:999"))
        .arg(&members)
        .ignore()
        .cmd("ZADD")
        .arg(format!("{prefix}servers"))
        .arg(0)
        .arg(999)
        .ignore()
        .query_async(&mut redis)
        .await
        .expect("seed");

    let mut hooks = webhook_receiver().await;
    let a = start_pusher(
        &prefix,
        &[
            "--pusher-webhook-url",
            &hooks.url,
            "--pusher-webhook-events",
            "member_removed",
            "--pusher-webhook-delay-ms",
            "100",
        ],
    )
    .await;
    let (mut alice, alice_socket) = pusher_client(a.addr).await;
    let list = data_of(&join_presence(&mut alice, &alice_socket, "presence-room", "1").await);
    // Whichever comes first: the list still has user 9, or Alice hears 9 go.
    if list["presence"]["count"] == 2 {
        let gone = next_json(&mut alice).await;
        assert_eq!(gone["event"], "pusher_internal:member_removed");
        assert_eq!(data_of(&gone), json!({"user_id": "9"}));
    }
    assert_eq!(presence_users(a.addr, "presence-room").await, ["1"]);
    let left: bool = redis::cmd("EXISTS")
        .arg(format!("{prefix}sm:999"))
        .query_async(&mut redis)
        .await
        .expect("EXISTS");
    assert!(!left, "the silent server's record is gone");
    assert_eq!(
        hooks.next_event().await,
        json!({"name": "member_removed", "channel": "presence-room", "user_id": "9"}),
        "the server that took it off says so"
    );
}

#[tokio::test]
async fn a_server_puts_back_presence_members_that_redis_lost() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let (a, b) = (
        start_pusher(&prefix, &[]).await,
        start_pusher(&prefix, &[]).await,
    );
    let (mut alice, alice_socket) = pusher_client(a.addr).await;
    let (mut bob, bob_socket) = pusher_client(b.addr).await;
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    join_presence(&mut bob, &bob_socket, "presence-room", "2").await;
    assert_eq!(
        next_json(&mut alice).await["event"],
        "pusher_internal:member_added"
    );

    // Redis loses every presence record, the servers' heartbeats included.
    let mut redis = redis_connection().await;
    let keys: Vec<String> = redis::cmd("KEYS")
        .arg(format!("{prefix}*"))
        .query_async(&mut redis)
        .await
        .expect("KEYS");
    for key in keys
        .iter()
        .filter(|key| !key.starts_with(&format!("{prefix}c:")))
    {
        let _: u64 = redis::cmd("DEL")
            .arg(key)
            .query_async(&mut redis)
            .await
            .expect("DEL");
    }

    // Each server notices it is missing and puts its connections back,
    // announcing them to everyone: Alice is told of Bob again, and of
    // herself, both of which her list already has.
    loop {
        let again = next_json(&mut alice).await;
        assert_eq!(again["event"], "pusher_internal:member_added");
        if data_of(&again)["user_id"] == "2" {
            break;
        }
    }
    let mut users = presence_users(a.addr, "presence-room").await;
    while users.len() < 2 {
        // Bob's server may put him back before or after Alice's.
        next_json(&mut bob).await;
        users = presence_users(a.addr, "presence-room").await;
    }
    assert_eq!(users, ["1", "2"]);
}

#[tokio::test]
async fn a_full_presence_channel_is_full_on_every_server() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let one = ["--pusher-max-presence-members", "1"];
    let (a, b) = (
        start_pusher(&prefix, &one).await,
        start_pusher(&prefix, &one).await,
    );
    let (mut alice, alice_socket) = pusher_client(a.addr).await;
    let (mut bob, bob_socket) = pusher_client(b.addr).await;
    let answer = join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
    let answer = join_presence(&mut bob, &bob_socket, "presence-room", "2").await;
    assert_eq!(answer["event"], "pusher:subscription_error");
    assert_eq!(answer["data"]["type"], "LimitError");
    assert_eq!(presence_users(b.addr, "presence-room").await, ["1"]);
}

#[tokio::test]
async fn a_presence_client_reconnects_when_numbering_starts_over() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let (a, b) = (
        start_pusher(&prefix, &[]).await,
        start_pusher(&prefix, &[]).await,
    );
    let (mut alice, alice_socket) = pusher_client(b.addr).await;
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;

    // Redis forgets the channel's numbering, and server a, which nobody
    // watches it on, starts a new epoch with the next event.
    let mut redis = redis_connection().await;
    let _: u64 = redis::cmd("DEL")
        .arg(format!("{prefix}c:#app-id#presence-room"))
        .query_async(&mut redis)
        .await
        .expect("DEL");
    let event = json!({"name": "news", "channel": "presence-room", "data": "1"});
    assert_eq!(pusher_trigger(a.addr, &event).await, 200);

    // Alice's member list may be out of step now: she is asked to reconnect.
    let close = loop {
        match tokio::time::timeout(Duration::from_secs(10), alice.next())
            .await
            .expect("an answer in time")
        {
            Some(Ok(Message::Close(frame))) => break frame,
            Some(Ok(_)) => continue,
            other => panic!("expected a close frame, got {other:?}"),
        }
    };
    assert_eq!(close.map(|frame| u16::from(frame.code)), Some(4200));
}

#[tokio::test]
async fn simultaneous_joins_on_two_servers_reach_every_client_exactly_once() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let (a, b) = (
        start_pusher(&prefix, &[]).await,
        start_pusher(&prefix, &[]).await,
    );
    let mut clients = Vec::new();
    for n in 1..=6 {
        let server = if n % 2 == 0 { a.addr } else { b.addr };
        let (client, socket_id) = pusher_client(server).await;
        clients.push((client, socket_id, n.to_string()));
    }

    // Everyone joins at once, on both servers.
    let answers =
        futures_util::future::join_all(clients.iter_mut().map(|(client, socket_id, user)| {
            join_presence(client, socket_id, "presence-room", user)
        }))
        .await;

    // Each client's list plus the arrivals it hears of afterwards make up
    // everyone, with nobody announced twice or announced while listed.
    for ((client, _, user), answer) in clients.iter_mut().zip(answers) {
        assert_eq!(answer["event"], "pusher_internal:subscription_succeeded");
        let list = data_of(&answer);
        let mut known: std::collections::HashSet<String> = list["presence"]["ids"]
            .as_array()
            .expect("ids")
            .iter()
            .map(|id| id.as_str().expect("id").to_owned())
            .collect();
        assert!(known.contains(user.as_str()), "{user} is in its own list");
        while known.len() < 6 {
            let frame = next_json(client).await;
            assert_eq!(
                frame["event"], "pusher_internal:member_added",
                "{user}: {frame}"
            );
            let id = data_of(&frame)["user_id"].as_str().expect("id").to_owned();
            assert!(known.insert(id.clone()), "{user} was told of {id} twice");
        }
        client_ping(client).await;
    }
}

#[tokio::test]
async fn a_presence_channels_numbering_does_not_expire_while_it_has_members() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let a = start_pusher(&prefix, &[]).await;
    let mut redis = redis_connection().await;
    let state = format!("{prefix}c:#app-id#presence-room");
    let ttl = |redis: &mut redis::aio::MultiplexedConnection| {
        let state = state.clone();
        let mut redis = redis.clone();
        async move {
            let ttl: i64 = redis::cmd("TTL")
                .arg(&state)
                .query_async(&mut redis)
                .await
                .expect("TTL");
            ttl
        }
    };

    let (mut alice, alice_socket) = pusher_client(a.addr).await;
    join_presence(&mut alice, &alice_socket, "presence-room", "1").await;
    // An event through the API renews a channel's expiry; with members it
    // keeps none.
    let event = json!({"name": "news", "channel": "presence-room", "data": "1"});
    assert_eq!(pusher_trigger(a.addr, &event).await, 200);
    assert_eq!(next_json(&mut alice).await["event"], "news");
    assert_eq!(ttl(&mut redis).await, -1, "no expiry while it has members");

    // Once the last member leaves, it expires as other channels do, and the
    // server's record of the channel is gone with its connection.
    drop(alice);
    let mut expiry = ttl(&mut redis).await;
    for _ in 0..100 {
        if expiry > 0 {
            break;
        }
        // Waiting on Redis, which tells nobody when the leave is done.
        tokio::time::sleep(Duration::from_millis(20)).await;
        expiry = ttl(&mut redis).await;
    }
    assert!(expiry > 0, "expires again: {expiry}");
    let sets: Vec<String> = redis::cmd("KEYS")
        .arg(format!("{prefix}sm:*"))
        .query_async(&mut redis)
        .await
        .expect("KEYS");
    assert!(
        sets.is_empty(),
        "the server's set of channels emptied: {sets:?}"
    );
}

/// A backend's webhook endpoint shared by the servers of a test.
struct Webhooks {
    url: String,
    bodies: tokio::sync::mpsc::UnboundedReceiver<Value>,
}

async fn webhook_receiver() -> Webhooks {
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};

    async fn receive(
        State(bodies): State<tokio::sync::mpsc::UnboundedSender<Value>>,
        headers: HeaderMap,
        body: String,
    ) -> StatusCode {
        let signature = headers
            .get("x-pusher-signature")
            .and_then(|value| value.to_str().ok());
        assert_eq!(signature, Some(pusher_sign(&body).as_str()));
        let _ = bodies.send(serde_json::from_str(&body).expect("body is JSON"));
        StatusCode::OK
    }

    let (sender, bodies) = tokio::sync::mpsc::unbounded_channel();
    let router = axum::Router::new()
        .route("/hooks", axum::routing::post(receive))
        .with_state(sender);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("receiver binds");
    let addr = listener.local_addr().expect("receiver address");
    tokio::spawn(async move { axum::serve(listener, router).await });
    Webhooks {
        url: format!("http://{addr}/hooks"),
        bodies,
    }
}

impl Webhooks {
    /// The only event of the next request.
    async fn next_event(&mut self) -> Value {
        let body = tokio::time::timeout(Duration::from_secs(10), self.bodies.recv())
            .await
            .expect("a webhook arrives in time")
            .expect("receiver is running");
        let events = body["events"].as_array().expect("events");
        assert_eq!(events.len(), 1, "{body}");
        events[0].clone()
    }
}

#[tokio::test]
async fn member_webhooks_are_sent_once_for_the_whole_cluster() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let mut hooks = webhook_receiver().await;
    let settings = [
        "--pusher-webhook-url",
        hooks.url.as_str(),
        "--pusher-webhook-events",
        "member_added,member_removed",
        "--pusher-webhook-delay-ms",
        "300",
    ];
    let a = start_pusher(&prefix, &settings).await;
    let b = start_pusher(&prefix, &settings).await;
    let added =
        |user: &str| json!({"name": "member_added", "channel": "presence-room", "user_id": user});
    let removed =
        |user: &str| json!({"name": "member_removed", "channel": "presence-room", "user_id": user});

    // One user on both servers is one member, added and removed once.
    let (mut phone, phone_socket) = pusher_client(a.addr).await;
    let (mut laptop, laptop_socket) = pusher_client(b.addr).await;
    join_presence(&mut phone, &phone_socket, "presence-room", "1").await;
    assert_eq!(hooks.next_event().await, added("1"));
    join_presence(&mut laptop, &laptop_socket, "presence-room", "1").await;
    phone.close(None).await.expect("closes");
    laptop.close(None).await.expect("closes");
    assert_eq!(hooks.next_event().await, removed("1"));

    // A user who moves to the other server within the delay is not removed;
    // the other server announces it again.
    let (mut carol, carol_socket) = pusher_client(a.addr).await;
    join_presence(&mut carol, &carol_socket, "presence-room", "2").await;
    assert_eq!(hooks.next_event().await, added("2"));
    let (mut dave, dave_socket) = pusher_client(a.addr).await;
    join_presence(&mut dave, &dave_socket, "presence-room", "3").await;
    assert_eq!(hooks.next_event().await, added("3"));
    dave.close(None).await.expect("closes");
    // Carol, on the channel too, hears when Redis has Dave leave.
    loop {
        let frame = next_json(&mut carol).await;
        if frame["event"] == "pusher_internal:member_removed" {
            assert_eq!(data_of(&frame)["user_id"], "3");
            break;
        }
    }
    let (mut dave_again, dave_again_socket) = pusher_client(b.addr).await;
    join_presence(&mut dave_again, &dave_again_socket, "presence-room", "3").await;
    assert_eq!(hooks.next_event().await, added("3"));
    // Carol leaves from the same server after Dave did: her removal comes
    // after the check of his.
    carol.close(None).await.expect("closes");
    assert_eq!(
        hooks.next_event().await,
        removed("2"),
        "user 3 was not reported removed"
    );
}

/// Subscribes a Pusher client to the public channel `channel`.
async fn pusher_subscribe(client: &mut Client, channel: &str) {
    send_json(
        client,
        json!({"event": "pusher:subscribe", "data": {"channel": channel}}),
    )
    .await;
    assert_eq!(
        next_json(client).await["event"],
        "pusher_internal:subscription_succeeded"
    );
}

async fn pusher_unsubscribe(client: &mut Client, channel: &str) {
    send_json(
        client,
        json!({"event": "pusher:unsubscribe", "data": {"channel": channel}}),
    )
    .await;
}

fn occupied(channel: &str) -> Value {
    json!({"name": "channel_occupied", "channel": channel})
}

fn vacated(channel: &str) -> Value {
    json!({"name": "channel_vacated", "channel": channel})
}

#[tokio::test]
async fn occupancy_webhooks_are_sent_once_for_the_whole_cluster() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let mut hooks = webhook_receiver().await;
    let settings = [
        "--pusher-webhook-url",
        hooks.url.as_str(),
        "--pusher-webhook-events",
        "channel_occupied,channel_vacated",
        "--pusher-webhook-delay-ms",
        "300",
    ];
    let a = start_pusher(&prefix, &settings).await;
    let b = start_pusher(&prefix, &settings).await;

    // Occupied by the first server's subscriber, vacated by the last one.
    let (mut alice, _) = pusher_client(a.addr).await;
    let (mut bob, _) = pusher_client(b.addr).await;
    pusher_subscribe(&mut alice, "news").await;
    assert_eq!(hooks.next_event().await, occupied("news"));
    pusher_subscribe(&mut bob, "news").await;
    pusher_unsubscribe(&mut alice, "news").await;
    pusher_unsubscribe(&mut bob, "news").await;
    assert_eq!(hooks.next_event().await, vacated("news"));

    // A presence channel is occupied and vacated like any other.
    let (mut dana, dana_socket) = pusher_client(b.addr).await;
    join_presence(&mut dana, &dana_socket, "presence-room", "4").await;
    assert_eq!(hooks.next_event().await, occupied("presence-room"));
    pusher_unsubscribe(&mut dana, "presence-room").await;
    assert_eq!(hooks.next_event().await, vacated("presence-room"));

    // A client that moves to the other server within the delay: the channel
    // was never empty.
    pusher_subscribe(&mut alice, "scores").await;
    assert_eq!(hooks.next_event().await, occupied("scores"));
    alice.close(None).await.expect("closes");
    pusher_subscribe(&mut bob, "scores").await;
    pusher_unsubscribe(&mut bob, "scores").await;
    assert_eq!(hooks.next_event().await, vacated("scores"));
    // Both servers' checks are done by now: anything they sent wrongly for
    // the move would come before this.
    let (mut carol, _) = pusher_client(a.addr).await;
    pusher_subscribe(&mut carol, "marker").await;
    assert_eq!(
        hooks.next_event().await,
        occupied("marker"),
        "one vacated for the move, not two"
    );
}

#[tokio::test]
async fn a_silent_servers_channels_are_reported_vacated() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    // A server that stopped without a word had the only subscriber of news.
    let occupancy = format!("{prefix}o:#app-id#news");
    let mut redis = redis_connection().await;
    let () = redis::pipe()
        .cmd("HSET")
        .arg(&occupancy)
        .arg(999)
        .arg(1)
        .ignore()
        .cmd("SADD")
        .arg(format!("{prefix}so:999"))
        .arg(&occupancy)
        .ignore()
        .cmd("ZADD")
        .arg(format!("{prefix}servers"))
        .arg(0)
        .arg(999)
        .ignore()
        .query_async(&mut redis)
        .await
        .expect("seed");

    let mut hooks = webhook_receiver().await;
    let _a = start_pusher(
        &prefix,
        &[
            "--pusher-webhook-url",
            &hooks.url,
            "--pusher-webhook-events",
            "channel_occupied,channel_vacated",
        ],
    )
    .await;
    assert_eq!(hooks.next_event().await, vacated("news"));
}

#[tokio::test]
async fn a_server_puts_back_its_channels_when_redis_loses_them() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let mut hooks = webhook_receiver().await;
    let a = start_pusher(
        &prefix,
        &[
            "--pusher-webhook-url",
            &hooks.url,
            "--pusher-webhook-events",
            "channel_occupied,channel_vacated",
        ],
    )
    .await;
    let (mut alice, _) = pusher_client(a.addr).await;
    pusher_subscribe(&mut alice, "news").await;
    assert_eq!(hooks.next_event().await, occupied("news"));

    // Redis forgets the channel and the server: on its next heartbeat the
    // server finds itself missing and puts its channels back.
    let mut redis = redis_connection().await;
    let () = redis::pipe()
        .cmd("DEL")
        .arg(format!("{prefix}o:#app-id#news"))
        .arg(format!("{prefix}servers"))
        .ignore()
        .query_async(&mut redis)
        .await
        .expect("forget");
    assert_eq!(
        hooks.next_event().await,
        occupied("news"),
        "Redis has the channel again, and the backend hears it occupied"
    );
    let held: bool = redis::cmd("EXISTS")
        .arg(format!("{prefix}o:#app-id#news"))
        .query_async(&mut redis)
        .await
        .expect("EXISTS");
    assert!(held);
}

/// A Pusher server of the cluster reporting channel occupancy to `hooks`.
async fn start_reporting(prefix: &str, hooks: &Webhooks, extra: &[&str]) -> TestServer {
    let mut args = vec![
        "--pusher-webhook-url",
        hooks.url.as_str(),
        "--pusher-webhook-events",
        "channel_occupied,channel_vacated",
    ];
    args.extend_from_slice(extra);
    start_pusher(prefix, &args).await
}

#[tokio::test]
async fn a_server_taken_for_dead_puts_its_channels_back_when_it_next_records_one() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let mut hooks = webhook_receiver().await;
    // No heartbeat during the test but the first: only the next record can
    // notice.
    let a = start_reporting(&prefix, &hooks, &["--cluster-heartbeat-ms", "600000"]).await;
    first_heartbeat(&prefix).await;
    let (mut alice, _) = pusher_client(a.addr).await;
    pusher_subscribe(&mut alice, "news").await;
    assert_eq!(hooks.next_event().await, occupied("news"));

    // Another server took it for dead and took its records off.
    let mut redis = redis_connection().await;
    let server: Vec<String> = redis::cmd("ZRANGE")
        .arg(format!("{prefix}servers"))
        .arg(0)
        .arg(-1)
        .query_async(&mut redis)
        .await
        .expect("ZRANGE");
    let () = redis::pipe()
        .cmd("DEL")
        .arg(format!("{prefix}o:#app-id#news"))
        .arg(format!("{prefix}so:{}", server[0]))
        .arg(format!("{prefix}servers"))
        .ignore()
        .query_async(&mut redis)
        .await
        .expect("take off");

    pusher_subscribe(&mut alice, "sports").await;
    let mut events = vec![hooks.next_event().await, hooks.next_event().await];
    events.sort_by_key(|event| event["channel"].as_str().map(str::to_owned));
    assert_eq!(
        events,
        [occupied("news"), occupied("sports")],
        "news is put back along with sports"
    );
}

#[tokio::test]
async fn a_server_that_stops_reports_the_channels_it_leaves_empty() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let mut hooks = webhook_receiver().await;
    let a = start_reporting(&prefix, &hooks, &["--pusher-webhook-delay-ms", "600000"]).await;
    let (mut alice, _) = pusher_client(a.addr).await;
    pusher_subscribe(&mut alice, "news").await;
    assert_eq!(hooks.next_event().await, occupied("news"));

    // The client answers the server's close, as clients do.
    tokio::spawn(async move { while let Some(Ok(_)) = alice.next().await {} });
    drop(a);
    assert_eq!(hooks.next_event().await, vacated("news"));
    let left: bool = redis::cmd("EXISTS")
        .arg(format!("{prefix}o:#app-id#news"))
        .query_async(&mut redis_connection().await)
        .await
        .expect("EXISTS");
    assert!(!left, "nothing is left for another server to reap");
}

#[tokio::test]
async fn occupancy_changes_past_the_backlog_are_made_by_the_resync() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let mut hooks = webhook_receiver().await;
    let a = start_reporting(
        &prefix,
        &hooks,
        &[
            "--cluster-client-event-backlog",
            "0",
            "--pusher-webhook-delay-ms",
            "100",
        ],
    )
    .await;
    let (mut alice, _) = pusher_client(a.addr).await;
    pusher_subscribe(&mut alice, "news").await;
    // Recorded by a resync: the first heartbeat's, or the next one's.
    assert_eq!(hooks.next_event().await, occupied("news"));
    pusher_unsubscribe(&mut alice, "news").await;
    assert_eq!(
        hooks.next_event().await,
        vacated("news"),
        "the dropped change makes the next heartbeat resync"
    );
}

/// Waits until a server of the cluster under `prefix` has recorded its
/// first heartbeat, which also starts its first resync.
async fn first_heartbeat(prefix: &str) {
    let mut redis = redis_connection().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let servers: u64 = redis::cmd("ZCARD")
            .arg(format!("{prefix}servers"))
            .query_async(&mut redis)
            .await
            .expect("ZCARD");
        if servers > 0 {
            return;
        }
        assert!(tokio::time::Instant::now() < deadline, "no heartbeat");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
