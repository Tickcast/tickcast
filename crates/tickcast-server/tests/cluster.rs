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

#[tokio::test]
async fn a_cluster_refuses_presence_channels_and_client_events_it_cannot_share_yet() {
    if redis_url().is_none() {
        return;
    }
    let prefix = fresh_prefix();
    let server = start(
        &prefix,
        &[
            "--pusher-app-id",
            "app-id",
            "--pusher-app-key",
            "app-key",
            "--pusher-app-secret",
            "app-secret",
            "--pusher-client-events",
        ],
    )
    .await;
    let (mut client, _) = connect_async(format!("ws://{}/app/app-key?protocol=7", server.addr))
        .await
        .expect("websocket connects");
    assert_eq!(
        next_json(&mut client).await["event"],
        "pusher:connection_established"
    );

    let subscribe = json!({
        "event": "pusher:subscribe",
        "data": {"channel": "presence-room", "auth": "app-key:x", "channel_data": "{\"user_id\":\"1\"}"},
    });
    client
        .send(Message::text(subscribe.to_string()))
        .await
        .expect("subscribe is sent");
    let answer = next_json(&mut client).await;
    assert_eq!(answer["event"], "pusher:subscription_error");
    assert_eq!(answer["data"]["type"], "UnsupportedChannel");

    let event = json!({"event": "client-typing", "channel": "private-chat", "data": {}});
    client
        .send(Message::text(event.to_string()))
        .await
        .expect("client event is sent");
    let answer = next_json(&mut client).await;
    assert_eq!(answer["event"], "pusher:error");
    assert_eq!(
        answer["data"]["message"],
        "client events are not supported in a cluster yet"
    );

    // Nor does it answer for presence channels' users.
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    use std::time::{SystemTime, UNIX_EPOCH};
    let path = "/apps/app-id/channels/presence-room/users";
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is after epoch")
        .as_secs();
    let query = format!("auth_key=app-key&auth_timestamp={timestamp}&auth_version=1.0");
    let mut mac = Hmac::<Sha256>::new_from_slice(b"app-secret").expect("any key length works");
    mac.update(format!("GET\n{path}\n{query}").as_bytes());
    let signature: String = mac
        .finalize()
        .into_bytes()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let response = reqwest::get(format!(
        "http://{}{path}?{query}&auth_signature={signature}",
        server.addr
    ))
    .await
    .expect("request completes");
    assert_eq!(response.status(), 501);
}
