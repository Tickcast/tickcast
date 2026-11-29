//! Load generator for Tickcast.
//!
//! Opens many WebSocket connections, subscribes them across a set of
//! channels, publishes at a fixed rate through the HTTP API and reports
//! delivery and end-to-end latency. With `--rate 0` it only holds the
//! connections open, which is how memory per connection is measured.
//!
//! `--protocol` points the same load at other gateways (Centrifugo, or
//! anything speaking the Pusher protocol) for a like-for-like comparison.
//!
//! Latency is the subscriber's clock minus the publisher's clock, so run the
//! generator on one machine (it does both jobs) or keep clocks in sync.

mod report;
mod target;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::Message;

use crate::report::Report;
use crate::target::{Payload, Protocol, Target};

/// Subscribers hold tens of thousands of sockets; keep each one's buffer small.
const CLIENT_READ_BUFFER_BYTES: usize = 4096;

/// Load generator for the Tickcast realtime gateway.
#[derive(Debug, Clone, Parser)]
#[command(name = "tickcast-bench", version, about)]
struct Args {
    /// Base URL of the server.
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    server: String,

    /// Wire protocol of the server under test.
    #[arg(long, value_enum, default_value_t = Protocol::Tickcast)]
    protocol: Protocol,

    /// WebSocket connections to open.
    #[arg(long, short = 'c', default_value_t = 1000)]
    connections: usize,

    /// Channels the connections are spread across (one channel each).
    #[arg(long, default_value_t = 1)]
    channels: usize,

    /// Messages per second published to every channel. 0 only holds connections.
    #[arg(long, default_value_t = 10)]
    rate: u32,

    /// Seconds to publish for, or to hold the connections when the rate is 0.
    #[arg(long, default_value_t = 10)]
    duration: u64,

    /// Extra padding in each payload, in bytes.
    #[arg(long, default_value_t = 100)]
    payload_bytes: usize,

    /// Channel names are this prefix followed by a number.
    #[arg(long, default_value = "bench-")]
    channel_prefix: String,

    /// Connections opened concurrently while ramping up.
    #[arg(long, default_value_t = 200)]
    ramp_concurrency: usize,

    /// Give up if the connections are not all open after this many seconds.
    #[arg(long, default_value_t = 180)]
    ramp_timeout: u64,

    /// Connection token, if the server requires one.
    #[arg(long, env = "TICKCAST_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// Publish API key (Tickcast bearer key, or Centrifugo X-API-Key).
    #[arg(long, env = "TICKCAST_API_KEY", hide_env_values = true)]
    api_key: Option<String>,

    /// Pusher protocol: application id.
    #[arg(long, default_value = "app-id")]
    app_id: String,

    /// Pusher protocol: application key.
    #[arg(long, default_value = "app-key")]
    app_key: String,

    /// Pusher protocol: application secret.
    #[arg(long, default_value = "app-secret", hide_env_values = true)]
    app_secret: String,
}

impl Args {
    fn target(&self) -> Target {
        Target {
            protocol: self.protocol,
            server: self.server.trim_end_matches('/').to_owned(),
            token: self.token.clone(),
            api_key: self.api_key.clone(),
            app_id: self.app_id.clone(),
            app_key: self.app_key.clone(),
            app_secret: self.app_secret.clone(),
        }
    }

    fn channel(&self, index: usize) -> String {
        format!("{}{index}", self.channel_prefix)
    }
}

/// State shared by every connection task.
struct Shared {
    target: Target,
    ws_url: String,
    ready: AtomicU64,
    failed: AtomicU64,
    /// Messages published before this instant (microseconds since the epoch)
    /// are ignored. That excludes retained or historical messages a server
    /// replays on subscribe, which would otherwise count as slow deliveries.
    measure_from: AtomicU64,
    ramp: Semaphore,
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    anyhow::ensure!(args.channels > 0, "--channels must be at least 1");
    anyhow::ensure!(args.connections > 0, "--connections must be at least 1");

    let target = args.target();
    let shared = Arc::new(Shared {
        ws_url: target.ws_url()?,
        target,
        ready: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        measure_from: AtomicU64::new(u64::MAX),
        ramp: Semaphore::new(args.ramp_concurrency.max(1)),
    });
    let (stop_tx, stop_rx) = watch::channel(false);

    println!(
        "opening {} connections across {} channel(s) on {} ({:?} protocol)",
        args.connections, args.channels, args.server, args.protocol
    );
    let started = std::time::Instant::now();
    let mut subscribers = JoinSet::new();
    for index in 0..args.connections {
        let channel = args.channel(index % args.channels);
        subscribers.spawn(subscriber(shared.clone(), channel, stop_rx.clone()));
    }

    let ramp_timeout = Duration::from_secs(args.ramp_timeout);
    let ramped = tokio::time::timeout(ramp_timeout, wait_for_ramp(&shared, args.connections));
    let timed_out = ramped.await.is_err();
    let ready = shared.ready.load(Ordering::Relaxed);
    let failed = shared.failed.load(Ordering::Relaxed);
    println!(
        "ramp-up {} in {:.1}s: {ready} subscribed, {failed} failed",
        if timed_out { "TIMED OUT" } else { "done" },
        started.elapsed().as_secs_f64()
    );
    anyhow::ensure!(ready > 0, "no connection could subscribe");
    anyhow::ensure!(!timed_out, "ramp-up did not finish in {ramp_timeout:?}");

    let published = if args.rate == 0 {
        println!(
            "holding connections for {}s; measure the server's memory now",
            args.duration
        );
        tokio::time::sleep(Duration::from_secs(args.duration)).await;
        0
    } else {
        let published = publish_load(&args, &shared).await?;
        // Let in-flight frames arrive before the subscribers stop.
        tokio::time::sleep(Duration::from_secs(2)).await;
        published
    };

    stop_tx.send(true).ok();
    let mut latencies = Vec::new();
    while let Some(joined) = subscribers.join_next().await {
        if let Ok(mut samples) = joined {
            latencies.append(&mut samples);
        }
    }

    // Every subscriber of a channel should see every message published to it.
    let expected = published * ready / args.channels as u64;
    Report::new(ready, failed, published, expected, latencies).print();
    Ok(())
}

async fn wait_for_ramp(shared: &Shared, target: usize) {
    loop {
        let done = shared.ready.load(Ordering::Relaxed) + shared.failed.load(Ordering::Relaxed);
        if done >= target as u64 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// One connection: subscribe, then record the latency of every message.
async fn subscriber(
    shared: Arc<Shared>,
    channel: String,
    mut stop: watch::Receiver<bool>,
) -> Vec<u32> {
    let connected = {
        let _permit = shared.ramp.acquire().await;
        subscribe(&shared, &channel).await
    };
    let mut socket = match connected {
        Ok(socket) => {
            shared.ready.fetch_add(1, Ordering::Relaxed);
            socket
        }
        Err(_) => {
            shared.failed.fetch_add(1, Ordering::Relaxed);
            return Vec::new();
        }
    };

    let mut samples = Vec::new();
    let mut sent_at = Vec::new();
    loop {
        tokio::select! {
            _ = stop.changed() => break,
            incoming = socket.next() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    let received = now_micros();
                    let incoming = shared.target.read(text.as_str(), &mut sent_at);
                    let measure_from = shared.measure_from.load(Ordering::Relaxed);
                    for sent in sent_at.drain(..).filter(|sent| *sent >= measure_from) {
                        samples.push(received.saturating_sub(sent).min(u64::from(u32::MAX)) as u32);
                    }
                    if let Some(reply) = incoming.reply {
                        if socket.send(Message::text(reply)).await.is_err() {
                            break;
                        }
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            },
        }
    }
    samples
}

/// Opens a socket and waits until the server confirms the subscription.
async fn subscribe(shared: &Shared, channel: &str) -> anyhow::Result<Socket> {
    let config = WebSocketConfig::default().read_buffer_size(CLIENT_READ_BUFFER_BYTES);
    let (mut socket, _) =
        connect_async_with_config(shared.ws_url.as_str(), Some(config), true).await?;
    for frame in shared.target.subscribe_frames(channel) {
        socket.send(Message::text(frame)).await?;
    }
    let mut ignored = Vec::new();
    loop {
        let message = socket.next().await.context("closed before subscribing")??;
        if let Message::Text(text) = message {
            let incoming = shared.target.read(text.as_str(), &mut ignored);
            if let Some(error) = incoming.error {
                anyhow::bail!("subscribe refused: {error}");
            }
            if let Some(reply) = incoming.reply {
                socket.send(Message::text(reply)).await?;
            }
            if incoming.subscribed {
                return Ok(socket);
            }
        }
    }
}

/// Publishes `rate` messages per second to every channel. Returns the number
/// of accepted publishes.
async fn publish_load(args: &Args, shared: &Shared) -> anyhow::Result<u64> {
    let client = reqwest::Client::new();
    let pad = "x".repeat(args.payload_bytes);
    let mut tick = tokio::time::interval(Duration::from_secs_f64(1.0 / f64::from(args.rate)));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(args.duration);
    let mut published = 0u64;

    println!(
        "publishing {} msg/s to each of {} channel(s) for {}s",
        args.rate, args.channels, args.duration
    );
    shared.measure_from.store(now_micros(), Ordering::Relaxed);
    while tokio::time::Instant::now() < deadline {
        tick.tick().await;
        for index in 0..args.channels {
            let payload = Payload {
                t: now_micros(),
                pad: pad.clone(),
            };
            let response = shared
                .target
                .publish(&client, &args.channel(index), &payload)?
                .send()
                .await
                .context("publish request failed")?;
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            // Some Pusher-protocol servers report a failure with HTTP 200 and
            // an error object in the body.
            let failed = !status.is_success()
                || (args.protocol == Protocol::Pusher && body.contains("\"error\""));
            anyhow::ensure!(!failed, "publish rejected with HTTP {status}: {body}");
            published += 1;
        }
    }
    Ok(published)
}
