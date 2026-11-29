//! Load generator for Fanout.
//!
//! Opens many WebSocket connections, subscribes them across a set of
//! channels, publishes at a fixed rate through the HTTP API and reports
//! delivery and end-to-end latency. With `--rate 0` it only holds the
//! connections open, which is how memory per connection is measured.
//!
//! Latency is the publisher's clock minus the subscriber's clock, so run the
//! generator on one machine (it does both jobs) or keep clocks in sync.

mod report;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Context;
use clap::Parser;
use fanout_protocol::{ClientMsg, ServerFrame};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Semaphore};
use tokio::task::JoinSet;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::report::Report;

/// Load generator for the Fanout realtime gateway.
#[derive(Debug, Clone, Parser)]
#[command(name = "fanout-bench", version, about)]
struct Args {
    /// Base URL of the server.
    #[arg(long, default_value = "http://127.0.0.1:8080")]
    server: String,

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

    /// Connections opened concurrently while ramping up.
    #[arg(long, default_value_t = 200)]
    ramp_concurrency: usize,

    /// Connection token, if the server requires one.
    #[arg(long, env = "FANOUT_TOKEN", hide_env_values = true)]
    token: Option<String>,

    /// Publish API key, if the server requires one.
    #[arg(long, env = "FANOUT_API_KEY", hide_env_values = true)]
    api_key: Option<String>,
}

/// Payload published by the generator.
#[derive(Serialize, Deserialize)]
struct Payload {
    /// Publish time, microseconds since the Unix epoch.
    t: u64,
    /// Padding to reach the requested payload size.
    pad: String,
}

/// Counters shared by every connection task.
#[derive(Default)]
struct Shared {
    ready: AtomicU64,
    failed: AtomicU64,
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as u64)
        .unwrap_or(0)
}

fn channel_name(index: usize) -> String {
    format!("bench:{index}")
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    anyhow::ensure!(args.channels > 0, "--channels must be at least 1");
    anyhow::ensure!(args.connections > 0, "--connections must be at least 1");

    let ws_url = websocket_url(&args)?;
    let shared = Arc::new(Shared::default());
    let (stop_tx, stop_rx) = watch::channel(false);
    let ramp = Arc::new(Semaphore::new(args.ramp_concurrency.max(1)));

    println!(
        "opening {} connections across {} channel(s) on {}",
        args.connections, args.channels, args.server
    );
    let started = std::time::Instant::now();
    let mut subscribers = JoinSet::new();
    for index in 0..args.connections {
        let channel = channel_name(index % args.channels);
        subscribers.spawn(subscriber(
            ws_url.clone(),
            channel,
            shared.clone(),
            ramp.clone(),
            stop_rx.clone(),
        ));
    }

    wait_for_ramp(&shared, args.connections as u64).await;
    let ready = shared.ready.load(Ordering::Relaxed);
    let failed = shared.failed.load(Ordering::Relaxed);
    println!(
        "ramp-up done in {:.1}s: {ready} subscribed, {failed} failed",
        started.elapsed().as_secs_f64()
    );
    anyhow::ensure!(ready > 0, "no connection could subscribe");

    let published = if args.rate == 0 {
        println!(
            "holding connections for {}s; measure the server's memory now",
            args.duration
        );
        tokio::time::sleep(Duration::from_secs(args.duration)).await;
        0
    } else {
        let published = publish_load(&args).await?;
        // Let in-flight frames arrive before the subscribers stop.
        tokio::time::sleep(Duration::from_secs(1)).await;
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

fn websocket_url(args: &Args) -> anyhow::Result<String> {
    let base = args.server.trim_end_matches('/');
    let ws_base = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        anyhow::bail!("--server must start with http:// or https://");
    };
    Ok(match &args.token {
        Some(token) => format!("{ws_base}/v1/ws?token={token}"),
        None => format!("{ws_base}/v1/ws"),
    })
}

async fn wait_for_ramp(shared: &Shared, target: u64) {
    loop {
        let done = shared.ready.load(Ordering::Relaxed) + shared.failed.load(Ordering::Relaxed);
        if done >= target {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One connection: subscribe, then record the latency of every message.
async fn subscriber(
    url: String,
    channel: String,
    shared: Arc<Shared>,
    ramp: Arc<Semaphore>,
    mut stop: watch::Receiver<bool>,
) -> Vec<u32> {
    let mut samples = Vec::new();
    let connected = {
        let _permit = ramp.acquire().await;
        subscribe(&url, &channel).await
    };
    let mut socket = match connected {
        Ok(socket) => {
            shared.ready.fetch_add(1, Ordering::Relaxed);
            socket
        }
        Err(_) => {
            shared.failed.fetch_add(1, Ordering::Relaxed);
            return samples;
        }
    };

    loop {
        tokio::select! {
            _ = stop.changed() => break,
            incoming = socket.next() => match incoming {
                Some(Ok(Message::Text(text))) => {
                    let received = now_micros();
                    if let Some(sent) = publish_time(text.as_str()) {
                        samples.push(received.saturating_sub(sent).min(u32::MAX as u64) as u32);
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            },
        }
    }
    samples
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn subscribe(url: &str, channel: &str) -> anyhow::Result<Socket> {
    let (mut socket, _) = connect_async(url).await?;
    let request = serde_json::to_string(&ClientMsg::Sub {
        ch: channel.to_owned(),
        id: None,
    })?;
    socket.send(Message::text(request)).await?;
    loop {
        let message = socket.next().await.context("closed before sub_ok")??;
        if let Message::Text(text) = message {
            let frame: ServerFrame = serde_json::from_str(text.as_str())?;
            match frame.op.as_str() {
                "sub_ok" => return Ok(socket),
                "err" => anyhow::bail!("subscribe refused: {:?}", frame.msg),
                _ => {}
            }
        }
    }
}

/// Extracts the publish timestamp from a `msg` frame.
fn publish_time(text: &str) -> Option<u64> {
    let frame: ServerFrame = serde_json::from_str(text).ok()?;
    if frame.op != "msg" {
        return None;
    }
    let payload: Payload = serde_json::from_str(frame.data?.get()).ok()?;
    Some(payload.t)
}

/// Publishes `rate` messages per second to every channel. Returns the number
/// of accepted publishes.
async fn publish_load(args: &Args) -> anyhow::Result<u64> {
    let client = reqwest::Client::new();
    let url = format!("{}/v1/publish", args.server.trim_end_matches('/'));
    let pad = "x".repeat(args.payload_bytes);
    let mut tick = tokio::time::interval(Duration::from_secs_f64(1.0 / f64::from(args.rate)));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(args.duration);
    let mut published = 0u64;

    println!(
        "publishing {} msg/s to each of {} channel(s) for {}s",
        args.rate, args.channels, args.duration
    );
    while tokio::time::Instant::now() < deadline {
        tick.tick().await;
        for index in 0..args.channels {
            let body = serde_json::json!({
                "channel": channel_name(index),
                "data": Payload { t: now_micros(), pad: pad.clone() },
            });
            let mut request = client.post(&url).json(&body);
            if let Some(key) = &args.api_key {
                request = request.bearer_auth(key);
            }
            let response = request.send().await.context("publish request failed")?;
            anyhow::ensure!(
                response.status().is_success(),
                "publish rejected with HTTP {}",
                response.status()
            );
            published += 1;
        }
    }
    Ok(published)
}
