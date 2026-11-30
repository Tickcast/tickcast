//! Open-loop publisher.
//!
//! Every publish has a scheduled time that depends only on the target rate,
//! and it is sent at that time whether or not earlier publishes have been
//! answered. The payload carries the scheduled time, so the latency a
//! subscriber reports includes any time the message spent waiting to be sent.
//!
//! A publisher that waits for each answer before sending the next would slow
//! down with the server and hide exactly the delays a benchmark is looking
//! for: a server that takes 200 ms to accept a publish would be offered five
//! messages a second and look healthy.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::target::{Payload, Protocol, Target};

/// How long to wait for answers still outstanding after the last publish.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

/// What to publish.
pub(crate) struct Plan {
    /// Channels to publish to, in turn.
    pub(crate) channels: Vec<String>,
    /// Messages per second for each channel.
    pub(crate) rate: u32,
    /// How long to publish for.
    pub(crate) duration: Duration,
    /// Padding in each payload, in bytes.
    pub(crate) payload_bytes: usize,
    /// Publishes that may be waiting for an answer at once. At this limit
    /// the publisher waits and falls behind its schedule.
    pub(crate) max_in_flight: usize,
}

/// What happened to the publishes of one run.
#[derive(Debug, Default)]
pub(crate) struct Published {
    /// Publishes the plan called for.
    pub(crate) scheduled: u64,
    /// Publishes the server accepted.
    pub(crate) accepted: u64,
    /// Publishes that were refused, failed or never answered.
    pub(crate) failed: u64,
    /// The first failure, as an example.
    pub(crate) first_error: Option<String>,
    /// Time from sending each accepted publish to its answer, in microseconds.
    pub(crate) round_trips: Vec<u32>,
    /// Most publishes waiting for an answer at one moment.
    pub(crate) max_in_flight: usize,
    /// Furthest any publish was sent behind its scheduled time.
    pub(crate) worst_lag: Duration,
}

impl Published {
    fn record(&mut self, outcome: Result<Duration, String>) {
        match outcome {
            Ok(round_trip) => {
                self.accepted += 1;
                let micros = round_trip.as_micros().min(u128::from(u32::MAX));
                self.round_trips.push(micros as u32);
            }
            Err(error) => {
                self.failed += 1;
                self.first_error.get_or_insert(error);
            }
        }
    }
}

/// Publishes according to `plan`. `started` is called with the wall-clock
/// time, in microseconds since the epoch, that the schedule starts from.
pub(crate) async fn run(
    target: &Target,
    plan: &Plan,
    now_micros: fn() -> u64,
    started: impl FnOnce(u64),
) -> anyhow::Result<Published> {
    let client = reqwest::Client::builder()
        .tcp_nodelay(true)
        .build()
        .context("cannot build the HTTP client")?;
    let pad = "x".repeat(plan.payload_bytes);
    let per_second = u64::from(plan.rate) * plan.channels.len() as u64;
    let gap = Duration::from_secs_f64(1.0 / per_second as f64);
    let total = (per_second as f64 * plan.duration.as_secs_f64()).round() as u64;
    let in_flight = Arc::new(Semaphore::new(plan.max_in_flight));
    let pusher = target.protocol == Protocol::Pusher;

    let mut published = Published {
        scheduled: total,
        ..Published::default()
    };
    let mut answers = JoinSet::new();
    let start = Instant::now();
    let start_wall = now_micros();
    started(start_wall);

    for n in 0..total {
        let due = gap.mul_f64(n as f64);
        tokio::time::sleep_until(start + due).await;
        let slot = in_flight
            .clone()
            .acquire_owned()
            .await
            .context("publish limiter closed")?;
        published.worst_lag = published.worst_lag.max(start.elapsed().saturating_sub(due));
        let waiting = plan.max_in_flight - in_flight.available_permits();
        published.max_in_flight = published.max_in_flight.max(waiting);

        let channel = &plan.channels[(n % plan.channels.len() as u64) as usize];
        let payload = Payload {
            t: start_wall + due.as_micros() as u64,
            pad: pad.clone(),
        };
        let request = target.publish(&client, channel, &payload)?;
        answers.spawn(async move {
            let sent = Instant::now();
            let outcome = send(request, pusher).await;
            drop(slot);
            outcome.map(|()| sent.elapsed())
        });
        // Collect what has finished so the set does not grow with the run.
        while let Some(joined) = answers.try_join_next() {
            published.record(joined.unwrap_or_else(|error| Err(error.to_string())));
        }
    }

    let drain = async {
        while let Some(joined) = answers.join_next().await {
            published.record(joined.unwrap_or_else(|error| Err(error.to_string())));
        }
    };
    if tokio::time::timeout(DRAIN_TIMEOUT, drain).await.is_err() {
        let unanswered = answers.len() as u64;
        answers.abort_all();
        published.failed += unanswered;
        published
            .first_error
            .get_or_insert_with(|| format!("no answer within {DRAIN_TIMEOUT:?}"));
    }
    published.round_trips.sort_unstable();
    Ok(published)
}

async fn send(request: reqwest::RequestBuilder, pusher: bool) -> Result<(), String> {
    let response = request
        .send()
        .await
        .map_err(|error| format!("publish request failed: {error}"))?;
    let status = response.status();
    let body = response.text().await.unwrap_or_default();
    // Some Pusher-protocol servers report a failure with HTTP 200 and an
    // error object in the body.
    if !status.is_success() || (pusher && body.contains("\"error\"")) {
        return Err(format!("publish rejected with HTTP {status}: {body}"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// A publish API that takes `delay` to answer every request with `status`.
    async fn server(delay: Duration, status: &'static str) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut chunk = [0u8; 4096];
                    loop {
                        // A whole request is the header, then the body its
                        // content-length announces.
                        let complete = request
                            .windows(4)
                            .position(|window| window == b"\r\n\r\n")
                            .is_some_and(|header_end| {
                                let header = String::from_utf8_lossy(&request[..header_end]);
                                let body_len = header
                                    .lines()
                                    .filter_map(|line| line.split_once(':'))
                                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                                    .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                                    .unwrap_or(0);
                                request.len() >= header_end + 4 + body_len
                            });
                        if complete {
                            request.clear();
                            // The pause is the slow server being simulated.
                            tokio::time::sleep(delay).await;
                            let answer =
                                format!("HTTP/1.1 {status}\r\ncontent-length: 2\r\n\r\n{{}}");
                            if socket.write_all(answer.as_bytes()).await.is_err() {
                                return;
                            }
                            continue;
                        }
                        match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => request.extend_from_slice(&chunk[..read]),
                        }
                    }
                });
            }
        });
        addr
    }

    fn target(addr: SocketAddr) -> Target {
        Target {
            protocol: Protocol::Tickcast,
            server: format!("http://{addr}"),
            token: None,
            api_key: None,
            app_id: "app-id".into(),
            app_key: "app-key".into(),
            app_secret: "app-secret".into(),
        }
    }

    fn plan(rate: u32, millis: u64, max_in_flight: usize) -> Plan {
        Plan {
            channels: vec!["a".into(), "b".into()],
            rate,
            duration: Duration::from_millis(millis),
            payload_bytes: 10,
            max_in_flight,
        }
    }

    #[tokio::test]
    async fn publishes_keep_their_schedule_when_the_server_answers_slowly() {
        let addr = server(Duration::from_millis(300), "200 OK").await;
        let mut started_at = 0;

        // 20 publishes, 50 ms apart, each answered after 300 ms.
        let published = run(
            &target(addr),
            &plan(10, 1000, 64),
            || 5_000_000,
            |from| {
                started_at = from;
            },
        )
        .await
        .expect("runs");

        assert_eq!(started_at, 5_000_000);
        assert_eq!(
            (published.scheduled, published.accepted, published.failed),
            (20, 20, 0)
        );
        // A publisher that waited for each answer would never have two out.
        assert!(published.max_in_flight >= 3, "{published:?}");
        assert!(
            published.worst_lag < Duration::from_millis(250),
            "{published:?}"
        );
        assert!(published
            .round_trips
            .iter()
            .all(|micros| *micros >= 300_000));
    }

    #[tokio::test]
    async fn publisher_reports_falling_behind_at_the_in_flight_limit() {
        let addr = server(Duration::from_millis(100), "200 OK").await;

        // 10 publishes scheduled over half a second need a full second when
        // only one may be waiting for its answer.
        let published = run(&target(addr), &plan(10, 500, 1), || 0, |_| {})
            .await
            .expect("runs");

        assert_eq!((published.accepted, published.max_in_flight), (10, 1));
        assert!(
            published.worst_lag > Duration::from_millis(200),
            "{published:?}"
        );
    }

    #[tokio::test]
    async fn refused_publishes_are_counted_not_fatal() {
        let addr = server(Duration::ZERO, "500 Internal Server Error").await;

        let published = run(&target(addr), &plan(10, 200, 8), || 0, |_| {})
            .await
            .expect("runs");

        assert_eq!((published.accepted, published.failed), (0, 4));
        let error = published.first_error.expect("an example failure");
        assert!(error.contains("500"), "{error}");
    }
}
