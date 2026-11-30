//! Result of one run: printed for people, and optionally appended to a file
//! as one JSON object per line for scripts that aggregate several runs.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::Path;

use anyhow::Context;
use serde::Serialize;

use crate::publish::Published;

/// What was asked of the run.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Setup {
    /// Free-form labels given with `--tag`, such as the server's name.
    pub(crate) tags: BTreeMap<String, String>,
    pub(crate) protocol: String,
    pub(crate) connections: usize,
    pub(crate) channels: usize,
    /// Channels each connection subscribes to.
    pub(crate) subscriptions: usize,
    /// Messages per second published to each channel.
    pub(crate) rate: u32,
    pub(crate) duration_s: u64,
    pub(crate) payload_bytes: usize,
}

/// Aggregated outcome of one benchmark run. Times are in milliseconds.
#[derive(Debug, Serialize)]
pub(crate) struct Report {
    #[serde(flatten)]
    setup: Setup,
    subscribed: u64,
    failed_connections: u64,
    publishes_scheduled: u64,
    publishes_accepted: u64,
    publishes_failed: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    publish_error: Option<String>,
    publish_p50_ms: Option<f64>,
    publish_p99_ms: Option<f64>,
    publish_max_in_flight: usize,
    /// Furthest a publish was sent behind schedule. More than a few
    /// milliseconds means the generator or the publish API could not keep up.
    publish_worst_lag_ms: f64,
    deliveries_expected: u64,
    deliveries_received: u64,
    deliveries_lost: u64,
    latency_p50_ms: Option<f64>,
    latency_p90_ms: Option<f64>,
    latency_p99_ms: Option<f64>,
    latency_p999_ms: Option<f64>,
    latency_max_ms: Option<f64>,
}

/// Value at quantile `q` (0.0 to 1.0) of ascending `micros`, in milliseconds.
fn quantile_ms(micros: &[u32], q: f64) -> Option<f64> {
    let last = micros.len().checked_sub(1)?;
    let index = ((last as f64) * q).round() as usize;
    Some(f64::from(micros[index.min(last)]) / 1000.0)
}

impl Report {
    /// Builds the report. `latencies` are end-to-end delivery times in
    /// microseconds, in any order.
    pub(crate) fn new(
        setup: Setup,
        subscribed: u64,
        failed_connections: u64,
        published: Published,
        mut latencies: Vec<u32>,
    ) -> Self {
        latencies.sort_unstable();
        // Every subscriber of a channel should see every message accepted
        // for it; subscriptions are spread evenly over the channels.
        let per_channel = subscribed * setup.subscriptions as u64 / setup.channels.max(1) as u64;
        let expected = published.accepted * per_channel;
        let received = latencies.len() as u64;
        Self {
            subscribed,
            failed_connections,
            publishes_scheduled: published.scheduled,
            publishes_accepted: published.accepted,
            publishes_failed: published.failed,
            publish_error: published.first_error,
            publish_p50_ms: quantile_ms(&published.round_trips, 0.50),
            publish_p99_ms: quantile_ms(&published.round_trips, 0.99),
            publish_max_in_flight: published.max_in_flight,
            publish_worst_lag_ms: published.worst_lag.as_secs_f64() * 1000.0,
            deliveries_expected: expected,
            deliveries_received: received,
            deliveries_lost: expected.saturating_sub(received),
            latency_p50_ms: quantile_ms(&latencies, 0.50),
            latency_p90_ms: quantile_ms(&latencies, 0.90),
            latency_p99_ms: quantile_ms(&latencies, 0.99),
            latency_p999_ms: quantile_ms(&latencies, 0.999),
            latency_max_ms: quantile_ms(&latencies, 1.0),
            setup,
        }
    }

    pub(crate) fn print(&self) {
        println!("\n--- result ---");
        println!("connections subscribed : {}", self.subscribed);
        println!("connections failed     : {}", self.failed_connections);
        if self.publishes_scheduled == 0 {
            return;
        }
        println!("publishes scheduled    : {}", self.publishes_scheduled);
        println!("publishes accepted     : {}", self.publishes_accepted);
        println!("publishes failed       : {}", self.publishes_failed);
        if let Some(error) = &self.publish_error {
            println!("first publish failure  : {error}");
        }
        for (label, value) in [("p50", self.publish_p50_ms), ("p99", self.publish_p99_ms)] {
            if let Some(ms) = value {
                println!("publish answer {label}     : {ms:.2} ms");
            }
        }
        println!("publishes in flight max: {}", self.publish_max_in_flight);
        println!(
            "publish behind schedule: {:.2} ms at worst",
            self.publish_worst_lag_ms
        );

        let lost_pct = if self.deliveries_expected == 0 {
            0.0
        } else {
            self.deliveries_lost as f64 * 100.0 / self.deliveries_expected as f64
        };
        println!("deliveries expected    : {}", self.deliveries_expected);
        println!("deliveries received    : {}", self.deliveries_received);
        println!(
            "deliveries lost        : {} ({lost_pct:.3}%)",
            self.deliveries_lost
        );
        for (label, value) in [
            ("p50  ", self.latency_p50_ms),
            ("p90  ", self.latency_p90_ms),
            ("p99  ", self.latency_p99_ms),
            ("p99.9", self.latency_p999_ms),
            ("max  ", self.latency_max_ms),
        ] {
            if let Some(ms) = value {
                println!("latency {label}          : {ms:.2} ms");
            }
        }
    }

    /// Appends the report to `path` as one line of JSON.
    pub(crate) fn append_to(&self, path: &Path) -> anyhow::Result<()> {
        let line = serde_json::to_string(self).context("cannot encode the report")?;
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("cannot open {}", path.display()))?;
        writeln!(file, "{line}").with_context(|| format!("cannot write {}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    fn setup(channels: usize) -> Setup {
        Setup {
            tags: BTreeMap::from([("server".to_owned(), "tickcast".to_owned())]),
            protocol: "tickcast".to_owned(),
            connections: 4,
            channels,
            subscriptions: 1,
            rate: 1,
            duration_s: 1,
            payload_bytes: 100,
        }
    }

    #[test]
    fn quantiles_come_from_sorted_samples() {
        let sorted = [1000, 2000, 3000, 4000];
        assert_eq!(quantile_ms(&sorted, 0.0), Some(1.0));
        assert_eq!(quantile_ms(&sorted, 1.0), Some(4.0));
        assert_eq!(quantile_ms(&sorted, 0.5), Some(3.0));
        assert_eq!(quantile_ms(&[], 0.5), None);
    }

    #[test]
    fn expected_deliveries_follow_accepted_publishes_and_subscribers() {
        let published = Published {
            scheduled: 10,
            accepted: 8,
            failed: 2,
            worst_lag: Duration::from_millis(3),
            ..Published::default()
        };
        // 4 subscribers over 2 channels: every accepted publish reaches 2.
        let report = Report::new(setup(2), 4, 0, published, vec![4000, 1000, 3000, 2000]);

        assert_eq!(report.deliveries_expected, 16);
        assert_eq!(report.deliveries_received, 4);
        assert_eq!(report.deliveries_lost, 12);
        assert_eq!(report.latency_max_ms, Some(4.0));
        assert_eq!(report.publish_worst_lag_ms, 3.0);
    }

    #[test]
    fn report_serializes_as_one_flat_object() {
        let report = Report::new(setup(1), 4, 0, Published::default(), Vec::new());
        let value = serde_json::to_value(&report).expect("encodes");

        assert_eq!(value["tags"]["server"], "tickcast");
        assert_eq!(value["connections"], 4);
        assert_eq!(value["deliveries_expected"], 0);
        assert!(value["latency_p50_ms"].is_null());
        assert!(value.get("publish_error").is_none());
    }
}
