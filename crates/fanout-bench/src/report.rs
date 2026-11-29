//! Result summary printed at the end of a run.

/// Aggregated outcome of one benchmark run.
pub(crate) struct Report {
    subscribed: u64,
    failed: u64,
    published: u64,
    expected: u64,
    /// End-to-end latencies in microseconds, sorted ascending.
    latencies: Vec<u32>,
}

impl Report {
    pub(crate) fn new(
        subscribed: u64,
        failed: u64,
        published: u64,
        expected: u64,
        mut latencies: Vec<u32>,
    ) -> Self {
        latencies.sort_unstable();
        Self {
            subscribed,
            failed,
            published,
            expected,
            latencies,
        }
    }

    /// Latency at quantile `q` (0.0 to 1.0) in milliseconds.
    fn quantile_ms(&self, q: f64) -> Option<f64> {
        let last = self.latencies.len().checked_sub(1)?;
        let index = ((last as f64) * q).round() as usize;
        Some(f64::from(self.latencies[index.min(last)]) / 1000.0)
    }

    pub(crate) fn print(&self) {
        println!("\n--- result ---");
        println!("connections subscribed : {}", self.subscribed);
        println!("connections failed     : {}", self.failed);
        if self.published == 0 {
            return;
        }
        let received = self.latencies.len() as u64;
        let lost = self.expected.saturating_sub(received);
        let lost_pct = if self.expected == 0 {
            0.0
        } else {
            lost as f64 * 100.0 / self.expected as f64
        };
        println!("messages published     : {}", self.published);
        println!("deliveries expected    : {}", self.expected);
        println!("deliveries received    : {received}");
        println!("deliveries lost        : {lost} ({lost_pct:.3}%)");
        for (label, q) in [("p50", 0.50), ("p90", 0.90), ("p99", 0.99), ("max", 1.0)] {
            if let Some(ms) = self.quantile_ms(q) {
                println!("latency {label}            : {ms:.2} ms");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantiles_come_from_sorted_samples() {
        let report = Report::new(1, 0, 1, 4, vec![4000, 1000, 3000, 2000]);
        assert_eq!(report.quantile_ms(0.0), Some(1.0));
        assert_eq!(report.quantile_ms(1.0), Some(4.0));
        assert_eq!(report.quantile_ms(0.5), Some(3.0));
    }

    #[test]
    fn empty_run_has_no_quantiles() {
        let report = Report::new(0, 0, 0, 0, Vec::new());
        assert_eq!(report.quantile_ms(0.5), None);
    }
}
