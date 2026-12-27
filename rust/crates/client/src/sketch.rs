//! A DDSketch of short latencies: a quantile is within one percent of the true one, in constant space.
use std::time::Duration;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sketch_step;
use sketch_step as step;

const ACCURACY: f64 = 0.01;
const GAMMA: f64 = (1.0 + ACCURACY) / (1.0 - ACCURACY);
/// The last bucket holds everything above about 80 seconds.
const BUCKETS: usize = 912;

/// Bucket `i` holds the latencies in `(GAMMA^(i-1), GAMMA^i]` microseconds, and the first one also everything shorter.
pub(crate) struct Sketch {
    buckets: Vec<u32>,
    count: u64,
}

impl Sketch {
    pub(crate) fn new() -> Self { Self { buckets: vec![0; BUCKETS], count: 0 } }

    pub(crate) fn count(&self) -> u64 { self.count }

    pub(crate) fn add(&mut self, latency: Duration) {
        let micros = (latency.as_secs_f64() * 1e6).max(1.0);
        let index = (micros.ln() / GAMMA.ln()).ceil() as usize;
        if let Some(bucket) = self.buckets.get_mut(step::slot(index, BUCKETS)) {
            *bucket = step::raised(*bucket);
            self.count += 1;
        }
    }

    /// The latency that `quantile` of the samples do not exceed. `None` without samples.
    pub(crate) fn quantile(&self, quantile: f64) -> Option<Duration> {
        let rank = step::rank_within((self.count as f64 * quantile).ceil() as u64, self.count);
        let mut seen = 0;
        let index = self.buckets.iter().position(|bucket| {
            let passed = step::passed(seen, *bucket, rank);
            seen = passed.unwrap_or(seen);
            passed.is_none()
        })?;
        // The point of the bucket that is equally far, in proportion, from both of its ends.
        let micros = GAMMA.powi(step::exponent(index)?) * 2.0 / (1.0 + GAMMA);
        Some(Duration::from_secs_f64(micros / 1e6))
    }

    pub(crate) fn clear(&mut self) {
        self.buckets.fill(0);
        self.count = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_quantile_is_within_the_accuracy_of_the_true_one() {
        let mut sketch = Sketch::new();
        for micros in 1..=10_000 { sketch.add(Duration::from_micros(micros)); }
        for (quantile, truth) in [(0.5, 5_000.0), (0.95, 9_500.0), (0.99, 9_900.0)] {
            let told = sketch.quantile(quantile).unwrap().as_secs_f64() * 1e6;
            assert!((told - truth).abs() <= truth * 0.011, "{quantile}: {told}");
        }
    }

    #[test]
    fn a_latency_outside_the_range_counts_at_its_end() {
        let mut sketch = Sketch::new();
        assert_eq!(sketch.quantile(0.95), None);
        sketch.add(Duration::ZERO);
        sketch.add(Duration::from_secs(100_000));
        assert_eq!(sketch.count(), 2);
        assert!(sketch.quantile(0.5).unwrap() <= Duration::from_micros(1));
        assert!(sketch.quantile(1.0).unwrap() > Duration::from_secs(60));
        sketch.clear();
        assert_eq!((sketch.count(), sketch.quantile(0.95)), (0, None));
    }
}
