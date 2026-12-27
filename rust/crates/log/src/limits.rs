//! The cell's limits a node writes its pool's databases under, as the node is configured with them: Logkeeper's head
//! register and segment geneses name none.

use std::time::Duration;

use logkeeper_law::ClockBounds;
use rtdb_value::error::{Anomaly, Result};

#[path = "roll_lead_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roll_lead_step;

/// Required cell limits in a single unit: writer silence `q` in microseconds, retained byte quota, maximum record
/// size, configured X-7 clock uncertainty bounds floor, and whose word about a destroyed keeper store counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellLimits {
    /// `q`: how long keepers wait on a silent writer before admitting another's fence, in microseconds. Writers and
    /// keepers share it.
    pub quiet_micros: u64,
    /// The retained bytes one database may hold.
    pub quota_bytes: u64,
    /// The largest record a database appends.
    pub max_record_bytes: usize,
    /// Configured X-7 clock uncertainty envelope floor (`ClockBounds`), joined with authenticated keeper bounds.
    pub clock_bounds: ClockBounds,
    /// The Ed25519 public key of the operator who says that a keeper's store was destroyed. Without it no such word counts.
    pub operator_key: Option<[u8; 32]>,
}

impl CellLimits {
    /// Constructs cell limits from a millisecond writer silence window `quiet_ms`.
    pub const fn from_quiet_ms(quiet_ms: u64, quota_bytes: u64, max_record_bytes: usize) -> Self {
        Self {
            quiet_micros: crate::segment_step::silence_micros(quiet_ms),
            quota_bytes,
            max_record_bytes,
            clock_bounds: ClockBounds::DEFAULT,
            operator_key: None,
        }
    }

    /// Sets the configured X-7 clock uncertainty envelope floor on these cell limits.
    pub const fn with_clock_bounds(mut self, clock_bounds: ClockBounds) -> Self {
        self.clock_bounds = clock_bounds;
        self
    }

    pub const fn with_operator_key(mut self, operator_key: Option<[u8; 32]>) -> Self {
        self.operator_key = operator_key;
        self
    }

    /// Standard test defaults (100 ms quiet window, 64 MiB quota, 1 MiB max record).
    pub const TEST_DEFAULT: Self = Self::from_quiet_ms(100, 64 << 20, 1 << 20);

    /// Writer silence `q` as a [`Duration`].
    pub const fn quiet(self) -> Duration { Duration::from_micros(self.quiet_micros) }

    /// Whole milliseconds of writer silence `q` (for Logkeeper APIs expressed in milliseconds).
    pub const fn quiet_ms(self) -> u64 { crate::segment_step::silence_millis(self.quiet_micros) }
}

/// The Logkeeper backstop of a database's unpublished-bytes bound U (SHARD-v2 R59).
///
/// Logkeeper's byte quota is per Logkeeper database and cell-wide, so each shard database of an RTDB database holds the
/// same `cell_quota`; RTDB's escrow of U across the database's shards is the only refusal that reflects U. Admits iff
/// `cell_quota >= unpublished`, so Logkeeper never refuses a write before the escrow does; refuses
/// `rtdb.log/quota-below-unpublished` otherwise. Pure: every seam that sets either side calls it (a node's start, a
/// database's writer open, a shard database's seat).
pub fn backstop(cell_quota: u64, unpublished: u64) -> Result<()> {
    if crate::segment_step::covers_escrow(cell_quota, unpublished) {
        return Ok(());
    }
    Err(Anomaly::from_code(crate::errors::QUOTA_BELOW_UNPUBLISHED, format!(
        "The cell's per-database quota of {cell_quota} bytes is below the database's unpublished-bytes bound of {unpublished}: \
         Logkeeper would refuse writes before the escrow of that bound does",
    )))
}

pub use crate::segment_step::roll_bytes;

/// How long before its segment's lifetime a writer rolls: a writer tick and as much again as a margin. Logkeeper refuses a
/// segment's appends `Expired` once it reaches its lifetime, so a writer that rolled only then would have its writes
/// refused until the next tick rolled it.
pub const ROLL_LEAD: Duration = Duration::from_secs(2);

/// [`ROLL_LEAD`] for a segment of `lifetime`, at most a quarter of it.
pub fn roll_lead(lifetime: Duration) -> Duration {
    let (seconds, nanos) = roll_lead_step::lead(whole(ROLL_LEAD), whole(lifetime));
    Duration::new(seconds, nanos)
}

/// The whole seconds of a span and the nanoseconds beside them.
fn whole(span: Duration) -> (u64, u32) { (span.as_secs(), span.subsec_nanos()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_segment_comes_due_at_a_quarter_of_the_quota_and_never_at_zero_bytes() {
        assert_eq!(roll_bytes(1 << 30), 256 << 20);
        assert_eq!(roll_bytes(7), 1);
        for tiny in 0..4 { assert_eq!(roll_bytes(tiny), 1); }
        assert_eq!(roll_bytes(u64::MAX), u64::MAX / 4);
    }

    #[test]
    fn a_writer_rolls_two_seconds_early_and_never_before_the_last_quarter() {
        let nanos = Duration::from_nanos;
        for lifetime in [nanos(0), nanos(3), nanos(4), nanos(7_999_999_999), nanos(8_000_000_000), nanos(8_000_000_001),
            Duration::from_millis(1_500), Duration::from_secs(5), Duration::MAX]
        {
            assert_eq!(roll_lead(lifetime), ROLL_LEAD.min(lifetime / 4), "{lifetime:?}");
        }
    }

    #[test]
    fn from_quiet_ms_converts_to_microseconds_without_overflow() {
        let limits = CellLimits::from_quiet_ms(5_000, 1 << 30, 1 << 20);
        assert_eq!(limits.quiet_micros, 5_000_000);
        assert_eq!(limits.quota_bytes, 1 << 30);
        assert_eq!(limits.max_record_bytes, 1 << 20);
        let last = u64::MAX / 1_000;
        assert_eq!(CellLimits::from_quiet_ms(last, 1, 1).quiet_ms(), last);
        assert_eq!(CellLimits::from_quiet_ms(last + 1, 1, 1).quiet_ms(), last);
        assert_eq!(CellLimits::from_quiet_ms(u64::MAX, 1, 1).quiet_micros, u64::MAX);
    }

    /// SHARD-v2 R59: the backstop admits a quota at or above U and refuses one below it, whichever side moved: a database
    /// opening, the cell quota lowered under an open database's U, or a database's U raised past the quota.
    #[test]
    fn the_backstop_admits_a_quota_at_or_above_the_unpublished_bound_only() {
        let quota = 64 << 20;
        assert!(backstop(quota, quota).is_ok(), "open: U equal to the quota");
        assert!(backstop(quota, 16 << 20).is_ok(), "open: U below the quota");
        let lowered = backstop(quota - 1, quota).unwrap_err();
        assert_eq!(lowered.code.name, crate::errors::QUOTA_BELOW_UNPUBLISHED.name, "the quota lowered under U");
        let raised = backstop(quota, quota + 1).unwrap_err();
        assert_eq!(raised.code.name, crate::errors::QUOTA_BELOW_UNPUBLISHED.name, "U raised past the quota");
        assert!(backstop(0, u64::MAX).is_err() && backstop(u64::MAX, u64::MAX).is_ok(), "the bounds of u64");
    }
}
