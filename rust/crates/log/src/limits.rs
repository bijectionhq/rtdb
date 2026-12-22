//! The cell's limits a node writes its pool's databases under, as the node is configured with them: Logkeeper's head
//! register and segment geneses name none.

use std::time::Duration;

use logkeeper_contract::ClockBounds;
use rtdb_value::error::{Anomaly, Result};

/// Required cell limits in a single unit: writer silence `q` in microseconds, retained byte quota, maximum record
/// size, and configured X-7 clock uncertainty bounds floor.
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
}

impl CellLimits {
    /// Constructs cell limits from a millisecond writer silence window `quiet_ms`.
    pub const fn from_quiet_ms(quiet_ms: u64, quota_bytes: u64, max_record_bytes: usize) -> Self {
        Self {
            quiet_micros: quiet_ms.saturating_mul(1_000),
            quota_bytes,
            max_record_bytes,
            clock_bounds: ClockBounds::DEFAULT,
        }
    }

    /// Sets the configured X-7 clock uncertainty envelope floor on these cell limits.
    pub const fn with_clock_bounds(mut self, clock_bounds: ClockBounds) -> Self {
        self.clock_bounds = clock_bounds;
        self
    }

    /// Standard test defaults (100 ms quiet window, 64 MiB quota, 1 MiB max record).
    pub const TEST_DEFAULT: Self = Self::from_quiet_ms(100, 64 << 20, 1 << 20);

    /// Writer silence `q` as a [`Duration`].
    pub const fn quiet(self) -> Duration { Duration::from_micros(self.quiet_micros) }

    /// Whole milliseconds of writer silence `q` (for Logkeeper APIs expressed in milliseconds).
    pub const fn quiet_ms(self) -> u64 { self.quiet_micros / 1_000 }
}

/// The Logkeeper backstop of a database's unpublished-bytes bound U (SHARD-v2 R59).
///
/// Logkeeper's byte quota is per Logkeeper database and cell-wide, so each shard database of an RTDB database holds the
/// same `cell_quota`; RTDB's escrow of U across the database's shards is the only refusal that reflects U. Admits iff
/// `cell_quota >= unpublished`, so Logkeeper never refuses a write before the escrow does; refuses
/// `rtdb.log/quota-below-unpublished` otherwise. Pure: every seam that sets either side calls it (a node's start, a
/// database's writer open, a shard database's seat).
pub fn backstop(cell_quota: u64, unpublished: u64) -> Result<()> {
    if cell_quota >= unpublished {
        return Ok(());
    }
    Err(Anomaly::from_code(crate::errors::QUOTA_BELOW_UNPUBLISHED, format!(
        "The cell's per-database quota of {cell_quota} bytes is below the database's unpublished-bytes bound of {unpublished}: \
         Logkeeper would refuse writes before the escrow of that bound does",
    )))
}

/// The bytes a writer's own segment holds when it comes due to roll: a quarter of the retained byte `quota`, and at least
/// one byte. The keepers release a log one whole segment at a time, and client appends stop at three quarters of the quota
/// (`LogAppend::Client`), so a segment has to end well before that for its bytes to be released while clients write.
pub const fn roll_bytes(quota: u64) -> u64 { if quota < 4 { 1 } else { quota / 4 } }

/// How long before its segment's lifetime a writer rolls: a writer tick and as much again as a margin. Logkeeper refuses a
/// segment's appends `Expired` once it reaches its lifetime, so a writer that rolled only then would have its writes
/// refused until the next tick rolled it.
pub const ROLL_LEAD: Duration = Duration::from_secs(2);

/// [`ROLL_LEAD`] for a segment of `lifetime`, at most a quarter of it.
pub fn roll_lead(lifetime: Duration) -> Duration { ROLL_LEAD.min(lifetime / 4) }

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
    fn from_quiet_ms_converts_to_microseconds_without_overflow() {
        let limits = CellLimits::from_quiet_ms(5_000, 1 << 30, 1 << 20);
        assert_eq!(limits.quiet_micros, 5_000_000);
        assert_eq!(limits.quota_bytes, 1 << 30);
        assert_eq!(limits.max_record_bytes, 1 << 20);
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
