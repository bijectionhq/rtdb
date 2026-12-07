//! The cell's limits a node writes its pool's databases under, as the node is configured with them: Logkeeper's head
//! register and segment geneses name none.

use std::time::Duration;

/// Required cell limits in a single unit: writer silence `q` in microseconds, retained byte quota, and maximum record
/// size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CellLimits {
    /// `q`: how long keepers wait on a silent writer before admitting another's fence, in microseconds. Writers and
    /// keepers share it.
    pub quiet_micros: u64,
    /// The retained bytes one database may hold.
    pub quota_bytes: u64,
    /// The largest record a database appends.
    pub max_record_bytes: usize,
}

impl CellLimits {
    /// Constructs cell limits from a millisecond writer silence window `quiet_ms`.
    pub const fn from_quiet_ms(quiet_ms: u64, quota_bytes: u64, max_record_bytes: usize) -> Self {
        Self {
            quiet_micros: quiet_ms.saturating_mul(1_000),
            quota_bytes,
            max_record_bytes,
        }
    }

    /// Standard test defaults (100 ms quiet window, 64 MiB quota, 1 MiB max record).
    pub const TEST_DEFAULT: Self = Self::from_quiet_ms(100, 64 << 20, 1 << 20);

    /// Writer silence `q` as a [`Duration`].
    pub const fn quiet(self) -> Duration { Duration::from_micros(self.quiet_micros) }

    /// Whole milliseconds of writer silence `q` (for Logkeeper APIs expressed in milliseconds).
    pub const fn quiet_ms(self) -> u64 { self.quiet_micros / 1_000 }
}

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
    fn from_quiet_ms_converts_to_microseconds_without_overflow() {
        let limits = CellLimits::from_quiet_ms(5_000, 1 << 30, 1 << 20);
        assert_eq!(limits.quiet_micros, 5_000_000);
        assert_eq!(limits.quota_bytes, 1 << 30);
        assert_eq!(limits.max_record_bytes, 1 << 20);
        assert_eq!(CellLimits::from_quiet_ms(u64::MAX, 1, 1).quiet_micros, u64::MAX);
    }
}
