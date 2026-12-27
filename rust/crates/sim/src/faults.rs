//! What goes wrong, and how often.
use std::time::Duration;

use logkeeper_keeper::SimDiskFaults;

/// A chance in thousandths.
#[derive(Clone, Copy, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub struct PerMille(u32);

impl PerMille {
    pub const NEVER: Self = Self(0);
    pub const ALWAYS: Self = Self(1000);

    /// `None` above a thousand.
    pub const fn new(thousandths: u32) -> Option<Self> { if thousandths <= 1000 { Some(Self(thousandths)) } else { None } }

    pub const fn get(self) -> u32 { self.0 }
}

/// The faults of the disk under the database. The default has none.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiskFaults {
    /// A write fails and changes nothing.
    pub failed_write: PerMille,
    /// A write fails after a part of it.
    pub torn_write: PerMille,
    pub failed_sync: PerMille,
    pub failed_read: PerMille,
    /// A read or a write reaches another place of the file.
    pub misdirected: PerMille,
    /// The power goes before a sync. The database is down until [`FaultController::restart`](crate::FaultController::restart).
    pub power_loss: PerMille,
    /// A crash leaves a part of a write that was not synced.
    pub crash_tears: PerMille,
    /// A crash keeps a later write and loses an earlier one, where neither was synced.
    pub crash_reorders: PerMille,
    /// An operation takes up to `slow_by` longer.
    pub slow: PerMille,
    pub slow_by: Duration,
}

impl DiskFaults {
    pub(crate) fn on_disk(self) -> SimDiskFaults {
        SimDiskFaults {
            enabled: self != Self::default(),
            fail_before_write_ppm: self.failed_write.0,
            fail_partial_write_ppm: self.torn_write.0,
            fail_before_sync_ppm: self.failed_sync.0,
            fail_on_read_ppm: self.failed_read.0,
            misdirected_io_ppm: self.misdirected.0,
            power_loss_ppm: self.power_loss.0,
            crash_tear_tail_ppm: self.crash_tears.0,
            crash_reorder_ppm: self.crash_reorders.0,
            gray_slow_ppm: self.slow.0,
            slow_delay_us: u64::try_from(self.slow_by.as_micros()).unwrap_or(u64::MAX),
            ..SimDiskFaults::calm()
        }
    }
}

/// The faults between a caller and the database. The default has none.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct LinkFaults {
    /// The call never arrives. The caller cannot tell this from a lost answer.
    pub lost_request: PerMille,
    /// The call is carried out, and nobody hears of it.
    pub lost_answer: PerMille,
    /// The call takes up to `delay` longer.
    pub delayed: PerMille,
    pub delay: Duration,
}

/// The chances of a run. [`FaultController`](crate::FaultController) changes them while it goes on.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FaultProfile {
    pub disk: DiskFaults,
    pub link: LinkFaults,
}

impl FaultProfile {
    /// Nothing fails.
    pub fn calm() -> Self { Self::default() }

    /// Every fault that a sound database survives, each of them now and then.
    pub fn rough() -> Self {
        Self {
            disk: DiskFaults {
                failed_write: PerMille(4), torn_write: PerMille(4), failed_sync: PerMille(4), failed_read: PerMille(4),
                misdirected: PerMille::NEVER, power_loss: PerMille(4), crash_tears: PerMille(450), crash_reorders: PerMille(350),
                slow: PerMille(30), slow_by: Duration::from_millis(15),
            },
            link: LinkFaults {
                lost_request: PerMille(20), lost_answer: PerMille(20), delayed: PerMille(100), delay: Duration::from_millis(50),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_calm_disk_has_no_fault_and_a_chance_ends_at_a_thousand() {
        assert_eq!(DiskFaults::default().on_disk(), SimDiskFaults::calm());
        assert_eq!(PerMille::new(1000), Some(PerMille::ALWAYS));
        assert_eq!(PerMille::new(1001), None);
        assert!(FaultProfile::rough().disk.on_disk().enabled);
    }
}
