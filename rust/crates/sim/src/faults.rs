//! What goes wrong, and how often.
#![allow(unexpected_cfgs)]

#[cfg(not(verus_keep_ghost))]
use std::time::Duration;
#[cfg(verus_keep_ghost)]
use {crate::Duration, vstd::prelude::*};

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: sim_values = RTDB.Serve.SimValues.admissible
pub open spec fn valid_chance(value: u32) -> bool { value <= 1000 }

// lean-link: sim_values = RTDB.Serve.SimValues.delay
pub open spec fn delay_micros(micros: u128) -> u64 {
    if micros <= u64::MAX { micros as u64 } else { u64::MAX }
}

impl PerMille {
    pub closed spec fn amount(self) -> u32 { self.0 }
}
}

use logkeeper_keeper::SimDiskFaults;

/// A chance in thousandths.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Ord, PartialOrd))]
pub struct PerMille(
    #[cfg(not(verus_keep_ghost))] u32,
    #[cfg(verus_keep_ghost)] pub u32,
);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PerMille {
    pub const NEVER: Self = Self(0);
    pub const ALWAYS: Self = Self(1000);

    /// `None` above a thousand.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out {
            Some(chance) => valid_chance(thousandths) && chance.amount() == thousandths,
            None => !valid_chance(thousandths),
        },
    ))]
    pub const fn new(thousandths: u32) -> Option<Self> { if thousandths <= 1000 { Some(Self(thousandths)) } else { None } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.amount()))]
    pub const fn get(self) -> u32 { self.0 }
}

/// The faults of the disk under the database. The default has none.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.enabled == (self.failed_write.amount() != 0
                || self.torn_write.amount() != 0
                || self.failed_sync.amount() != 0
                || self.failed_read.amount() != 0
                || self.misdirected.amount() != 0
                || self.power_loss.amount() != 0
                || self.crash_tears.amount() != 0
                || self.crash_reorders.amount() != 0
                || self.slow.amount() != 0 || self.slow_by.0 != 0),
            out.fail_before_write_ppm == self.failed_write.amount(),
            out.fail_partial_write_ppm == self.torn_write.amount(),
            out.fail_before_sync_ppm == self.failed_sync.amount(),
            out.fail_on_read_ppm == self.failed_read.amount(),
            out.misdirected_io_ppm == self.misdirected.amount(),
            out.power_loss_ppm == self.power_loss.amount(),
            out.crash_tear_tail_ppm == self.crash_tears.amount(),
            out.crash_reorder_ppm == self.crash_reorders.amount(),
            out.gray_slow_ppm == self.slow.amount(),
            out.slow_delay_us == delay_micros(self.slow_by.0 / 1000),
            out.read_max_delay_us == 50,
            out.write_max_delay_us == 100,
            out.sync_max_delay_us == 200,
    ))]
    pub(crate) fn on_disk(self) -> SimDiskFaults {
        SimDiskFaults {
            enabled: self != FaultProfile::calm().disk,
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
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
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
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub struct FaultProfile {
    pub disk: DiskFaults,
    pub link: LinkFaults,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FaultProfile {
    /// Nothing fails.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.disk.failed_write.amount() == 0,
            out.disk.torn_write.amount() == 0,
            out.disk.failed_sync.amount() == 0,
            out.disk.failed_read.amount() == 0,
            out.disk.misdirected.amount() == 0,
            out.disk.power_loss.amount() == 0,
            out.disk.crash_tears.amount() == 0,
            out.disk.crash_reorders.amount() == 0,
            out.disk.slow.amount() == 0,
            out.disk.slow_by.0 == 0,
            out.link.lost_request.amount() == 0,
            out.link.lost_answer.amount() == 0,
            out.link.delayed.amount() == 0,
            out.link.delay.0 == 0,
    ))]
    pub fn calm() -> Self {
        Self {
            disk: DiskFaults {
                failed_write: PerMille::NEVER, torn_write: PerMille::NEVER, failed_sync: PerMille::NEVER,
                failed_read: PerMille::NEVER, misdirected: PerMille::NEVER, power_loss: PerMille::NEVER,
                crash_tears: PerMille::NEVER, crash_reorders: PerMille::NEVER, slow: PerMille::NEVER,
                slow_by: Duration::ZERO,
            },
            link: LinkFaults {
                lost_request: PerMille::NEVER, lost_answer: PerMille::NEVER, delayed: PerMille::NEVER, delay: Duration::ZERO,
            },
        }
    }

    /// Every fault that a sound database survives, each of them now and then.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.disk.failed_write.amount() == 4,
            out.disk.torn_write.amount() == 4,
            out.disk.failed_sync.amount() == 4,
            out.disk.failed_read.amount() == 4,
            out.disk.misdirected.amount() == 0,
            out.disk.power_loss.amount() == 4,
            out.disk.crash_tears.amount() == 450,
            out.disk.crash_reorders.amount() == 350,
            out.disk.slow.amount() == 30,
            out.disk.slow_by.0 == 15 * 1_000_000,
            out.link.lost_request.amount() == 20,
            out.link.lost_answer.amount() == 20,
            out.link.delayed.amount() == 100,
            out.link.delay.0 == 50 * 1_000_000,
    ))]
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
        assert_eq!(FaultProfile::calm(), FaultProfile::default());
        assert_eq!(DiskFaults::default().on_disk(), SimDiskFaults::calm());
        assert_eq!(PerMille::new(1000), Some(PerMille::ALWAYS));
        assert_eq!(PerMille::new(1001), None);
        assert!(FaultProfile::rough().disk.on_disk().enabled);
    }
}
