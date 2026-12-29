//! What goes wrong, and how often.
#![allow(unexpected_cfgs)]

use crate::Duration;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: sim_values = RTDB.Serve.SimValues.admissible
pub open spec fn valid_chance(value: u32) -> bool { value <= 1000 }

impl PerMille {
    pub closed spec fn amount(self) -> u32 { self.0 }
}

impl DiskFaults {
    pub open spec fn applied(self, rates: rtdb_embedded::DiskFaults) -> bool {
        rates.failed_write == self.failed_write.amount()
        && rates.partial_write == self.torn_write.amount()
        && rates.failed_sync == self.failed_sync.amount()
        && rates.power_loss == self.power_loss.amount()
        && rates.failed_read == self.failed_read.amount()
        && rates.misdirected == self.misdirected.amount()
        && rates.torn_by_crash == self.crash_tears.amount()
        && rates.reordered_by_crash == self.crash_reorders.amount()
    }
}
}

/// A chance in thousandths.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
#[derive(Clone, Copy, Default, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
#[cfg_attr(not(verus_keep_ghost), derive(Ord, PartialOrd))]
pub struct PerMille(u32);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PerMille {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures PerMille::NEVER.amount() == 0))]
    pub const NEVER: Self = Self(0);
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures PerMille::ALWAYS.amount() == 1000))]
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
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DiskFaults {
    /// Dropping the database during a crash must not make any cleanup durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.power_loss.amount() == 1000,
            out.failed_write == self.failed_write,
            out.torn_write == self.torn_write,
            out.failed_sync == self.failed_sync,
            out.failed_read == self.failed_read,
            out.misdirected == self.misdirected,
            out.crash_tears == self.crash_tears,
            out.crash_reorders == self.crash_reorders,
    ))]
    pub(crate) fn at_crash(self) -> Self {
        Self { power_loss: PerMille::ALWAYS, ..self }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.applied(out)))]
    pub(crate) fn on_disk(self) -> rtdb_embedded::DiskFaults {
        rtdb_embedded::DiskFaults {
            failed_write: self.failed_write.0,
            partial_write: self.torn_write.0,
            failed_sync: self.failed_sync.0,
            power_loss: self.power_loss.0,
            failed_read: self.failed_read.0,
            misdirected: self.misdirected.0,
            torn_by_crash: self.crash_tears.0,
            reordered_by_crash: self.crash_reorders.0,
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
                crash_tears: PerMille::NEVER, crash_reorders: PerMille::NEVER,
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
    fn crash_overrides_only_the_power_loss_rate() {
        let disk = FaultProfile::rough().disk;
        let mut expected = disk.on_disk();
        expected.power_loss = 1000;
        assert_eq!(disk.at_crash().on_disk(), expected);
    }

    #[test]
    fn a_calm_disk_has_no_fault_and_a_chance_ends_at_a_thousand() {
        assert_eq!(FaultProfile::calm(), FaultProfile::default());
        assert_eq!(DiskFaults::default().on_disk(), rtdb_embedded::DiskFaults::NONE);
        assert_eq!(PerMille::new(1000), Some(PerMille::ALWAYS));
        assert_eq!(PerMille::new(1001), None);
        assert_ne!(FaultProfile::rough().disk.on_disk(), rtdb_embedded::DiskFaults::NONE);
    }
}
