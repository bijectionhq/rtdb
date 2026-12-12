//! Passive lease state for a writer seat. The seat serializes admission and trim intent.

use std::{collections::BTreeMap, sync::Arc, time::{Duration, Instant}};

use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::read_pins::{ReadPin, ReadPins};

use crate::owner::reads::fresh::require_retained;

/// How long a lease lives past the last call that named it.
pub const READ_LEASE_TTL: Duration = Duration::from_secs(30);

/// Operational assumption for elapsed monotonic time on a predecessor seat (1000 ppm).
const MAX_CLOCK_RATE_DRIFT: u128 = 1_000;
/// Scheduling margin for the successor's retention wait.
const RESEAT_TRIM_MARGIN: Duration = Duration::from_millis(50);

pub(crate) const RESEAT_TRIM_WAIT: Duration = Duration::from_nanos(
    (READ_LEASE_TTL.as_nanos()
        + (READ_LEASE_TTL.as_nanos() * MAX_CLOCK_RATE_DRIFT).div_ceil(1_000_000)
        + RESEAT_TRIM_MARGIN.as_nanos()) as u64,
);

/// The longest a lease lives from the call that took it, whatever renews it.
pub const READ_LEASE_MAX: Duration = Duration::from_secs(600);

/// Placement may stay fixed when the owner's Logkeeper seat is fenced and installed again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OwnerLeaseEpoch {
    pub placement: u64,
    pub installed: WriterEpoch,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnerLeaseKey {
    pub epoch: OwnerLeaseEpoch,
    pub id: u64,
}

#[derive(Debug)]
struct Lease {
    _pin: ReadPin,
    until: Instant,
    maximum: Instant,
}

/// One seat's renewable leases pin the same version and time floors its local readers use.
#[derive(Debug)]
pub(crate) struct OwnerReadLeases {
    epoch: OwnerLeaseEpoch,
    next: u64,
    pins: Arc<ReadPins>,
    retained: Version,
    held: BTreeMap<u64, Lease>,
    retention_after: Option<Instant>,
}

#[allow(dead_code)]
impl OwnerReadLeases {
    pub(crate) fn new(epoch: OwnerLeaseEpoch, pins: Arc<ReadPins>, retained: Version) -> Self {
        Self { epoch, next: 0, pins, retained, held: BTreeMap::new(), retention_after: None }
    }

    pub(crate) fn reseated(
        epoch: OwnerLeaseEpoch, pins: Arc<ReadPins>, retained: Version, installed: Instant,
    ) -> Self {
        Self {
            retention_after: Some(installed + RESEAT_TRIM_WAIT),
            ..Self::new(epoch, pins, retained)
        }
    }

    pub(crate) fn install(&mut self, epoch: OwnerLeaseEpoch, retained: Version, installed: Instant) {
        self.advance_retained(retained);
        if epoch > self.epoch {
            *self = Self::reseated(epoch, Arc::clone(&self.pins), self.retained, installed);
        }
    }

    pub(crate) fn confirm_install(&mut self, epoch: OwnerLeaseEpoch, now: Instant) -> Result<()> {
        self.install(epoch, self.retained, now);
        if self.epoch != epoch {
            return Err(Anomaly::from_code(rtdb_log::errors::WRITER_FENCED, "The confirmed lease epoch has been superseded"));
        }
        Ok(())
    }

    pub(crate) fn retained(&self) -> Version { self.retained }

    pub(crate) fn advance_retained(&mut self, frontier: Version) {
        self.retained = self.retained.max(frontier);
    }

    /// The new seat serves reads immediately. Retention work waits for every predecessor lease to expire.
    pub(crate) fn require_retention_ready(&self, now: Instant) -> Result<()> {
        if self.retention_after.is_some_and(|after| now < after) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "A predecessor read lease may still hold this owner"));
        }
        Ok(())
    }

    pub(crate) fn take(
        &mut self, at: Version, time: Timestamp, raised: Version, now: Instant,
    ) -> Result<(OwnerLeaseKey, Duration)> {
        require_retained(at, self.retained.max(raised))?;
        self.hold(at, time, now)
    }

    /// The caller routes the predecessor key to the same owner that issued it.
    pub(crate) fn retake(
        &mut self, at: Version, time: Timestamp, predecessor: OwnerLeaseKey, now: Instant,
    ) -> Result<(OwnerLeaseKey, Duration)> {
        if predecessor.epoch >= self.epoch || self.retention_after.is_none_or(|after| now >= after) {
            return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED,
                "The owner cannot continue this predecessor lease"));
        }
        require_retained(at, self.retained)?;
        self.hold(at, time, now)
    }

    fn hold(&mut self, at: Version, time: Timestamp, now: Instant) -> Result<(OwnerLeaseKey, Duration)> {
        self.expire(now);
        self.next = self.next.checked_add(1).ok_or_else(|| Anomaly::from_code(
            rtdb_fold_persisted::errors::TRANSACTION_ORDER, "The owner seat exhausted its read lease identities",
        ))?;
        let maximum = now + READ_LEASE_MAX;
        let until = (now + READ_LEASE_TTL).min(maximum);
        self.held.insert(self.next, Lease { _pin: self.pins.pin(at, time), until, maximum });
        Ok((OwnerLeaseKey { epoch: self.epoch, id: self.next }, until - now))
    }

    pub(crate) fn renew(&mut self, key: OwnerLeaseKey, now: Instant) -> Result<Duration> {
        self.expire(now);
        let lease = (key.epoch == self.epoch).then(|| self.held.get_mut(&key.id)).flatten()
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The owner seat does not hold this read lease"))?;
        lease.until = (now + READ_LEASE_TTL).min(lease.maximum);
        Ok(lease.until - now)
    }

    pub(crate) fn release(&mut self, key: OwnerLeaseKey) {
        if key.epoch == self.epoch {
            self.held.remove(&key.id);
        }
    }

    /// Reads the monotonic lease clock only to defer retention work during predecessor grace.
    pub(crate) fn trim_instant(&mut self) -> Result<Instant> {
        let observed = Instant::now();
        self.expire(observed);
        self.require_retention_ready(observed)?;
        Ok(observed)
    }

    pub(crate) fn begin_trim(&mut self, frontier: Version, now: Instant) -> Result<()> {
        self.require_retention_ready(now)?;
        self.expire(now);
        if self.pins.floor().is_some_and(|pin| pin < frontier) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A read pin holds this owner below the trim"));
        }
        self.retained = self.retained.max(frontier);
        Ok(())
    }

    pub(crate) fn expire(&mut self, now: Instant) {
        self.held.retain(|_, lease| lease.until > now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn epoch(placement: u64, installed: u64) -> OwnerLeaseEpoch {
        OwnerLeaseEpoch { placement, installed: WriterEpoch(installed) }
    }

    #[test]
    fn r87_reseated_read_leases_admit_reads_and_wait_for_ttl_rate_and_margin_before_trimming() {
        let pins = Arc::new(ReadPins::default());
        let installed = Instant::now();
        let mut previous = OwnerReadLeases::new(epoch(1, 1), Arc::clone(&pins), Version(4));
        let (old, _) = previous.take(Version(5), Timestamp(50), Version(0), installed).unwrap();
        drop(previous);

        let mut current = OwnerReadLeases::reseated(epoch(2, 1), pins, Version(4), installed);
        let (new, _) = current.take(Version(5), Timestamp(50), Version(0), installed).unwrap();
        assert_eq!(current.renew(old, installed).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        current.release(new);
        let required = READ_LEASE_TTL + Duration::from_millis(80);
        assert_eq!(RESEAT_TRIM_WAIT, required);
        for at in [installed, installed + READ_LEASE_TTL, installed + required - Duration::from_nanos(1)] {
            assert_eq!(current.begin_trim(Version(6), at).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        }
        current.begin_trim(Version(6), installed + required).unwrap();
    }

    #[test]
    fn r87_owner_lease_pins_both_floors_and_orders_trim() {
        let pins = Arc::new(ReadPins::default());
        let now = Instant::now();
        let mut leases = OwnerReadLeases::new(epoch(1, 1), Arc::clone(&pins), Version(4));
        let (key, ttl) = leases.take(Version(5), Timestamp(50), Version(0), now).unwrap();
        assert_eq!(ttl, READ_LEASE_TTL);
        assert_eq!(pins.floor(), Some(Version(5)));
        assert_eq!(pins.floor_time(), Some(Timestamp(50)));
        assert_eq!(leases.begin_trim(Version(6), now).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        let expired = now + ttl;
        leases.begin_trim(Version(6), expired).unwrap();
        assert_eq!(pins.floor(), None);
        assert_eq!(leases.renew(key, expired).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        assert_eq!(leases.take(Version(5), Timestamp(50), Version(0), expired).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        assert!(leases.take(Version(6), Timestamp(60), Version(0), expired).is_ok());
    }

    #[test]
    fn r120_owner_lease_continues_below_raised_only_in_the_successor_grace() {
        let pins = Arc::new(ReadPins::default());
        let installed = Instant::now();
        let physical = Version(4);
        let raised = Version(6);
        let cut = Version(5);
        let time = Timestamp(50);
        let predecessor = OwnerReadLeases::new(epoch(1, 1), Arc::clone(&pins), physical)
            .take(cut, time, physical, installed).unwrap().0;
        let mut successor = OwnerReadLeases::reseated(epoch(2, 1), Arc::clone(&pins), physical, installed);
        let grace_ends = installed + RESEAT_TRIM_WAIT;
        let during_grace = grace_ends - Duration::from_nanos(1);

        assert_eq!(successor.take(cut, time, raised, during_grace).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        assert_eq!(successor.retake(Version(3), time, predecessor, during_grace).unwrap_err().code,
            rtdb_writer::errors::CUT_RETIRED);
        for placement in [2, 3] {
            let other = OwnerLeaseKey { epoch: epoch(placement, 1), id: predecessor.id };
            assert_eq!(successor.retake(cut, time, other, during_grace).unwrap_err().code,
                rtdb_writer::errors::CUT_RETIRED);
        }
        let (key, _) = successor.retake(cut, time, predecessor, during_grace).unwrap();
        assert_eq!(key.epoch, epoch(2, 1));
        assert_eq!(pins.floor(), Some(cut));
        assert_eq!(pins.floor_time(), Some(time));
        assert_eq!(successor.begin_trim(raised, grace_ends).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        successor.release(key);
        assert_eq!(successor.retake(cut, time, predecessor, grace_ends).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        successor.begin_trim(raised, grace_ends).unwrap();
    }

    #[test]
    fn r120_owner_lease_distinguishes_installs_at_the_same_placement_epoch() {
        let pins = Arc::new(ReadPins::default());
        let installed = Instant::now();
        let mut leases = OwnerReadLeases::new(epoch(1, 1), Arc::clone(&pins), Version(4));
        let (old, _) = leases.take(Version(5), Timestamp(50), Version(4), installed).unwrap();
        leases.install(epoch(1, 2), Version(4), installed);

        assert_eq!(leases.renew(old, installed).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        assert!(pins.floor().is_none());
        let (continued, _) = leases.retake(Version(5), Timestamp(50), old, installed).unwrap();
        assert_eq!(old.id, continued.id);
        leases.release(old);
        assert_eq!(pins.floor(), Some(Version(5)));
        let after_grace = installed + RESEAT_TRIM_WAIT;
        leases.install(epoch(1, 2), Version(4), after_grace);
        assert!(leases.require_retention_ready(after_grace).is_ok());
    }

    #[test]
    fn r87_owner_lease_from_old_seat_cannot_renew_or_release_the_new_seats_pin() {
        let pins = Arc::new(ReadPins::default());
        let now = Instant::now();
        let old_key = OwnerReadLeases::new(epoch(1, 1), Arc::clone(&pins), Version(0)).take(Version(4), Timestamp(40), Version(0), now).unwrap().0;
        let mut active = OwnerReadLeases::new(epoch(2, 1), Arc::clone(&pins), Version(0));
        let (key, _) = active.take(Version(7), Timestamp(70), Version(0), now).unwrap();
        assert_eq!(old_key.id, key.id);
        active.release(old_key);
        assert_eq!(active.renew(old_key, now).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        assert_eq!(pins.floor(), Some(Version(7)));
        let hop = READ_LEASE_TTL / 2;
        let mut at = now;
        while at + hop < now + READ_LEASE_MAX {
            at += hop;
            assert_eq!(active.renew(key, at).unwrap(), READ_LEASE_TTL.min(now + READ_LEASE_MAX - at));
        }
        active.expire(now + READ_LEASE_MAX);
        assert_eq!(pins.floor(), None);
    }
}
