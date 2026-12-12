//! Passive retention state under the installed owner's local pin and trim lock.

use std::{sync::Arc, time::{Duration, Instant}};

use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}};
use rtdb_writer::read_pins::ReadPins;

/// How long a Home read lease lives past the last call that named it.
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

/// Placement may stay fixed when the owner's Logkeeper seat is fenced and installed again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct OwnerRetentionEpoch {
    pub(crate) placement: u64,
    pub(crate) installed: WriterEpoch,
}

#[derive(Debug)]
pub(crate) struct OwnerRetention {
    epoch: OwnerRetentionEpoch,
    pins: Arc<ReadPins>,
    retained: Version,
    retention_after: Option<Instant>,
}

impl OwnerRetention {
    pub(crate) fn new(epoch: OwnerRetentionEpoch, pins: Arc<ReadPins>, retained: Version) -> Self {
        Self { epoch, pins, retained, retention_after: None }
    }

    pub(crate) fn install(&mut self, epoch: OwnerRetentionEpoch, retained: Version, installed: Instant) {
        self.advance_retained(retained);
        if epoch > self.epoch {
            self.epoch = epoch;
            self.retention_after = Some(installed + RESEAT_TRIM_WAIT);
        }
    }

    pub(crate) fn retained(&self) -> Version { self.retained }

    pub(crate) fn advance_retained(&mut self, frontier: Version) {
        self.retained = self.retained.max(frontier);
    }

    /// The new seat serves reads immediately. Retention work waits for predecessor leases to expire.
    pub(crate) fn require_retention_ready(&self) -> Result<()> {
        self.require_retention_ready_at(Instant::now())
    }

    fn require_retention_ready_at(&self, now: Instant) -> Result<()> {
        if self.retention_after.is_some_and(|after| now < after) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE,
                "A predecessor read lease may still hold this owner"));
        }
        Ok(())
    }

    /// Checks the local retention conditions before registering a trim at Home.
    pub(crate) fn check_trim(&self, frontier: Version) -> Result<()> {
        self.require_retention_ready()?;
        if self.pins.floor().is_some_and(|pin| pin < frontier) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A read pin holds this owner below the trim"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn reseat_grace_counts_ttl_rate_and_margin_without_restarting_for_the_same_install() {
        let installed = Instant::now();
        let initial = OwnerRetentionEpoch { placement: 1, installed: WriterEpoch(1) };
        let successor = OwnerRetentionEpoch { placement: 1, installed: WriterEpoch(2) };
        let mut retention = OwnerRetention::new(initial, Arc::new(ReadPins::default()), Version(4));
        retention.install(successor, Version(3), installed);
        assert_eq!(retention.retained(), Version(4));
        let required = READ_LEASE_TTL + Duration::from_millis(80);
        assert_eq!(RESEAT_TRIM_WAIT, required);
        for at in [installed, installed + READ_LEASE_TTL, installed + required - Duration::from_nanos(1)] {
            assert_eq!(retention.require_retention_ready_at(at).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        }
        retention.install(successor, Version(4), installed + required);
        retention.require_retention_ready_at(installed + required).unwrap();
    }

    #[test]
    fn a_local_read_pin_holds_the_version_and_time_and_blocks_a_greater_trim() {
        let pins = Arc::new(ReadPins::default());
        let epoch = OwnerRetentionEpoch { placement: 1, installed: WriterEpoch(1) };
        let retention = OwnerRetention::new(epoch, Arc::clone(&pins), Version(4));
        let pin = pins.pin(Version(5), Timestamp(50));
        assert_eq!(pins.floor(), Some(Version(5)));
        assert_eq!(pins.floor_time(), Some(Timestamp(50)));
        assert_eq!(retention.check_trim(Version(6)).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        assert_eq!(retention.retained(), Version(4));
        drop(pin);
        retention.check_trim(Version(6)).unwrap();
    }
}
