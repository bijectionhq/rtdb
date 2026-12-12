use std::time::{Duration, Instant};

use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use crate::{OwnerLeaseEpoch, OwnerLeaseKey};

use super::fresh::ShardReader;

/// The version and one conservative system-time bound the owner pins.
#[derive(Clone, Copy, Debug)]
pub struct OwnerLeaseCut {
    pub version: Version,
    pub time: Timestamp,
}

/// The installed seat's key and its granted duration.
#[derive(Clone, Copy, Debug)]
pub struct OwnerLeaseGrant {
    pub key: OwnerLeaseKey,
    pub ttl: Duration,
}

/// An owner's in-memory lease operation.
#[derive(Clone, Copy, Debug)]
pub enum OwnerLeaseAction {
    Take(OwnerLeaseCut),
    Retake { cut: OwnerLeaseCut, predecessor: OwnerLeaseKey },
    Renew(OwnerLeaseKey),
    Release(OwnerLeaseKey),
}

/// An answer from the installed owner seat.
#[derive(Clone, Copy, Debug)]
pub enum OwnerLeaseAnswer {
    Granted(OwnerLeaseGrant),
    Renewed(Duration),
    Released,
}

impl ShardReader {
    /// Called only by the writer, after confirming the epoch, so no floor fold can interleave with admission.
    pub(in crate::owner) async fn owner_lease(
        &self, epoch: OwnerLeaseEpoch, raised: Version, action: OwnerLeaseAction,
    ) -> Result<OwnerLeaseAnswer> {
        let mut leases = self.lock_trim().await;
        let now = Instant::now();
        leases.confirm_install(epoch, now)?;
        match action {
            OwnerLeaseAction::Take(cut) => {
                let (key, ttl) = leases.take(cut.version, cut.time, raised, now)?;
                Ok(OwnerLeaseAnswer::Granted(OwnerLeaseGrant { key, ttl }))
            }
            OwnerLeaseAction::Retake { cut, predecessor } => {
                let (key, ttl) = leases.retake(cut.version, cut.time, predecessor, now)?;
                Ok(OwnerLeaseAnswer::Granted(OwnerLeaseGrant { key, ttl }))
            }
            OwnerLeaseAction::Renew(key) => leases.renew(key, now).map(OwnerLeaseAnswer::Renewed),
            OwnerLeaseAction::Release(key) => {
                leases.release(key);
                Ok(OwnerLeaseAnswer::Released)
            }
        }
    }
}
