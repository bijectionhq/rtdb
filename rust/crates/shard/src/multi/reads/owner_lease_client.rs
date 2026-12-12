//! A remote cut holds one renewable lease on each owner it reads.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp};

use crate::{OwnerLeaseKey, READ_LEASE_MAX};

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

/// Routes each call to the current writer seat of the named owner of one database.
#[async_trait::async_trait]
pub trait OwnerLeasePort: Send + Sync {
    async fn take_owner_lease(&self, owner: ShardId, cut: OwnerLeaseCut) -> Result<OwnerLeaseGrant>;
    async fn retake_owner_lease(&self, owner: ShardId, cut: OwnerLeaseCut, predecessor: OwnerLeaseKey) -> Result<OwnerLeaseGrant>;
    async fn renew_owner_lease(&self, owner: ShardId, key: OwnerLeaseKey) -> Result<Duration>;
    async fn release_owner_lease(&self, owner: ShardId, key: OwnerLeaseKey) -> Result<()>;
}

/// An all-owner retention hold at one cut.
#[derive(Debug)]
pub struct OwnerLeases {
    leases: Vec<OwnerLease>,
}

impl OwnerLeases {
    /// Takes each owner's lease in parallel. If a take is refused, all leases already acquired are released.
    pub async fn take(port: Arc<dyn OwnerLeasePort>, owners: &BTreeSet<ShardId>, cut: OwnerLeaseCut) -> Result<Self> {
        let leases = futures::future::try_join_all(owners.iter().map(|&owner| {
            OwnerLease::take(Arc::clone(&port), owner, cut)
        })).await?;
        let hold = Self { leases };
        hold.require_held()?;
        Ok(hold)
    }

    /// The cut is readable only while every owner lease is live.
    pub fn require_held(&self) -> Result<()> {
        self.leases.iter().try_for_each(|lease| lease.require_held())
    }
}

impl crate::owner::reads::pinned::RetentionHold for OwnerLeases {
    fn require_held(&self) -> Result<()> { OwnerLeases::require_held(self) }
}

#[derive(Clone, Copy, Debug)]
enum LeaseStatus {
    Live { key: OwnerLeaseKey, until: Instant },
    Lapsed(OwnerLeaseKey),
}

impl LeaseStatus {
    fn key(self) -> OwnerLeaseKey {
        match self {
            Self::Live { key, .. } | Self::Lapsed(key) => key,
        }
    }

    fn live(&mut self, now: Instant) -> Option<(OwnerLeaseKey, Instant)> {
        match *self {
            Self::Live { key, until } if now < until => Some((key, until)),
            Self::Live { key, .. } => {
                *self = Self::Lapsed(key);
                None
            }
            Self::Lapsed(_) => None,
        }
    }
}

struct OwnerLease {
    port: Arc<dyn OwnerLeasePort>,
    owner: ShardId,
    held: Arc<Mutex<LeaseStatus>>,
    renewing: tokio::task::JoinHandle<()>,
}

impl std::fmt::Debug for OwnerLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OwnerLease").field("owner", &self.owner).finish_non_exhaustive()
    }
}

impl OwnerLease {
    async fn take(port: Arc<dyn OwnerLeasePort>, owner: ShardId, cut: OwnerLeaseCut) -> Result<Self> {
        let sent = Instant::now();
        let first = port.take_owner_lease(owner, cut).await?;
        let maximum = sent + READ_LEASE_MAX;
        let until = (sent + first.ttl).min(maximum);
        let held = Arc::new(Mutex::new(LeaseStatus::Live { key: first.key, until }));
        let renewing = tokio::spawn(drive_lease(Arc::clone(&port), owner, cut, Arc::clone(&held), maximum));
        let lease = Self { port, owner, held, renewing };
        lease.require_held()?;
        Ok(lease)
    }

    fn require_held(&self) -> Result<()> {
        lock(&self.held).live(Instant::now()).map(drop).ok_or_else(|| cut_retired(self.owner))
    }
}

impl Drop for OwnerLease {
    fn drop(&mut self) {
        self.renewing.abort();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let (port, owner, key) = (Arc::clone(&self.port), self.owner, lock(&self.held).key());
            drop(runtime.spawn(async move { drop(port.release_owner_lease(owner, key).await) }));
        }
    }
}

async fn drive_lease(
    port: Arc<dyn OwnerLeasePort>, owner: ShardId, cut: OwnerLeaseCut, held: Arc<Mutex<LeaseStatus>>, maximum: Instant,
) {
    while let Some((key, until)) = current(&held) {
        let pause = (until.saturating_duration_since(Instant::now()) / 3).max(Duration::from_millis(1));
        tokio::time::sleep(pause).await;
        let sent = Instant::now();
        if sent >= until || current(&held).is_none() {
            return;
        }
        let refreshing = refresh(port.as_ref(), owner, cut, key, sent, until);
        let Ok((sent, result)) = tokio::time::timeout_at(until.into(), refreshing).await else {
            *lock(&held) = LeaseStatus::Lapsed(key);
            return;
        };
        let mut state = lock(&held);
        let now = Instant::now();
        match result {
            Ok(grant) => {
                if state.live(now).is_none() {
                    *state = LeaseStatus::Lapsed(grant.key);
                    return;
                }
                let until = until.max(sent + grant.ttl).min(maximum);
                *state = LeaseStatus::Live { key: grant.key, until };
            }
            Err(error) if is_retired(&error) => {
                *state = LeaseStatus::Lapsed(key);
                return;
            }
            Err(error) => tracing::debug!(%error, shard = owner.0, "An owner read lease was not renewed"),
        }
    }
}

async fn refresh(
    port: &dyn OwnerLeasePort, owner: ShardId, cut: OwnerLeaseCut, key: OwnerLeaseKey,
    sent: Instant, until: Instant,
) -> (Instant, Result<OwnerLeaseGrant>) {
    match port.renew_owner_lease(owner, key).await {
        Ok(ttl) => (sent, Ok(OwnerLeaseGrant { key, ttl })),
        Err(error) if is_retired(&error) => {
            let sent = Instant::now();
            if sent >= until {
                return (sent, Err(error));
            }
            (sent, port.retake_owner_lease(owner, cut, key).await)
        }
        Err(error) => (sent, Err(error)),
    }
}

fn current(held: &Mutex<LeaseStatus>) -> Option<(OwnerLeaseKey, Instant)> {
    lock(held).live(Instant::now())
}

fn lock(held: &Mutex<LeaseStatus>) -> std::sync::MutexGuard<'_, LeaseStatus> {
    held.lock().unwrap_or_else(|error| error.into_inner())
}

fn cut_retired(owner: ShardId) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "An owner read lease no longer holds the cut")
        .with_context("shard", owner.0.into())
}

fn is_retired(error: &Anomaly) -> bool {
    error.is(&Kind::NotFound(NotFoundKind::CutRetired))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OwnerLeaseEpoch, READ_LEASE_TTL};
    use rtdb_value::coord::WriterEpoch;

    const OWNER: ShardId = ShardId(1);
    const CUT: OwnerLeaseCut = OwnerLeaseCut { version: Version(7), time: Timestamp(42) };

    fn key(installed: u64) -> OwnerLeaseKey {
        OwnerLeaseKey { epoch: OwnerLeaseEpoch { placement: 1, installed: WriterEpoch(installed) }, id: 1 }
    }

    struct Successor;

    #[async_trait::async_trait]
    impl OwnerLeasePort for Successor {
        async fn take_owner_lease(&self, owner: ShardId, _: OwnerLeaseCut) -> Result<OwnerLeaseGrant> {
            Err(cut_retired(owner))
        }

        async fn retake_owner_lease(&self, owner: ShardId, cut: OwnerLeaseCut, predecessor: OwnerLeaseKey) -> Result<OwnerLeaseGrant> {
            assert_eq!(owner, OWNER);
            assert_eq!(predecessor, key(1));
            assert_eq!(cut.version, CUT.version);
            assert_eq!(cut.time, CUT.time);
            Ok(OwnerLeaseGrant { key: key(2), ttl: READ_LEASE_TTL })
        }

        async fn renew_owner_lease(&self, owner: ShardId, _: OwnerLeaseKey) -> Result<Duration> {
            Err(cut_retired(owner))
        }

        async fn release_owner_lease(&self, _: ShardId, _: OwnerLeaseKey) -> Result<()> { Ok(()) }
    }

    #[tokio::test]
    async fn r120_owner_lease_refresh_retries_with_the_original_cut_and_predecessor() {
        let sent = Instant::now();
        let (resent, grant) = refresh(&Successor, OWNER, CUT, key(1), sent, sent + READ_LEASE_TTL).await;
        assert!(resent >= sent);
        assert_eq!(grant.unwrap().key, key(2));

        let (resent, refusal) = refresh(&Successor, OWNER, CUT, key(1), sent, sent).await;
        assert!(resent >= sent);
        assert!(is_retired(&refusal.unwrap_err()));
    }

    #[test]
    fn r120_owner_lease_a_lapsed_status_stays_lapsed() {
        let sent = Instant::now();
        let mut state = LeaseStatus::Live { key: key(1), until: sent + READ_LEASE_TTL };
        assert!(state.live(sent + READ_LEASE_TTL).is_none());
        assert!(state.live(sent).is_none());
    }
}
