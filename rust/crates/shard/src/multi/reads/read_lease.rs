//! The lease a pinned cut holds on owners its reader cannot pin in memory (SHARD-v2 ix-interface 2, A21).
//!
//! A [`ReadPin`](crate::ReadPin) holds retention in the memory of the process that runs the shard's writer. A cut over an owner
//! that is a follower, or that runs on another node, pins nothing that owner's trim or compaction reads, so the cut takes a
//! lease at home instead ([`ShardPort::take_read_lease`]), the one place every seat asks before it trims
//! ([`HomeSide::read_floor`](crate::HomeSide::read_floor)) and the one that orders a history floor raise.
//!
//! - **Keyed and renewable.** The lease is renewed every third of the ttl home answered, one small call that appends nothing.
//! - **Released on drop.** The handle's drop ends it; one that cannot reach home leaves it to expire.
//! - **Expiring.** A reader that died stops renewing, and home lapses the lease after its ttl, so a dead reader cannot hold a
//!   seated trim, and with it a collection horizon, for ever. It never lives past home's maximum, however often it is renewed.
//! - **Expiry is a liveness trigger only.** The lease records no data, so a lapsed lease says nothing about whether the data the
//!   cut reads still exists. A reader therefore never reads through a lease it cannot show is held: [`ReadLease::require_held`]
//!   refuses [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED) once home refused a renewal, or once the instant the last answered ttl
//!   ends on this reader's clock has passed, counted from the instant the call was sent, before home counted it.

use std::{collections::BTreeSet, sync::{Arc, Mutex, atomic::{AtomicBool, Ordering}}, time::{Duration, Instant}};

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Kind, NotFoundKind, Result}};

use crate::{ReadLeaseGrant, ShardPort};

#[derive(Debug)]
struct Held {
    /// The instant the lease is held until, counted from the instant the last call that held it was sent.
    until: Mutex<Instant>,
    /// Home refused a renewal: the lease lapsed or home does not hold it.
    lost: AtomicBool,
}

impl Held {
    fn extend(&self, sent: Instant, grant: ReadLeaseGrant) {
        let mut until = self.until.lock().unwrap_or_else(|error| error.into_inner());
        *until = (*until).max(sent + grant.ttl);
    }
}

/// A pinned cut's lease at home on the owners it cannot pin in memory; see the module documentation.
pub struct ReadLease {
    port: Arc<dyn ShardPort>,
    id: u64,
    held: Arc<Held>,
    renewing: tokio::task::JoinHandle<()>,
}

impl ReadLease {
    /// Takes a lease on `shards` at `at` through `port`, and renews it in the background until the handle drops.
    pub async fn take(port: Arc<dyn ShardPort>, shards: BTreeSet<ShardId>, at: Version) -> Result<Self> {
        let sent = Instant::now();
        let first = port.take_read_lease(shards, at).await?;
        let held = Arc::new(Held { until: Mutex::new(sent + first.ttl), lost: AtomicBool::new(false) });
        let period = (first.ttl / 3).clamp(Duration::from_millis(1), Duration::from_secs(3600));
        let renewing = tokio::spawn({
            let (port, held, id) = (Arc::clone(&port), Arc::clone(&held), first.id);
            async move {
                loop {
                    tokio::time::sleep(period).await;
                    let sent = Instant::now();
                    match port.renew_read_lease(id).await {
                        Ok(renewed) => held.extend(sent, renewed),
                        Err(error) if error.is(&Kind::NotFound(NotFoundKind::CutRetired)) => {
                            held.lost.store(true, Ordering::Release);
                            return;
                        }
                        // A renewal that did not reach home is tried again at the next period; the lease lapsing at home, and
                        // the instant passing here, is what ends the cut's right to read.
                        Err(error) => tracing::debug!(%error, "A read lease was not renewed"),
                    }
                }
            }
        });
        Ok(Self { port, id: first.id, held, renewing })
    }

    /// The lease's id at home.
    pub fn id(&self) -> u64 { self.id }

    /// Ends the lease at home now and waits for the answer, where a drop only sends the release. Idempotent with the drop's.
    pub async fn release(self) {
        self.renewing.abort();
        drop(self.port.release_read_lease(self.id).await);
    }

    /// Refuses [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED) once the lease is no longer shown held: home refused a renewal, or the
    /// instant the last answered ttl ends has passed. What the cut read may have been trimmed since, so a cut whose lease lapsed is
    /// never read again, whatever the data now holds.
    pub fn require_held(&self) -> Result<()> { self.held.require_held(self.id, Instant::now()) }
}

impl crate::owner::reads::pinned::RetentionHold for ReadLease {
    fn require_held(&self) -> Result<()> { ReadLease::require_held(self) }
}

impl Held {
    fn require_held(&self, id: u64, now: Instant) -> Result<()> {
        let until = *self.until.lock().unwrap_or_else(|error| error.into_inner());
        if self.lost.load(Ordering::Acquire) || now >= until {
            return Err(Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED,
                "The cut's read lease lapsed: what it read may have been trimmed")
                .with_context("lease", id.into()));
        }
        Ok(())
    }
}

impl std::fmt::Debug for ReadLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.debug_struct("ReadLease").field("id", &self.id).finish_non_exhaustive() }
}

impl Drop for ReadLease {
    fn drop(&mut self) {
        self.renewing.abort();
        // Released at home where a runtime can send it; otherwise the lease lapses by itself after its ttl.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let (port, id) = (Arc::clone(&self.port), self.id);
            drop(runtime.spawn(async move { drop(port.release_read_lease(id).await) }));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(until: Instant) -> Held { Held { until: Mutex::new(until), lost: AtomicBool::new(false) } }

    #[test]
    fn a_delayed_renewal_reply_does_not_extend_read_validity_from_receipt() {
        let sent = Instant::now();
        let lease = held(sent + Duration::from_secs(1));
        let ttl = Duration::from_secs(30);
        let received = sent + ttl;
        lease.extend(sent, ReadLeaseGrant { id: 1, ttl });
        assert_eq!(lease.require_held(1, received).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
    }

    #[test]
    fn a_cut_refuses_cut_retired_once_home_refused_a_renewal_or_its_instant_passed() {
        let now = Instant::now();
        let held = held(now + Duration::from_secs(10));
        held.require_held(1, now).unwrap();
        held.extend(now, ReadLeaseGrant { id: 1, ttl: Duration::from_secs(30) });
        held.require_held(1, now + Duration::from_secs(29)).unwrap();
        let lapsed = held.require_held(1, now + Duration::from_secs(30)).unwrap_err();
        assert_eq!(lapsed.code.name, rtdb_writer::errors::CUT_RETIRED.name, "the instant passed: the cut is not read, whatever the data holds");
        held.extend(now, ReadLeaseGrant { id: 1, ttl: Duration::from_secs(1) });
        held.require_held(1, now + Duration::from_secs(29)).unwrap();
        held.lost.store(true, Ordering::Release);
        assert_eq!(held.require_held(1, now).unwrap_err().code.name, rtdb_writer::errors::CUT_RETIRED.name,
            "a renewal home refused ends the cut's right to read at once");
    }
}
