//! The retention leases of pinned cuts whose owners a reader cannot pin in memory (SHARD-v2 ix-interface 2, A21).
//!
//! A [`PinnedCut`](crate::PinnedCut) over a shard its reader holds in this process pins it in the shard's own
//! [`ReadPins`](crate::ReadPins). An owner that is a follower, or that runs on another node, has no writer here: its
//! seated node trims its own log and its flush compacts, and neither reads a pin held on a node elsewhere. Home is the one
//! place every seat already asks before it trims (X9, [`Home::handoff_trim_blocked`]) and the one that orders a history floor raise
//! (A21), so a remote cut's retention is a lease held there:
//!
//! - **Keyed and renewable.** [`ReadLeases::take`] answers an id, and [`ReadLeases::renew`] with that id extends it by
//!   [`READ_LEASE_TTL`], costing a map entry and no append, as a registration does ([`ATTACH_TTL`](super::ATTACH_TTL)).
//! - **Released on drop.** [`ReadLeases::release`] ends it at once; releasing a lease home does not hold changes nothing.
//! - **Expiring.** A lease lapses [`READ_LEASE_TTL`] after the last call that named it, so a reader that died cannot hold a
//!   trim, and with it a collection horizon, for ever. **It never outlives [`READ_LEASE_MAX`] of its first call, however
//!   often it is renewed**: a renewal cannot extend past the maximum. This is the liveness rule of the X9 floor.
//! - **Expiry is liveness only.** A lapsed lease releases its pin, and a renewal that names one is refused
//!   [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED), so the reader that holds the cut learns it may no longer read it
//!   (`ReadLease::require_held`): the data the cut read may have been trimmed since.
//! - **Trim intent.** Home orders a trim intent and lease admission under the same lock (R87 rev 2 §10, R107).
//!   A live lease blocks a trim past its cut, and a registered intent refuses a later lease below its frontier.
//!
//! Leases are home's memory: a resumed home holds none, and a reader's next renewal is refused, so a reader never
//! trusts a lease home lost. The clock is an argument everywhere, so a test ticks it without sleeping.

use std::{collections::{BTreeMap, BTreeSet}, time::{Duration, Instant}};

use rtdb_fold_persisted::history::RaisedFloor;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use crate::ReadLeaseGrant;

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

#[derive(Debug)]
struct Lease {
    shards: BTreeSet<ShardId>,
    at: Version,
    until: Instant,
    /// The instant the lease ends whatever renews it: its first call plus [`READ_LEASE_MAX`].
    cap: Instant,
}

/// The leases home holds, by id.
#[derive(Debug, Default)]
pub(super) struct ReadLeases {
    next: u64,
    held: BTreeMap<u64, Lease>,
    trim_intents: BTreeMap<ShardId, Version>,
}

impl ReadLeases {
    /// Holds retention at `at` on `shards` from `now`, for [`READ_LEASE_TTL`] and at most [`READ_LEASE_MAX`].
    /// The committed raise, selected owners' checkpoints and registered trim intents bound admission.
    pub(super) fn take(
        &mut self, shards: BTreeSet<ShardId>, at: Version, raised_floor: Option<RaisedFloor>,
        retained_floor: Version, now: Instant,
    ) -> Result<ReadLeaseGrant> {
        if !shards.is_empty() {
            crate::retired_below(raised_floor, at)?;
            let intent = shards.iter().filter_map(|shard| self.trim_intents.get(shard)).copied().max();
            crate::owner::reads::fresh::require_retained(at, retained_floor.max(intent.unwrap_or(Version(0))))?;
        }
        self.purge(now);
        self.next += 1;
        let cap = now + READ_LEASE_MAX;
        let until = (now + READ_LEASE_TTL).min(cap);
        self.held.insert(self.next, Lease { shards, at, until, cap });
        Ok(ReadLeaseGrant { id: self.next, ttl: until - now })
    }

    pub(super) fn begin_trim(&mut self, shard: ShardId, frontier: Version, now: Instant) -> Result<()> {
        if self.floor(shard, now).is_some_and(|cut| cut < frontier) {
            return Err(Anomaly::from_code(rtdb_writer::errors::INCOMPLETE, "A live read lease holds the shard below this trim"));
        }
        self.remember_trim(shard, frontier);
        Ok(())
    }

    pub(super) fn remember_trim(&mut self, shard: ShardId, frontier: Version) {
        let held = self.trim_intents.entry(shard).or_insert(frontier);
        *held = (*held).max(frontier);
    }

    /// Extends lease `id` to [`READ_LEASE_TTL`] from `now`, never past its maximum. A lease that lapsed, or that home does
    /// not hold, is refused [`CUT_RETIRED`](rtdb_writer::errors::CUT_RETIRED): the reader may not read its cut any more.
    pub(super) fn renew(&mut self, id: u64, now: Instant) -> Result<ReadLeaseGrant> {
        self.purge(now);
        let lease = self.held.get_mut(&id).ok_or_else(|| lapsed(id))?;
        lease.until = (now + READ_LEASE_TTL).min(lease.cap);
        Ok(ReadLeaseGrant { id, ttl: lease.until - now })
    }

    /// Ends lease `id`; one home does not hold changes nothing.
    pub(super) fn release(&mut self, id: u64) { self.held.remove(&id); }

    /// The lowest version a live lease holds on `shard` as of `now`, `None` while none does.
    pub(super) fn floor(&self, shard: ShardId, now: Instant) -> Option<Version> {
        self.held.values().filter(|lease| lease.until > now && lease.shards.contains(&shard)).map(|lease| lease.at).min()
    }

    /// The lowest version a live lease holds on each shard that has one, as of `now`.
    pub(super) fn floors(&self, now: Instant) -> BTreeMap<ShardId, Version> {
        let mut floors: BTreeMap<ShardId, Version> = BTreeMap::new();
        for lease in self.held.values().filter(|lease| lease.until > now) {
            for shard in &lease.shards {
                let floor = floors.entry(*shard).or_insert(lease.at);
                *floor = (*floor).min(lease.at);
            }
        }
        floors
    }

    fn purge(&mut self, now: Instant) { self.held.retain(|_, lease| lease.until > now); }
}

fn lapsed(id: u64) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::CUT_RETIRED, "The read lease lapsed or home does not hold it: the cut it held may be trimmed")
        .with_context("lease", id.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shards(ids: &[u32]) -> BTreeSet<ShardId> { ids.iter().map(|id| ShardId(*id)).collect() }

    #[test]
    fn a_lease_holds_its_version_on_each_of_its_shards_until_it_is_released() {
        let (mut leases, now) = (ReadLeases::default(), Instant::now());
        let low = leases.take(shards(&[1, 2]), Version(4), None, Version(0), now).unwrap();
        let high = leases.take(shards(&[2]), Version(9), None, Version(0), now).unwrap();
        assert_eq!(leases.floor(ShardId(1), now), Some(Version(4)));
        assert_eq!(leases.floor(ShardId(2), now), Some(Version(4)), "the lowest lease on a shard is its floor");
        assert_eq!(leases.floor(ShardId(3), now), None);
        leases.release(low.id);
        assert_eq!((leases.floor(ShardId(1), now), leases.floor(ShardId(2), now)), (None, Some(Version(9))));
        leases.release(low.id);
        leases.release(high.id);
        assert!(leases.floors(now).is_empty());
    }

    #[test]
    fn lease_and_trim_intent_exclude_each_other_at_the_selected_owner_and_cut() {
        let (mut leases, now) = (ReadLeases::default(), Instant::now());
        let owner = ShardId(2);
        let at = Version(4);
        let frontier = Version(9);
        let held = leases.take(shards(&[1, 2]), at, None, Version(0), now).unwrap();
        assert_eq!(leases.begin_trim(owner, frontier, now).unwrap_err().code, rtdb_writer::errors::INCOMPLETE);
        leases.begin_trim(owner, at, now).unwrap();

        let expired = now + READ_LEASE_TTL;
        leases.begin_trim(owner, frontier, expired).unwrap();
        assert_eq!(leases.renew(held.id, expired).unwrap_err().code, rtdb_writer::errors::CUT_RETIRED);
        leases.begin_trim(owner, at, expired).unwrap();

        assert_eq!(leases.take(shards(&[1, 2]), at, None, Version(0), expired).unwrap_err().code,
            rtdb_writer::errors::CUT_RETIRED);
        assert!(leases.take(shards(&[1]), at, None, Version(0), expired).is_ok());
        assert!(leases.take(shards(&[2]), frontier, None, Version(0), expired).is_ok());
    }

    #[test]
    fn a_lease_whose_holder_died_lapses_after_its_ttl_and_a_renewal_after_that_is_refused_cut_retired() {
        let (mut leases, now) = (ReadLeases::default(), Instant::now());
        let lease = leases.take(shards(&[1]), Version(4), None, Version(0), now).unwrap();
        assert_eq!(lease.ttl, READ_LEASE_TTL);
        let before = now + READ_LEASE_TTL - Duration::from_millis(1);
        assert_eq!(leases.floor(ShardId(1), before), Some(Version(4)));
        let after = now + READ_LEASE_TTL;
        assert_eq!(leases.floor(ShardId(1), after), None, "a lapsed lease holds nothing: the seated trim proceeds");
        let refused = leases.renew(lease.id, after).unwrap_err();
        assert_eq!(refused.code.name, rtdb_writer::errors::CUT_RETIRED.name);
        assert_eq!(leases.floor(ShardId(1), after), None);
    }

    #[test]
    fn a_renewal_extends_the_lease_but_never_past_its_maximum() {
        let (mut leases, start) = (ReadLeases::default(), Instant::now());
        let lease = leases.take(shards(&[1]), Version(4), None, Version(0), start).unwrap();
        let (mut now, edge) = (start, start + READ_LEASE_MAX - Duration::from_secs(1));
        while now < edge {
            now = (now + READ_LEASE_TTL / 2).min(edge);
            let renewed = leases.renew(lease.id, now).unwrap();
            assert!(renewed.ttl <= READ_LEASE_TTL);
            assert!(now + renewed.ttl <= start + READ_LEASE_MAX, "a renewal is clamped to the maximum");
        }
        assert_eq!(leases.renew(lease.id, edge).unwrap().ttl, Duration::from_secs(1), "one second of the maximum is left");
        let end = start + READ_LEASE_MAX;
        assert_eq!(leases.floor(ShardId(1), end), None, "at the maximum the lease holds nothing, however often it was renewed");
        assert!(leases.renew(lease.id, end).is_err());
    }

    #[test]
    fn a_lease_home_never_held_is_refused_on_renewal() {
        let (mut leases, now) = (ReadLeases::default(), Instant::now());
        assert_eq!(leases.renew(7, now).unwrap_err().code.name, rtdb_writer::errors::CUT_RETIRED.name);
    }
}
