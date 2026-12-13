//! Home's issued bounds (SHARD-v2 R60 §1 F1): for each shard writing its own database, a monotone, durable upper bound on every
//! version at which it owes or receives a record.
//!
//! **What it covers.** Every version home takes for a shard writing its own log (a plain grant, a frame home owes it, its beacon,
//! its `Adopted`), every version of a cross-shard transaction that names it as a participant (its `Xact` pair, escrow system
//! transactions included, and the `ScopedGrant` membership the grant opens), and the version of a `Place` it receives. Home's
//! gating global records need no coverage: a successor catches them up from home's log.
//!
//! **The discipline is the lease's** (V7).
//! A grant above a shard's durable issued bound waits for a Control Lease carrying the raise.
//! The lease's version bound covers every shard waiting for that round, so common grants need no separate append.
//! The placement fold retains each bound by maximum and includes it in home's checkpoint.
//! Full Marks carry the durable bounds from their prefix.
//!
//! A declared loss chooses its cut from the durable bound ([`Home::issued`]): `c_s` is the head when `issued_s ≤ f_s`, else
//! `f_s`. The vector of last grants, which a release lowers, never chooses a cut.

use crate::HeadPlacement as _;
use std::collections::BTreeMap;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::MarkIssued;
use rtdb_value::coord::Version;
use rtdb_value::error::Result;

use super::{Home, HomeState, own::Lease};

/// The bounds home asked raised and no durable Lease covers yet, under home's lock.
#[derive(Default)]
pub(super) struct IssuedLedger {
    /// The bound each shard waits on.
    wanted: BTreeMap<ShardId, Version>,
}

impl IssuedLedger {
    /// Forgets every raise the durable bounds `durable` cover: the Lease that carried it landed.
    pub(super) fn landed(&mut self, durable: impl Fn(ShardId) -> Option<Version>) {
        self.wanted.retain(|shard, wanted| durable(*shard).is_none_or(|bound| bound < *wanted));
    }
}

impl HomeState {
    /// The shards among `named`, `seat` first, whose versions a take must stay within the issued bound of: those writing their own
    /// database. Home and a shard whose stream is in home's log are read back from home's log by a resumed home.
    pub(super) fn issued_shards(&self, seat: ShardId, named: &[ShardId]) -> Vec<ShardId> {
        let placement = self.meta.shard_placement();
        let mut shards: Vec<ShardId> = std::iter::once(seat).chain(named.iter().copied())
            .filter(|shard| *shard != ShardId::HOME && placement.stream_of(*shard).is_some()).collect();
        shards.sort_unstable();
        shards.dedup();
        shards
    }

    /// Asks each of `shards` raised to cover `last`, at least to the lease home holds (one raise per lease), where its durable
    /// bound does not. Answers whether one was asked.
    pub(super) fn want_issued(&mut self, shards: &[ShardId], last: Version) -> bool {
        let lease = self.own.lease.map_or(Version(0), |lease| lease.through);
        let mut asked = false;
        for &shard in shards {
            if self.meta.shard_placement().issued(shard).is_some_and(|bound| Version(bound) >= last) {
                continue;
            }
            let wanted = self.issued.wanted.entry(shard).or_insert(last);
            *wanted = (*wanted).max(last).max(lease);
            asked = true;
        }
        asked
    }

    /// The bounds the next Lease names: every raise asked, each raised to `renewal`'s bound (the
    /// raise rides it), and, in a full Mark, every durable bound too.
    pub(super) fn issued_listing(&mut self, full: bool, renewal: Option<Lease>) -> Vec<MarkIssued> {
        if let Some(lease) = renewal {
            for wanted in self.issued.wanted.values_mut() {
                *wanted = (*wanted).max(lease.through);
            }
        }
        let mut listing: BTreeMap<ShardId, Version> = BTreeMap::new();
        if full {
            listing.extend(self.meta.shard_placement().issued_bounds().map(|(shard, version)| (shard, Version(version))));
        }
        for (&shard, &wanted) in &self.issued.wanted {
            let held = listing.entry(shard).or_insert(wanted);
            *held = (*held).max(wanted);
        }
        listing.into_iter().map(|(shard, version)| MarkIssued { shard, version: version.0 }).collect()
    }
}

impl Home {
    /// `shard`'s durable issued bound (SHARD-v2 R60 §1 F1): no version above it is one at which `shard` owes or receives a record,
    /// until a later durable Lease raises it. `None` where nothing was ever issued to it as a shard writing its own database.
    /// What a declared loss chooses its cut from: `c_s` is the head when the bound is at or below the shard's durable frontier.
    pub fn issued(&self, shard: ShardId) -> Option<Version> { self.lock().meta.shard_placement().issued(shard).map(Version) }

    /// F1: checks that `last`, the highest version of a take not yet made, is within the durable issued bound of every shard of
    /// `shards`. Past one, the take is refused [`SHARD_LEASE_DUE`](crate::errors::SHARD_LEASE_DUE) and a Lease raising the bound
    /// starts: its landing wakes every grant loop that waits, as a lease renewal's does.
    pub(super) fn check_issued(&self, state: &mut HomeState, shards: &[ShardId], last: Version) -> Result<()> {
        if !state.want_issued(shards, last) {
            return Ok(());
        }
        self.start_renewal(state);
        Err(super::own::lease_due())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_raise_is_forgotten_once_a_durable_bound_covers_it() {
        let mut ledger = IssuedLedger::default();
        ledger.wanted.insert(ShardId(1), Version(100));
        ledger.wanted.insert(ShardId(2), Version(200));
        ledger.landed(|shard| (shard == ShardId(1)).then_some(Version(100)).or((shard == ShardId(2)).then_some(Version(150))));
        assert_eq!(ledger.wanted.keys().copied().collect::<Vec<_>>(), vec![ShardId(2)], "a bound below the raise leaves it asked");
    }
}
