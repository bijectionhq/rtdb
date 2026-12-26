//! Generation-range coverage (Pass D law 5): what the collector projects into [`rtdb_reclaim::Coverage`] before any
//! removal or disposal decision, built from the database's stored certification evidence and never from a literal.
//!
//! The newest cold root certifies its generation prefix, and the archive manifest provides the compacted prefix and
//! the ranges of remaining sealed packs.
//! [`StoredGenerations::stored`] covers what is still stored; [`StoredGenerations::through_end`] covers a checked
//! ending's whole range, and [`StoredGenerations::through_loss`] a declared loss's range through its durable point.
//! The module `certified` states what Known means and proves each answer. Any gap, any overlap of packs and any evidence
//! past the end is `Coverage::Unknown`, except that a declared loss names a root past its end ([`LossCoverage`]).
//! On Unknown the kernel always keeps ([`rtdb_reclaim::decide_object_removal`]) and awaits disposal ([`rtdb_reclaim::disposal_verdict`]).

#[path = "coverage_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The step contracts and loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod coverage_step;
use coverage_step as step;

use rtdb_unit_store::unit_store::UnitStore;

use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
use rtdb_reclaim::{Coverage, admitted_drop_coverage};
use rtdb_lineage::lineage::unread::DisposedUnread;
use rtdb_reclaim_ledger::{collection::{CollectionRecords, DisposalEnd}, seal_archive::Archive};
use rtdb_value::error::Result;
use uuid::Uuid;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gaps;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod certified;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leftover;

/// Whether one of the positions `roots` lies past `end`, the point where the successor of a lost database starts.
pub(super) fn leaves_past(end: u64, roots: &[u64]) -> bool { leftover::any_past(end, roots) }

/// What the stored evidence says of a declared loss.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct LossCoverage {
    pub(crate) coverage: Coverage,
    /// The position of the newest root past the end. The disposal owes its removal with the rest.
    pub(crate) leftover: Option<u64>,
}

fn ending_kind(ending: DisposalEnd) -> step::Ending {
    match ending {
        DisposalEnd::Dropped { end } => step::Ending::Drop(end),
        DisposalEnd::UnsealedFork { .. } | DisposalEnd::Unborn | DisposalEnd::DeclaredLoss => step::Ending::Other,
    }
}

async fn admitted_end(records: &CollectionRecords<'_>, database: Uuid) -> Result<Option<u64>> {
    let first = records.tombstones(database).await?.first().map(|stone| ending_kind(stone.ending()));
    match step::after_tombstone(first) {
        step::Lookup::Resolved(end) => Ok(end),
        step::Lookup::Retirement => {
            let retired = records.final_retirement(database).await?.map(|record| ending_kind(record.ending));
            Ok(step::drop_end(retired))
        }
    }
}

/// Coverage of what a database admitted to disposal still stores. A drop admitted with a durable unread incident has
/// nothing left to certify: its ending, and not its coverage, released its objects.
pub(super) async fn disposing(store: &UnitStore, domain: &str, database: Uuid) -> Result<Coverage> {
    let stored = StoredGenerations::read(store, domain, database).await?.stored();
    if !step::needs_ending(stored == Coverage::Known) { return Ok(stored); }
    let records = CollectionRecords::new(store);
    let Some(end) = admitted_end(&records, database).await? else { return Ok(stored) };
    let incident = DisposedUnread::of(store, database).await?.map(|incident| incident.end);
    Ok(admitted_drop_coverage(stored, step::incident_matches(end, incident)))
}

/// One database's certified generations as its stored roots and sealed evidence packs show them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoredGenerations(certified::Certified);

impl StoredGenerations {
    /// Reads `database`'s newest stored root object that opens and its seal archive manifest.
    pub(crate) async fn read(store: &UnitStore, domain: &str, database: Uuid) -> Result<Self> {
        let rooted = match durable_roots::newest_readable(store, database).await? {
            Some(Ok(ColdRoot::Root(root))) => Some(root.through.0),
            Some(Ok(ColdRoot::Fork(fork))) => Some(fork.at),
            Some(Ok(ColdRoot::Empty { .. } | ColdRoot::Imported(_))) => Some(0),
            // Root objects that do not open are still stored, and they certify no generation. The positions up to the root
            // that a fork was born on are no generations of its own, and its birth reference names that root too.
            Some(Err(_)) => Some(rtdb_lineage::lineage::incoming_birth_catalog(store, database).await?.map_or(0, |(_, (at, _))| at)),
            None => None,
        };
        let (retired_through, packs) = Archive::new(store, domain, database, logkeeper_contract::Replication::Standard).certified_ranges().await?;
        let generations = packs.into_iter().map(|(first, last)| (first.0, last.0)).collect::<Vec<_>>();
        Ok(Self::from_evidence(rooted, retired_through.0, &generations))
    }

    /// `rooted` is the newest stored root's position, `retired_through` the archive's retired prefix and `packs` the
    /// inclusive generation ranges of its sealed packs, in manifest order.
    pub(crate) fn from_evidence(rooted: Option<u64>, retired_through: u64, packs: &[(u64, u64)]) -> Self {
        Self(certified::Certified { root: rooted, retired: retired_through, packs: packs.to_vec() })
    }

    pub(crate) fn newest_root(&self) -> Option<u64> { self.0.root }

    /// Coverage of every generation the database still stores evidence for.
    pub(crate) fn stored(&self) -> Coverage { Coverage::certified(self.0.stored()) }

    /// Coverage of a checked ending's range, through its `end` position.
    pub(crate) fn through_end(&self, end: u64) -> Coverage { Coverage::certified(self.0.through_end(end)) }

    /// A checked contiguous terminal segment supplies only [first, end].
    /// Even a completely opened tail cannot fill an earlier archive gap,
    /// explain evidence past the selected cut, or publish a catalog.
    pub(super) fn through_held_end(&self, first: u64, end: u64) -> Coverage {
        Coverage::certified(self.0.through_held_end(first, end))
    }

    /// The inclusive ranges of `[1, end]` that nothing certifies, given a last segment opened from `held_from`. `None`
    /// where the evidence contradicts the end or leaves no gap, which no exemption may explain. `stored_through` is `end`, or
    /// the position after it where a restore that ended with the database stored its record.
    pub(super) fn uncovered(&self, end: u64, stored_through: u64, held_from: Option<u64>) -> Option<Vec<(u64, u64)>> {
        let inside = gaps::stays_within(self.0.sealed_through(), self.0.root, stored_through);
        if !step::search_gaps(inside, end) { return None; }
        let mut ranges = self.0.ranges();
        ranges.extend(gaps::last_segment(held_from, end));
        if step::needs_sort(&ranges) { ranges.sort_unstable(); }
        let gaps = gaps::gaps(&ranges, end);
        step::has_gap(gaps.len()).then_some(gaps)
    }

    /// Coverage of a declared loss's range. With checked loss evidence naming the `durable` point, only the
    /// generations through it must be certified: those above it, up to the volatile `end`, will never be, and the
    /// checked loss evidence itself certifies them dead (Known-unreachable). Without that evidence the whole range
    /// through `end` must be certified, as for any other ending.
    ///
    /// A root past `end` is no contradiction and is named. Without the evidence it is one, as for any other ending.
    pub(crate) fn through_loss(&self, durable: Option<u64>, end: u64) -> LossCoverage {
        match durable {
            Some(durable) => {
                let live_through = rtdb_reclaim::kernel_step::loss_live_through(durable, end);
                let loss = self.0.through_loss(live_through, end);
                LossCoverage { coverage: Coverage::certified(loss.known), leftover: loss.leftover }
            }
            None => LossCoverage { coverage: self.through_end(end), leftover: None },
        }
    }
}
