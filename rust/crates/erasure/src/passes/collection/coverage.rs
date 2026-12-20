//! Generation-range coverage (Pass D law 5): what the collector projects into [`rtdb_reclaim::Coverage`] before any
//! removal or disposal decision, built from the database's stored certification evidence and never from a literal.
//!
//! The newest cold root certifies its generation prefix, and the archive manifest provides the compacted prefix and
//! the ranges of remaining sealed packs.
//! [`StoredGenerations::stored`] covers what is still stored; [`StoredGenerations::through_end`] covers a checked
//! ending's whole range, and [`StoredGenerations::through_loss`] a declared loss's range through its durable point.
//! All are [`CertifiedGenerations::project`]: any gap projects to `Coverage::Unknown`, which the
//! kernel always keeps ([`rtdb_reclaim::decide_object_removal`]) and on which it awaits disposal
//! ([`rtdb_reclaim::disposal_verdict`]).

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeSet;

use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
use rtdb_reclaim::{CertifiedGenerations, Coverage};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_value::error::Result;
use uuid::Uuid;

/// One database's certified generations as its stored roots and sealed evidence packs show them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoredGenerations {
    certified: CertifiedGenerations,
    newest_root: Option<u64>,
    certified_before_first_gap: Option<u64>,
    sealed_through: u64,
}

impl StoredGenerations {
    /// Reads `database`'s newest stored root object and its seal archive manifest.
    pub(crate) async fn read(store: &UnitStore, domain: &str, database: Uuid) -> Result<Self> {
        let rooted = match durable_roots::newest_cold(store, database).await? {
            Some(ColdRoot::Root(root)) => Some(root.through.0),
            Some(ColdRoot::Fork(fork)) => Some(fork.at),
            Some(ColdRoot::Empty { .. } | ColdRoot::Imported(_)) => Some(0),
            None => None,
        };
        let (retired_through, packs) = Archive::new(store, domain, database, logkeeper_contract::Replication::Standard).certified_ranges().await?;
        let generations = packs.into_iter().map(|(first, last)| (first.0, last.0)).collect::<Vec<_>>();
        Ok(Self::from_evidence(rooted, retired_through.0, &generations))
    }

    /// Folds the evidence: `rooted` is the newest stored root's position, `retired_through` the archive's retired
    /// prefix and `packs` the inclusive generation ranges of its sealed packs, in manifest order.
    pub(crate) fn from_evidence(rooted: Option<u64>, retired_through: u64, packs: &[(u64, u64)]) -> Self {
        let mut certified = CertifiedGenerations {
            certified_prefix: rooted.unwrap_or(0),
            certified_frames: BTreeSet::new(),
        };
        // The archive advances this prefix only after retiring its packs under the committed floor.
        certified.compact(retired_through.saturating_add(1), retired_through, retired_through, None);
        let certified_before_first_gap = if let (None, Some(&(first, _))) = (rooted, packs.first())
            && first.saturating_sub(1) > certified.certified_prefix
        {
            let before_gap = certified.certified_prefix;
            // Stored coverage starts at the first remaining pack. A checked end still sees the gap.
            certified.certified_prefix = first - 1;
            Some(before_gap)
        } else {
            None
        };
        for &(first, last) in packs {
            if last <= certified.certified_prefix {
                continue;
            }
            if first <= certified.certified_prefix.saturating_add(1) {
                certified.certified_prefix = last;
            } else {
                certified.certified_frames.extend(first..=last);
            }
        }
        let sealed_through = packs.last().map_or(retired_through, |&(_, last)| last);
        Self { certified, newest_root: rooted, certified_before_first_gap, sealed_through }
    }

    pub(super) fn newest_root(&self) -> Option<u64> { self.newest_root }

    /// Coverage of every generation the database still stores evidence for.
    pub(crate) fn stored(&self) -> Coverage {
        let after = self.certified.certified_prefix;
        self.certified.project(after, after.max(self.sealed_through))
    }

    /// Coverage of a checked ending's range, through its `end` position.
    pub(crate) fn through_end(&self, end: u64) -> Coverage {
        let after = self.certified_before_first_gap.unwrap_or(self.certified.certified_prefix);
        self.certified.project(after, end.max(self.sealed_through))
    }

    /// A checked contiguous terminal segment supplies only [first, end].
    /// Even a completely opened tail cannot fill an earlier archive gap,
    /// explain evidence past the selected cut, or publish a catalog.
    pub(super) fn through_held_end(&self, first: u64, end: u64) -> Coverage {
        if first == 0 || first > end || self.sealed_through > end
            || self.newest_root.is_some_and(|root| root > end)
            || self.certified_before_first_gap.is_some() || self.stored() != Coverage::Known
        {
            return Coverage::Unknown;
        }
        let prefix = self.certified.certified_prefix;
        self.certified.project(prefix, prefix.max(first - 1))
    }

    /// Coverage of a declared loss's range. With checked loss evidence naming the `durable` point, only the
    /// generations through it must be certified: those above it, up to the volatile `end`, will never be, and the
    /// checked loss evidence itself certifies them dead (Known-unreachable). Without that evidence the whole range
    /// through `end` must be certified, as for any other ending.
    pub(crate) fn through_loss(&self, durable: Option<u64>, end: u64) -> Coverage {
        match durable {
            Some(durable) => {
                let live_through = rtdb_reclaim::kernel_step::loss_live_through(durable, end);
                let after = self.certified.certified_prefix;
                if let Some(before_gap) = self.certified_before_first_gap
                    && live_through > before_gap
                {
                    self.certified.project(before_gap, live_through)
                } else {
                    self.certified.project(after, live_through.max(after))
                }
            }
            None => self.through_end(end),
        }
    }
}
