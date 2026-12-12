//! Generation-range coverage (Pass D law 5): what the collector projects into [`rtdb_reclaim::Coverage`] before any
//! removal or disposal decision, built from the database's stored certification evidence and never from a literal.
//!
//! - The newest stored root object folds every generation through its position (a fork birth root through the
//!   inherited cut, an empty birth root through none), so it is the certified prefix.
//! - Each sealed evidence pack the seal archive's manifest lists certifies every generation of its range one by one.
//!   Packs that continue the prefix without a gap fold into it; the rest stay individual certified generations.
//! - With no root object left (a disposal sweep has deleted them), the stored generations start at the first sealed
//!   pack, or past the archive's retired prefix when no pack is left either.
//!
//! [`StoredGenerations::stored`] covers what is still stored; [`StoredGenerations::through_end`] covers a checked
//! ending's whole range, and [`StoredGenerations::through_loss`] a declared loss's range through its durable point.
//! All are [`CertifiedGenerations::project`]: any gap projects to `Coverage::Unknown`, which the
//! kernel always keeps ([`rtdb_reclaim::decide_object_removal`]) and on which it awaits disposal
//! ([`rtdb_reclaim::disposal_verdict`]).

use rtdb_unit_store::unit_store::UnitStore;
use std::collections::BTreeSet;

use rtdb_fold_persisted::durable_roots::{self, ColdRoot};
use rtdb_reclaim::{CertifiedGenerations, Coverage};
use rtdb_unit_store::seal_archive::Archive;
use rtdb_value::error::Result;
use uuid::Uuid;

/// One database's certified generations as its stored roots and sealed evidence packs show them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct StoredGenerations {
    certified: CertifiedGenerations,
    sealed_through: u64,
}

impl StoredGenerations {
    /// Reads `database`'s newest stored root object and its seal archive manifest.
    pub(crate) async fn read(store: &UnitStore, domain: &str, database: Uuid) -> Result<Self> {
        let rooted = match durable_roots::newest_cold(store, database).await? {
            Some(ColdRoot::Root(root)) => Some(root.through.0),
            Some(ColdRoot::Fork(fork)) => Some(fork.at),
            Some(ColdRoot::Empty { .. }) => Some(0),
            None => None,
        };
        let (retired_through, packs) = Archive::new(store, domain, database).certified_ranges().await?;
        let generations = packs.into_iter().map(|(first, last)| (first.0, last.0)).collect::<Vec<_>>();
        Ok(Self::from_evidence(rooted, retired_through.0, &generations))
    }

    /// Folds the evidence: `rooted` is the newest stored root's position, `retired_through` the archive's retired
    /// prefix and `packs` the inclusive generation ranges of its sealed packs, in manifest order.
    pub(crate) fn from_evidence(rooted: Option<u64>, retired_through: u64, packs: &[(u64, u64)]) -> Self {
        let mut certified_prefix =
            rooted.unwrap_or_else(|| packs.first().map_or(retired_through, |&(first, _)| first.saturating_sub(1)));
        let mut certified_frames = BTreeSet::new();
        let mut gapped = false;
        for &(first, last) in packs {
            if gapped {
                certified_frames.extend(first.max(certified_prefix.saturating_add(1))..=last);
            } else if last <= certified_prefix {
                continue;
            } else if first <= certified_prefix.saturating_add(1) {
                certified_prefix = last;
            } else {
                gapped = true;
                certified_frames.extend(first..=last);
            }
        }
        let sealed_through = packs.iter().map(|&(_, last)| last).max().unwrap_or(0);
        Self { certified: CertifiedGenerations { certified_prefix, certified_frames }, sealed_through }
    }

    /// Coverage of every generation the database still stores evidence for.
    pub(crate) fn stored(&self) -> Coverage {
        let after = self.certified.certified_prefix;
        self.certified.project(after, after.max(self.sealed_through))
    }

    /// Coverage of a checked ending's range, through its `end` position.
    pub(crate) fn through_end(&self, end: u64) -> Coverage {
        self.certified.project(self.certified.certified_prefix, end.max(self.sealed_through))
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
                self.certified.project(after, live_through.max(after))
            }
            None => self.through_end(end),
        }
    }
}
