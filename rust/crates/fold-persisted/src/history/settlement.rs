//! When a database may drop the caps of the forks and restores behind it.
//!
//! A restore, or a fork below its basis root, leaves what it kept as it is and reads it under a cap: the files of the
//! catalog, and the runs its cold archive names, which left the catalog. The `ForkMaterialized` record drops the caps, so
//! every row a cap still hides would read again after it. The record is formed here alone, from the live head: its own
//! caps, never those the last root recorded, since a restore is in the log before any root names its cap, and everything
//! it can open ([`HeadState::held`]).
//!
//! A manifest is judged by the highest coordinate of its runs. One that was in the archive when a cap was born lies wholly
//! at or below the cap, so it waits. One offloaded later holds no run that needed a cap
//! ([`HeadState::check_cold_archive`]), so it hides nothing whatever its coordinates.

use rtdb_history::{Entry, lineage::ForkMaterialized};
use rtdb_value::{coord::Version, error::Result, schema::Framed};

use crate::HeadState;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decision;
pub use decision::{Held, Settled, Settlement};

impl Settled {
    /// The record that drops the caps. It holds for the head it was decided on, so nothing may be ordered in between.
    pub fn record(&self) -> Result<Entry> {
        Entry::new(vec![Framed::encode(&ForkMaterialized { at: Version(self.at()) })?])
    }
}

impl HeadState {
    fn caps(&self) -> Vec<u64> { self.meta.fork_caps().iter().map(|cap| cap.at).collect() }

    fn birth(&self) -> Option<u64> { self.meta.fork_edge().map(|edge| edge.frontier.0) }

    /// An archived run or manifest that reaches `through`. It is the parent's while it ends at or below the birth version.
    fn archived(&self, through: Version) -> Held {
        let inherited = self.meta.inherited_birth_version().is_some_and(|birth| through <= birth);
        Held { capped_at: through.0, inherited }
    }

    fn held_archive(&self) -> impl Iterator<Item = Held> + '_ {
        self.meta.cold_index().iter().flat_map(|(_, archive)| &archive.manifests)
            .map(|manifest| self.archived(manifest.max_through.0))
    }

    /// Everything this head can open: each file of its catalog and each manifest of its cold archive. It loads every
    /// table's leaf pages.
    async fn held(&self) -> Result<Vec<Held>> {
        let catalog = self.catalog();
        let mut held: Vec<Held> = self.held_archive().collect();
        for table in catalog.tables() {
            held.extend(catalog.tries(table).await?.files().iter()
                .map(|file| Held { capped_at: file.capped_at.0, inherited: file.admitted == Version(0) }));
        }
        Ok(held)
    }

    /// Whether this head's caps and birth edge may be dropped.
    pub async fn settlement(&self) -> Result<Settlement> {
        let (caps, edge) = (self.caps(), self.birth());
        if caps.is_empty() && edge.is_none() { return Ok(Settlement::Free); }
        Ok(decision::decide(&caps, edge, &self.held().await?))
    }

    /// Whether offloading a run that reaches `through` should wait for the caps to be dropped. A rewritten file needs no
    /// cap, but an archived run is judged by its coordinates alone, so offloading it first would hold the caps for as long
    /// as the archive names it. Once the archive holds them anyway, waiting gains nothing.
    pub fn offload_awaits_settlement(&self, through: Version) -> bool {
        let (top, edge) = (decision::top(&self.caps()), self.birth());
        self.archived(through).waits_for(top, edge) && !self.held_archive().any(|held| held.waits_for(top, edge))
    }
}
