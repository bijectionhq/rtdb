//! What the head of a rebuilt root names.
//!
//! A rebuilt root's files hold every selected version of the state it came from, the archived ones included: the walk that
//! wrote them reads the cold archive under the caps, the masks and the filter in force. The archive itself was written
//! before any of those applied, so a root that still named it would bring back what they hid, and would hold every other
//! archived version twice.

use super::{ColdArchiveIndex, DbHead, Head, HostRegisters, IndexHead};
use crate::census::CensusHostRegister;

impl DbHead {
    /// This head as the root of a rebuilt catalog records it, naming no archived run.
    pub fn rebuilt(&self) -> Self {
        // Every register is named, so a new one that can open an object takes a side here.
        let Head { index, rest: HostRegisters(CensusHostRegister { history: _, filtered_birth: _, persisted: _ }, _) } = self;
        let IndexHead {
            cold_index, // dropped: the rebuilt files hold what it held
            staging: _, // kept: this database's own pages, and a birth starts with none
            instant_series: _, // kept: its blocks travel inside the head, and a filtered birth selects them by series
            catalog: _, // kept: it names a root by digest, which nothing opens
            // These name no object.
            cut: _, witness: _, lineage: _, definitions: _, retention: _, admitted: _, erasure: _, grouped_expiry_carries: _,
            total_clearance: _, text_epochs: _, row_addresses: _, generation_floors: _, global_generations: _, owner_counters: _,
            custody_edep: _, revocations: _, fence_floors: _, live: _, limits: _, structural_epochs: _, decided_through: _,
            index_rows: _,
        } = &**index;
        if cold_index.is_empty() { return self.clone(); }
        self.with_cold_index(ColdArchiveIndex::default())
    }
}
