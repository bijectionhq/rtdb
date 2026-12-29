//! Indexes that a definition declares over rows that are already there.
//!
//! No file is ever flushed here, so no maintenance builds their sections later. The declaration cut builds them in memory, from
//! the rows alone, and an opening builds them again. Each such index is then activated by a decision of its own.
use rtdb_fold_persisted::{index::{Repair, build_live_sections, section_coverage}, persisted::whole_rows_at_cut};
use rtdb_storage_encoding::coord::LogId;
use rtdb_submit::submit::Submit;
use rtdb_tx::typed::{cells, derive::{TypedDerivation, registry_live_definitions}};
use rtdb_typed_index::index_projection::maintained_keys;
use rtdb_value::error::Result;

use crate::{engine::Engine, fold_step};

impl Engine {
    async fn definitions(&self) -> Result<TypedDerivation> {
        let (registry, cut) = (cells::definitions(), self.cut());
        if !self.head().live().table_names().any(|table| *table == registry) {
            return Ok(TypedDerivation { cut_time: cut.system_time, definitions: Default::default() });
        }
        let stored = whole_rows_at_cut(
            self.head(), self.buffers(), self.state.memory(), &registry, cut.basis.position(), cut.system_time,
        ).await?;
        Ok(TypedDerivation { cut_time: cut.system_time, definitions: registry_live_definitions(&stored.rows)? })
    }

    /// Whether the newest decision changed a definition.
    pub(crate) fn redefined(&self) -> bool {
        let last = self.head().live().last_writes().get(&cells::definitions())
            .and_then(|write| write.version()).map(|at| at.0);
        fold_step::definition_changed(last, self.cut().basis.position())
    }

    /// Derives every declared section that the rows in memory lack.
    pub(crate) async fn build_sections(&mut self) -> Result<()> {
        let derivation = self.definitions().await?;
        let position = self.cut().basis.position();
        let repair = Repair { memory: self.state.memory(), derivation: &derivation };
        let mut head = self.head().clone();
        for defined in derivation.definitions.values() {
            let table = defined.def.table.table_ref();
            let definition = head.meta.definition_at_version(&table, self.cut().basis.version());
            let generation = fold_step::section_generation(definition.map(|d| d.generation));
            for (.., key) in maintained_keys(defined, generation, derivation.cut_time.0) {
                if !fold_step::needs_sections(section_coverage(head.snapshot(), &key, position).missing) { continue; }
                head = build_live_sections(&head, self.buffers(), &key, position, repair).await?;
            }
        }
        self.state.rebase(head)
    }

    /// One activation for each table whose declared indexes are still staged.
    pub(crate) async fn activations(&self) -> Result<Vec<Submit>> {
        let mut attempt = [0; 32];
        attempt[..8].copy_from_slice(&self.cut().basis.position().to_be_bytes());
        let database = LogId::of(self.id()).bytes();
        self.definitions().await?.definitions.into_values().filter_map(|defined| {
            let stage = fold_step::activation_stage(&defined.staged)?;
            Some(stage.activation(&defined.def.table).map(|work| Submit::activate_index_stage(database, work, attempt)))
        }).collect()
    }
}
