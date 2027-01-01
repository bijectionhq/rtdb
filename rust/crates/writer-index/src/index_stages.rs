//! Durable work for activating the projections of a declared schema.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;

use rtdb_fold_contract::obligations::DueReporter;
use rtdb_value::error::Result;
use uuid::Uuid;

fn stage_registry(head: &rtdb_fold_persisted::HeadState) -> Option<rtdb_storage_encoding::id::TableRef> {
    let registry = rtdb_tx_derive::typed::cells::definitions();
    let catalog = head.catalog().tables().any(|table| *table == registry);
    let live = !catalog && head.live().table_names().any(|table| *table == registry);
    registry_step::registry_needed(catalog, live).then_some(registry)
}

/// One stamped activation per table, reconstructed at the captured cut.
pub async fn standing_index_stages(
    head: &rtdb_fold_persisted::HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>, cut: rtdb_storage_encoding::coord::TimedCut,
) -> Result<Vec<rtdb_domain::typed_tables::IndexActivation>> {
    let Some(registry) = stage_registry(head) else { return Ok(Vec::new()); };
    let stored = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        head, buffers, memory, &registry, cut.basis.position(), cut.system_time,
    ).await?;
    rtdb_tx_derive::typed::derive::registry_live_definitions(&stored.rows)?.into_values()
        .filter_map(|defined| registry_step::first_stage(&defined.staged).map(|stage| stage.activation(&defined.def.table)))
        .collect()
}

/// Arms activation jobs before the append carrying them can become durable.
pub async fn arm_index_stages(
    reporter: &dyn DueReporter, database: Uuid,
    frame: &rtdb_tx_derive::adapter::SubmitFrame,
) -> Result<()> {
    use rtdb_submit::submit::{BatchOutcome, Lineage, Write};

    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Ok(()); };
    for write in writes {
        let Write::Define { def, lineage: Lineage::Evolves { staged, .. }, .. } = write else { continue; };
        if let Some(stage) = registry_step::first_stage(staged) {
            reporter.arm_index_activation(database, stage.activation(&def.table)?).await?;
        }
    }
    Ok(())
}
