//! Durable work for activating the projections of a declared schema.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;

use rtdb_fold_persisted::obligations::DueReporter;
use rtdb_value::error::Result;
use uuid::Uuid;

/// One stamped activation per table, reconstructed at the captured cut.
pub async fn standing_index_stages(
    head: &rtdb_fold_persisted::HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>, cut: rtdb_storage_encoding::coord::TimedCut,
) -> Result<Vec<rtdb_domain::typed_tables::IndexActivation>> {
    let registry = rtdb_tx_derive::typed::cells::definitions();
    let catalog = head.catalog().tables().any(|table| *table == registry);
    let live = !catalog && head.live().table_names().any(|table| *table == registry);
    if !registry_step::registry_needed(catalog, live) { return Ok(Vec::new()); }
    let stored = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        head, buffers, memory, &registry, cut.basis.position(), cut.system_time,
    ).await?;
    let mut activations = Vec::new();
    for defined in rtdb_tx_derive::typed::derive::registry_live_definitions(&stored.rows)?.into_values() {
        if let Some(stage) = defined.staged.first() { activations.push(stage.activation(&defined.def.table)?); }
    }
    Ok(activations)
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
        if let Some(stage) = staged.first() {
            reporter.arm_index_activation(database, stage.activation(&def.table)?).await?;
        }
    }
    Ok(())
}
