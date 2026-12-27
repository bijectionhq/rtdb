//! The leases of the staged indexes that a database defines, and when each is armed.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod registry_step;

use rtdb_fold_persisted::obligations::DueReporter;
use rtdb_value::error::Result;
use uuid::Uuid;

/// The leases of every staged index that `head` defines at `cut`, live or not: each stands until its expiry ran. They hold no
/// row of the application.
pub async fn standing_index_stages(
    head: &rtdb_fold_persisted::HeadState, buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    memory: &std::sync::Arc<rtdb_budget::memory::MemoryBudget>, cut: rtdb_value::coord::TimedCut,
) -> Result<Vec<rtdb_domain::typed_tables::IndexStageExpiry>> {
    let registry = rtdb_tx::typed::cells::definitions();
    let catalog = head.catalog().tables().any(|table| *table == registry);
    let live = !catalog && head.live().table_names().any(|table| *table == registry);
    if !registry_step::registry_needed(catalog, live) { return Ok(Vec::new()); }
    let stored = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        head, buffers, memory, &registry, cut.basis.position(), cut.system_time,
    ).await?;
    let mut expiries = Vec::new();
    for defined in rtdb_tx::typed::derive::registry_live_definitions(&stored.rows)?.into_values() {
        for stage in &defined.staged { expiries.push(stage.expiry(&defined.def.table)?); }
    }
    Ok(expiries)
}

/// Arms leases before the append carrying them can become durable.
pub async fn arm_index_stages(
    reporter: &dyn DueReporter, database: Uuid,
    record: &rtdb_format::log_record::ContinuingRecord, sections: &rtdb_history::Entry,
    facts: &dyn rtdb_format::log_record::RecordFacts,
) -> Result<()> {
    use rtdb_typed_model::{judge::BatchOutcome, submit::{Lineage, Write}};

    let projection = rtdb_format::log_record::record_projection(record, facts)?;
    let Some(tx) = rtdb_tx::log_entry::frame_transaction(&projection, sections)? else { return Ok(()); };
    let Some(frame) = tx.adapter_frame().map(rtdb_tx::adapter::SubmitFrame::decode).transpose()? else {
        return Ok(());
    };
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { return Ok(()); };
    for write in writes {
        let Write::Define { def, lineage: Lineage::Evolves { staged, .. }, .. } = write else { continue; };
        for stage in staged.iter().filter(|stage| {
            rtdb_index::lifecycle::stage_live_at(tx.receipt().system_time.0, stage.expires_at_micros)
        }) {
            reporter.arm_index_stage_expiry(database, stage.expiry(&def.table)?).await?;
        }
    }
    Ok(())
}
