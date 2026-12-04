//! Read-only evidence of a cell's durable head, usable without an attached database.

use logkeeper_contract::{CheckpointEvidence, Head};
use rtdb_fold::placed_roots::ColdRoot;
use rtdb_log::{PoolLog, log_error, scoped_head::HeadObservation};
use rtdb_store::directory::{Cell, Db, Registers};
use rtdb_store::directory::registers::parked_seal::ParkedSeal;
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, fence_backed::FenceBacked, writer_seal::WriterSeal};

/// Evidence attached to an observed parked head.
pub enum ParkedEvidence {
    Exact(WriterSeal),
    FenceBacked(FenceBacked),
}

pub async fn observe(pool: &PoolLog, db: Db) -> Result<HeadObservation> {
    let log = pool.database(db.0);
    let observed = log.observe_head().await.map_err(log_error)?;
    log.check_head(&observed.head.value).map_err(log_error)?;
    Ok(observed)
}

pub async fn require_scope(
    registers: &Registers, cell: &Cell, pool: &PoolLog, db: Db, observed: &HeadObservation, asked_epoch: u64,
) -> Result<()> {
    let admission = registers.suspensions().admission(cell, db).await?;
    admission.require_scope(&pool.database(db.0).db, observed.writer_epoch, asked_epoch)
}

pub async fn parked(
    registers: &Registers, cell: &Cell, pool: &PoolLog, db: Db, observed: &HeadObservation,
) -> Result<Option<ParkedEvidence>> {
    let Head::Cold { through, chain, .. } = &observed.head.value else { return Ok(None) };
    let Some(checkpoint) = observed.head.value.checkpoint() else { return Ok(None) };
    let header = checkpoint.genesis();
    if *through >= header.base && observed.cut.frame_digest.is_some()
        && let Some(ParkedSeal::Exact { sealed, .. }) = registers.parked_seals().parked_seal(cell, db).await?
        && let Some(kept) = WriterSeal::decode(&sealed)
        && &kept.genesis.header() == header && kept.seal.is_some_and(|seal| {
            seal.holds(*through) && seal.last == *through && seal.chain == *chain
                && seal.span_valid(header.base) && seal.verifies_batch(header)
                && match &checkpoint.evidence {
                    CheckpointEvidence::Committed { batch_seal, .. } => seal.reseals(batch_seal),
                    CheckpointEvidence::Sealed { .. } => true,
                }
        })
    {
        return Ok(Some(ParkedEvidence::Exact(kept)));
    }
    if matches!(&checkpoint.evidence, CheckpointEvidence::Sealed { .. }) {
        let log = pool.database(db.0);
        let fenced = FenceBacked { writer_epoch: observed.writer_epoch, checkpoint: checkpoint.bytes() };
        fenced.verify(log.db.db, observed.writer_epoch, *through, *chain, log.verifier.as_ref())
            .filter(|checkpoint| checkpoint.db.same_database(&log.db)).ok_or_else(rtdb_log::fence_refused)?;
        return Ok(Some(ParkedEvidence::FenceBacked(fenced)));
    }
    Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb.adapter/seal-unavailable",
        "The observed checkpoint's exact seal is unavailable"))
}

pub(crate) fn cold_root_time(bytes: &[u8]) -> Option<i64> {
    let time = match ColdRoot::decode(bytes).ok()? {
        ColdRoot::Root(root) => Some(root.root_publish.t_through),
        ColdRoot::Fork(root) => root.as_of(),
        ColdRoot::Empty { .. } => None,
    };
    time.filter(|time| *time != Timestamp::MIN).map(|time| time.0)
}
