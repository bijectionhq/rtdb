//! Read-only evidence of a cell's durable head, usable without an attached database.

use logkeeper_contract::{CheckpointEvidence, Head};
use rtdb_fold::placed_roots::ColdRoot;
use rtdb_log::{PoolLog, log_error, scoped_head::HeadObservation};
use rtdb_store::directory::{Cell, Db, Registers};
use rtdb_types::{Anomaly, AnomalyCategory, Result, Timestamp, writer_seal::WriterSeal};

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

pub async fn parked_exact(registers: &Registers, cell: &Cell, db: Db, head: &Head) -> Result<Option<WriterSeal>> {
    let Some(checkpoint) = head.checkpoint() else { return Ok(None); };
    let through = checkpoint.through;
    let header = checkpoint.genesis();
    if through < header.base {
        return Err(Anomaly::new(AnomalyCategory::NotFound, rtdb_types::CUT_UNSEALABLE,
            "The fenced segment held no writer batch at its checkpoint cut").with_context("position", through.0.into()));
    }
    let unavailable = || Anomaly::new(AnomalyCategory::Unavailable, "rtdb.adapter/seal-unavailable",
        "The observed checkpoint's exact seal is unavailable");
    let kept = registers.parked_seals().parked_seal(cell, db).await?.ok_or_else(unavailable)?;
    let kept = WriterSeal::decode(&kept.sealed).ok_or_else(|| Anomaly::fault("rtdb.multi/parked-seal", "A kept parked seal does not decode"))?;
    let matches_checkpoint = &kept.genesis.header() == header && kept.seal.is_some_and(|seal| {
        seal.holds(through) && seal.last == through && seal.chain == checkpoint.chain
            && seal.span_valid(header.base) && seal.verifies_batch(header)
            && match &checkpoint.evidence {
                CheckpointEvidence::Committed { batch_seal, .. } => seal.reseals(batch_seal),
                CheckpointEvidence::Sealed { .. } => true,
            }
    });
    if !matches_checkpoint { return Err(unavailable()); }
    Ok(Some(kept))
}

pub(crate) fn cold_root_time(bytes: &[u8]) -> Option<i64> {
    let time = match ColdRoot::decode(bytes).ok()? {
        ColdRoot::Root(root) => Some(root.root_publish.t_through),
        ColdRoot::Fork(root) => root.as_of(),
        ColdRoot::Empty { .. } => None,
    };
    time.filter(|time| *time != Timestamp::MIN).map(|time| time.0)
}
