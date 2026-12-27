//! The seals that a standing names by their digest. Each is an object of its own beside the head of its database.

use rtdb_cell_registers::standing::KeptSeal;
use rtdb_log::{DatabaseLog, EvidenceDigest, EvidenceKind, log_error, write_error};
use rtdb_value::error::Result;

/// Stores `seal` and answers the name that a standing holds of it. It comes before the write of the head that names it.
/// A write that then fails leaves an object that the disposal of the database deletes.
pub async fn keep(log: &DatabaseLog, seal: &KeptSeal) -> Result<EvidenceDigest> {
    log.keep_evidence(EvidenceKind::FenceSeal, seal.encode()?).await.map_err(write_error)
}

/// The seal that a standing names. A missing or altered object is refused, and never reads as a cut without a seal.
pub async fn read(log: &DatabaseLog, named: Option<EvidenceDigest>) -> Result<Option<KeptSeal>> {
    let Some(named) = named else { return Ok(None) };
    let body = log.evidence(EvidenceKind::FenceSeal, named).await.map_err(log_error)?;
    KeptSeal::decode(&body).map(Some)
}
