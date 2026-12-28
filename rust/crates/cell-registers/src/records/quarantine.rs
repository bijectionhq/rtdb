//! Equivocation evidence and quarantine state transitions.

#[path = "quarantine_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod quarantine_step;

use crate::standing::quarantined;

use super::*;
use rtdb_store::register::{Exchanged, unsettled};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod step;

pub use step::{QuarantineBound, QuarantineRecord, QuarantineStatus};

/// Create-only quarantine evidence referenced by `Standing::Live { quarantine }` (`ControlFamily::QuarantineEvidence`).
/// Its key and its body name the database, and nothing deletes it: it outlives the Drop and the disposal of that database.
/// It holds a genesis and signed seals, so no customer data stays in it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineEvidenceRecord {
    pub database: Db,
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
}

impl QuarantineEvidenceRecord {
    /// Content digest linking `Standing`'s compact `Quarantine` mark to this evidence record.
    pub fn digest(&self) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rtdb/quarantine-evidence/v1\0");
        hasher.update(self.database.0.as_bytes());
        let (genesis, (tag, held), sent) = quarantine_step::evidence_lengths(
            self.genesis.len(), self.held.as_ref().map(Vec::len), self.sent.len(),
        );
        hasher.update(genesis.to_be_bytes());
        hasher.update(&self.genesis);
        hasher.update([tag]);
        if let Some((length, seal)) = held.zip(self.held.as_ref()) {
            hasher.update(length.to_be_bytes());
            hasher.update(seal);
        }
        hasher.update(sent.to_be_bytes());
        hasher.update(&self.sent);
        hasher.finalize().into()
    }
}

impl ControlRecords {
    pub fn quarantine_evidence(&self) -> Register<QuarantineEvidenceRecord> { self.store.family(ControlFamily::QuarantineEvidence.declaration()) }

    pub fn quarantine_evidence_key(&self, cell: &Cell, db: Db, digest: &[u8; 32]) -> Result<RegisterKey> {
        let database = db.to_string();
        let digest = rtdb_storage_encoding::ordered_hex::hex_bytes(digest);
        ControlFamily::QuarantineEvidence.key(cell.as_str(), &quarantine_step::evidence_suffix(database.as_str(), digest.as_str()))
    }

    pub async fn read_quarantine_evidence(&self, cell: &Cell, db: Db, digest: &[u8; 32]) -> Result<QuarantineEvidenceRecord> {
        let key = self.quarantine_evidence_key(cell, db, digest)?;
        self.quarantine_evidence().read(&key).await?.map(|record| record.value)
            .filter(|record| record.database == db && record.digest() == *digest)
            .ok_or_else(|| Anomaly::from_code(crate::errors::QUARANTINE_EVIDENCE,
                format!("{db}'s quarantine mark does not open its recorded incident")))
    }

    pub fn quarantines(&self) -> RemovableRegister<QuarantineRecord> { self.store.removable(removable_family!(ControlFamily::Quarantine.declaration())) }

    pub fn quarantine_key(&self, cell: &Cell, db: Db) -> Result<RegisterKey> {
        ControlFamily::Quarantine.key(cell.as_str(), &[&db.to_string()])
    }

    pub async fn quarantine(&self, cell: &Cell, db: Db) -> Result<Option<QuarantineRecord>> {
        Ok(self.observe_quarantine(cell, db).await?.map(|record| record.value))
    }

    pub async fn observe_quarantine(&self, cell: &Cell, db: Db) -> Result<Option<Tagged<QuarantineRecord>>> {
        self.quarantines().read(&self.quarantine_key(cell, db)?).await
    }

    pub async fn require_clear_quarantine(&self, cell: &Cell, db: Db) -> Result<()> {
        let active = self.quarantine(cell, db).await?.map(|record| record.active());
        if !quarantine_step::clear(active) {
            return Err(quarantined(db));
        }
        Ok(())
    }

    pub async fn record_quarantine(&self, cell: &Cell, db: Db, incident: &QuarantineRecord) -> Result<()> {
        let key = self.quarantine_key(cell, db)?;
        let step = |held: Option<&QuarantineRecord>| step::recording::<std::convert::Infallible>(held, incident).cloned();
        use quarantine_step::{Exchange, Failure};
        let outcome = match self.quarantines().exchange(&key, Attempts::UpTo(DEFAULT_CAS_BUDGET), step).await? {
            Exchanged::Written(_) => Exchange::Written,
            Exchanged::Kept(_) => Exchange::Kept,
            Exchanged::Refused(never) => match never {},
            Exchanged::Contended => Exchange::Contended,
            Exchanged::Unsettled => Exchange::Unsettled,
        };
        quarantine_step::recorded(outcome).map_err(|failure| match failure {
            Failure::Contended => quarantined(db),
            Failure::Unsettled => unsettled(key.as_str()),
        })
    }

    /// Forgets how far a disposed database's quarantine was resolved. The evidence of each incident stays.
    pub async fn forget_quarantine(&self, cell: &Cell, db: Db) -> Result<()> {
        self.quarantines().delete(&self.quarantine_key(cell, db)?).await
    }
}
