//! Equivocation evidence and quarantine state transitions.

use super::*;

/// Create-only quarantine evidence referenced by `Standing::Live { quarantine }` (`ControlFamily::QuarantineEvidence`).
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
        hasher.update((self.genesis.len() as u32).to_be_bytes());
        hasher.update(&self.genesis);
        if let Some(held) = &self.held {
            hasher.update([1]);
            hasher.update((held.len() as u32).to_be_bytes());
            hasher.update(held);
        } else {
            hasher.update([0]);
        }
        hasher.update((self.sent.len() as u32).to_be_bytes());
        hasher.update(&self.sent);
        hasher.finalize().into()
    }
}

/// Evidence for the first reported equivocation of a database (`ControlFamily::Quarantine`).
/// The byte strings use Logkeeper's canonical codecs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineRecord {
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
    pub status: QuarantineStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum QuarantineStatus {
    Pending,
    Verified(QuarantineBound),
    Accepted { bound: QuarantineBound, successor: [u8; 16] },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantineBound {
    pub through: u64,
    pub seal: Vec<u8>,
}

impl QuarantineRecord {
    pub fn active(&self) -> bool {
        !matches!(self.status, QuarantineStatus::Accepted { .. })
    }
}

pub fn quarantined(db: Db) -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::WRITER_QUARANTINED, format!("Database {db} is quarantined after a writer equivocation"))
}

impl ControlRecords {
    pub fn quarantine_evidence(&self) -> Register<QuarantineEvidenceRecord> { self.store.family(ControlFamily::QuarantineEvidence.declaration()) }

    pub fn quarantines(&self) -> Register<QuarantineRecord> { self.store.family(ControlFamily::Quarantine.declaration()) }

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
        if self.quarantine(cell, db).await?.is_some_and(|record| record.active()) {
            return Err(quarantined(db));
        }
        Ok(())
    }

    pub async fn record_quarantine(&self, cell: &Cell, db: Db, incident: &QuarantineRecord) -> Result<()> {
        let key = self.quarantine_key(cell, db)?;
        let reg = self.quarantines();
        for _ in 0..DEFAULT_CAS_BUDGET {
            let current = reg.read(&key).await?;
            if current.as_ref().is_some_and(|current| current.value.active() || current.value.genesis == incident.genesis) {
                return Ok(());
            }
            let outcome = match current.as_ref() {
                None => reg.create(&key, incident).await?,
                Some(current) => reg.cas(&key, Some(&current.tag), incident).await?,
            };
            if let CasOutcome::Applied(_) = outcome {
                return Ok(());
            }
        }
        Err(quarantined(db))
    }

    pub async fn advance_quarantine(
        &self,
        cell: &Cell,
        db: Db,
        current: &Tagged<QuarantineRecord>,
        status: QuarantineStatus,
    ) -> Result<CasOutcome> {
        self.quarantines()
            .cas(
                &self.quarantine_key(cell, db)?,
                Some(&current.tag),
                &QuarantineRecord { status, ..current.value.clone() },
            )
            .await
    }

    pub async fn forget_quarantine(&self, cell: &Cell, db: Db) -> Result<()> {
        self.store.delete(self.quarantine_key(cell, db)?.as_str()).await
    }
}
