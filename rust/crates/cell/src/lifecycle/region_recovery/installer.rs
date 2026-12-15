//! The commissioned regional replacement installer on the partner Cell.
//!
//! Each declared loss imports a source database into exactly one replacement database, once.
//! The replacement Cell's Control registers hold that mapping: the replacement's source claim is created first, then
//! the source database's import record, which settles from claimed to installed with the signed birth receipt.
//! An exact retry returns the recorded receipt, and any other fence, replacement or certified cut is refused.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_blob::Tag;
use rtdb_cell_records::records::ControlFamily;
use rtdb_crypto::{PublicKey, Signer};
use rtdb_history::lineage::ForkPoint;
use rtdb_keys::family_head::recovery::{
    LineageKey,
    cell::{DeclaredLossBirth, VerifiedCellCut, WriterFence},
    image::{CertifiedImage, ImageBinding},
};
use rtdb_store::register::{CasOutcome, Register, RegisterKey, RegisterStore, Tagged};
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ImportIntent, InstalledBirth, ReplacementInstaller};

/// The replacement's data plane: the only owner of its fresh keys and its storage.
#[async_trait]
pub trait ReplacementHistory: Send + Sync {
    /// Seal the checked base units, committed suffix and applied closure effects under fresh keys of this Cell, and
    /// bear `replacement` as the `SucceedsLoss { lost: source, start: At(point) }` successor at the certified cut.
    /// The born replacement stays unservable until [`Self::admit`].
    /// An exact retry for the same replacement, source and point returns the committed birth digest of the first.
    async fn bear(&self, birth: ReplacementBirth<'_>) -> Result<[u8; 32]>;

    /// Let the born replacement serve once its signed receipt is durable. Idempotent.
    async fn admit(&self, replacement: Uuid, proof: &DeclaredLossBirth) -> Result<()>;
}

pub struct ReplacementBirth<'a> {
    pub source: Uuid,
    pub replacement: Uuid,
    /// The certified logical cut of the lost database, which the replacement's history begins from.
    pub point: ForkPoint,
    /// The database certificate, inventoried base and certified cut the checked image was opened against.
    pub binding: ImageBinding,
    pub image: &'a CertifiedImage,
    /// The source fork family's lineage key, which the replacement inherits under this Cell's key home.
    pub lineage: &'a LineageKey,
}

/// The durable record of one import, keyed by the source Cell and database.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ImportRecord {
    pub fence: WriterFence,
    pub source: Uuid,
    pub replacement: Uuid,
    pub covered_position: u64,
    pub covered_version: u64,
    pub database_certificate_digest: [u8; 32],
    pub installed: Option<InstalledReceipt>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InstalledReceipt {
    pub committed_birth_digest: [u8; 32],
    pub proof: DeclaredLossBirth,
}

/// The replacement database's one source, created once and never replaced.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacementClaim {
    pub source_cell: String,
    pub source: Uuid,
}

impl ImportRecord {
    fn claimed(intent: &ImportIntent) -> Self {
        Self {
            fence: intent.fence.clone(),
            source: intent.source,
            replacement: intent.replacement,
            covered_position: intent.covered_position,
            covered_version: intent.covered_version,
            database_certificate_digest: intent.database_certificate_digest,
            installed: None,
        }
    }

    fn matches(&self, intent: &ImportIntent) -> bool {
        self.fence == intent.fence
            && self.source == intent.source
            && self.replacement == intent.replacement
            && self.covered_position == intent.covered_position
            && self.covered_version == intent.covered_version
            && self.database_certificate_digest == intent.database_certificate_digest
    }
}

/// Control registers of this replacement Cell for regional imports.
#[derive(Clone)]
pub struct RegionImports {
    cell: String,
    imports: Register<ImportRecord>,
    claims: Register<ReplacementClaim>,
}

impl RegionImports {
    pub fn new(store: RegisterStore, cell: String) -> Self {
        let family = ControlFamily::RegionImport.declaration();
        Self { cell, imports: Register::new(store.clone(), family), claims: Register::new(store, family) }
    }

    fn import_key(&self, fence: &WriterFence, source: Uuid) -> Result<RegisterKey> {
        let source = source.simple().to_string();
        self.imports.key(&self.cell, &["source", fence.loss.source_cell.as_str(), source.as_str()])
    }

    fn claim_key(&self, replacement: Uuid) -> Result<RegisterKey> {
        let replacement = replacement.simple().to_string();
        self.claims.key(&self.cell, &["replacement", replacement.as_str()])
    }

    /// The import record of this intent's source database, refusing one bound to any other import.
    async fn read(&self, intent: &ImportIntent) -> Result<Option<Tagged<ImportRecord>>> {
        let current = self.imports.read(&self.import_key(&intent.fence, intent.source)?).await?;
        match current {
            Some(record) if !record.value.matches(intent) => Err(another_import()),
            current => Ok(current),
        }
    }

    /// Claim the replacement for this source and then the source's import record. Return the durable record.
    async fn claim(&self, intent: &ImportIntent) -> Result<Tagged<ImportRecord>> {
        let claim = ReplacementClaim { source_cell: intent.fence.loss.source_cell.clone(), source: intent.source };
        let claim_key = self.claim_key(intent.replacement)?;
        if let CasOutcome::Conflict = self.claims.create(&claim_key, &claim).await? {
            let held = self.claims.read(&claim_key).await?.ok_or_else(unsettled)?;
            if held.value != claim {
                return Err(another_import());
            }
        }
        let key = self.import_key(&intent.fence, intent.source)?;
        if let CasOutcome::Applied(tag) = self.imports.create(&key, &ImportRecord::claimed(intent)).await? {
            return Ok(Tagged { value: ImportRecord::claimed(intent), tag });
        }
        self.read(intent).await?.ok_or_else(unsettled)
    }

    /// Settle the claimed record with its signed receipt, or return the receipt an earlier attempt settled.
    async fn settle(&self, intent: &ImportIntent, observed: &Tag, receipt: InstalledReceipt) -> Result<InstalledReceipt> {
        let key = self.import_key(&intent.fence, intent.source)?;
        let record = ImportRecord { installed: Some(receipt.clone()), ..ImportRecord::claimed(intent) };
        if let CasOutcome::Applied(_) = self.imports.cas(&key, Some(observed), &record).await? {
            return Ok(receipt);
        }
        self.read(intent).await?.and_then(|current| current.value.installed).ok_or_else(unsettled)
    }
}

/// The production [`ReplacementInstaller`] for certified images.
pub struct RegionalReplacementInstaller {
    imports: RegionImports,
    history: Arc<dyn ReplacementHistory>,
    signer: Arc<dyn Signer>,
}

impl RegionalReplacementInstaller {
    pub fn new(imports: RegionImports, history: Arc<dyn ReplacementHistory>, signer: Arc<dyn Signer>) -> Self {
        Self { imports, history, signer }
    }

    async fn admitted(&self, intent: &ImportIntent, receipt: InstalledReceipt) -> Result<InstalledBirth> {
        self.history.admit(intent.replacement, &receipt.proof).await?;
        Ok(InstalledBirth { committed_birth_digest: receipt.committed_birth_digest, proof: receipt.proof })
    }
}

#[async_trait]
impl ReplacementInstaller<CertifiedImage> for RegionalReplacementInstaller {
    fn signing_key(&self) -> &PublicKey {
        self.signer.public_key()
    }

    async fn installed(&self, intent: &ImportIntent) -> Result<Option<InstalledBirth>> {
        match self.imports.read(intent).await? {
            Some(Tagged { value: ImportRecord { installed: Some(receipt), .. }, .. }) => {
                self.admitted(intent, receipt).await.map(Some)
            }
            _ => Ok(None),
        }
    }

    async fn install(
        &self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>, image: CertifiedImage, lineage: LineageKey,
    ) -> Result<InstalledBirth> {
        let certified = cut.database(intent.source)?;
        if certified.covered_position != intent.covered_position
            || certified.covered_version != intent.covered_version
            || certified.certificate_digest != intent.database_certificate_digest
        {
            return Err(another_import());
        }
        let binding = image.check_certified(certified)?;
        let claimed = self.imports.claim(intent).await?;
        if let Some(receipt) = claimed.value.installed {
            return self.admitted(intent, receipt).await;
        }
        let (_, logical) = rtdb_keys::family_head::recovery::RecoveryImage::cut(&image);
        let point = ForkPoint { cut: logical, filter: None };
        let committed_birth_digest = self.history.bear(ReplacementBirth {
            source: intent.source,
            replacement: intent.replacement,
            point,
            binding,
            image: &image,
            lineage: &lineage,
        }).await?;
        let proof = intent.bind_birth(committed_birth_digest).sign(cut, self.signer.as_ref())?;
        let receipt = self.imports
            .settle(intent, &claimed.tag, InstalledReceipt { committed_birth_digest, proof })
            .await
            .map_err(Anomaly::with_prior_use_unknown)?;
        self.admitted(intent, receipt).await
    }
}

fn another_import() -> Anomaly {
    Anomaly::from_code(
        Kind::Conflict(ConflictKind::Fenced).code(),
        "The replacement or source database is bound to another regional import",
    )
}

fn unsettled() -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME, "The regional import record did not settle").with_prior_use_unknown()
}

#[cfg(test)]
mod tests;
