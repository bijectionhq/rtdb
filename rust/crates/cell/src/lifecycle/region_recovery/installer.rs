//! The commissioned regional replacement installer on the partner Cell.
//!
//! Each declared loss imports a source database into exactly one replacement database, once.
//! The replacement Cell's Control registers hold that mapping: the replacement's source claim is created first, then
//! the source database's import record, which settles from claimed to installed with the signed birth receipt.
//! An exact retry returns the recorded receipt, and any other fence, replacement or certified cut is refused.
//! The replacement's storage is born on the Cell's designated recovery node ([`super::partner`]); this Control owns
//! the records, the signed receipt and the admission.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_blob::Tag;
use rtdb_cell_records::records::{Cell, ControlFamily, ControlRecords, Db};
use rtdb_crypto::{PublicKey, Signer};
use rtdb_history::lineage::ForkPoint;
use rtdb_keys::family_head::recovery::{
    cell::{CellRecoveryView, DeclaredLossBirth, VerifiedCellCut},
    image::{CertifiedImage, ImageBinding},
    replaced::{CertifiedControl, DestroyedRegion, ReplacedRegion, SignedDestroyedRegion},
};
use rtdb_keys::keyrings::LineageKey;
use rtdb_store::register::{CasOutcome, Register, RegisterKey, RegisterStore, Tagged};
use rtdb_value::error::{Anomaly, ConflictKind, Kind, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ImportIntent, history::BornReplacement};

/// The replacement's birth records in this Cell's Control.
#[async_trait]
pub trait ReplacementHistory: Send + Sync {
    /// Have the designated recovery node bear `intent.replacement` as the `SucceedsLoss { lost: source, start:
    /// At(point) }` successor at the certified cut, from the source's checked image, then record the birth and
    /// re-establish its family founder. The born replacement stays unservable until [`Self::admit`].
    /// An exact retry for the same replacement, source and point returns the committed birth digest of the first.
    async fn bear(&self, intent: &ImportIntent) -> Result<[u8; 32]>;

    /// This Control as its Cell's trust history names it now. The key is that of the installer's signer.
    async fn certify(&self) -> Result<CertifiedControl>;

    /// The key of a Control of this Cell that signed earlier, checked at the trust revision it names.
    async fn certified_key(&self, control: &CertifiedControl) -> Result<PublicKey>;

    /// Sign an operator's statement that a replaced Cell is destroyed, as this Cell's Control.
    async fn sign_destroyed(&self, destroyed: DestroyedRegion) -> Result<SignedDestroyedRegion>;

    /// Let the born replacement serve once its signed receipt is durable. Idempotent.
    async fn admit(&self, source: rtdb_value::coord::TimedCut, proof: &DeclaredLossBirth) -> Result<()>;
}

/// One birth in the designated recovery node's storage plane.
pub struct ReplacementBirth<'a> {
    pub source: Uuid,
    /// The lost Cell, whose own copies of the family no pass of this Cell can reach.
    pub lost: &'a ReplacedRegion,
    pub replacement: Uuid,
    /// The certified logical cut of the lost database, which the replacement's history begins from.
    pub point: ForkPoint,
    /// The database certificate, inventoried base and certified cut the checked image was opened against.
    pub binding: ImageBinding,
    pub image: &'a CertifiedImage,
    /// The source fork family's lineage key, which the replacement inherits under this Cell's key home.
    pub lineage: &'a LineageKey,
}

/// A signed birth receipt and the Control that signed it. An import can be retried after that Control's key was replaced,
/// so a retry checks the receipt under the key of its signer and not under its own.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct InstalledBirth {
    pub proof: DeclaredLossBirth,
    pub control: CertifiedControl,
}

/// The durable record of one import, keyed by the source Cell and database.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum ImportRecord {
    Claimed(ImportIntent),
    Installed(InstalledBirth),
}

/// The replacement database's one source, created once and never replaced.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReplacementClaim {
    pub source_cell: String,
    pub source: Uuid,
}

impl ImportRecord {
    fn matches(&self, intent: &ImportIntent) -> bool {
        match self {
            Self::Claimed(held) => held == intent,
            Self::Installed(InstalledBirth { proof, .. }) =>
                proof.binding == intent.bind_birth(proof.binding.replacement_birth_digest),
        }
    }

    fn installed(self) -> Option<InstalledBirth> {
        match self {
            Self::Claimed(_) => None,
            Self::Installed(installed) => Some(installed),
        }
    }
}

/// Control registers of this replacement Cell for regional imports.
#[derive(Clone)]
pub struct RegionImports {
    cell: String,
    imports: Register<ImportRecord>,
    claims: Register<ReplacementClaim>,
    records: ControlRecords,
}

impl RegionImports {
    pub fn new(store: RegisterStore, cell: String) -> Self {
        let family = ControlFamily::RegionImport.declaration();
        Self { cell, imports: Register::new(store.clone(), family), claims: Register::new(store.clone(), family), records: ControlRecords::on(store) }
    }

    fn import_key(&self, source_cell: &str, source: Uuid) -> Result<RegisterKey> {
        let source = source.simple().to_string();
        self.imports.key(&self.cell, &["source", source_cell, source.as_str()])
    }

    fn claim_key(&self, replacement: Uuid) -> Result<RegisterKey> {
        let replacement = replacement.simple().to_string();
        self.claims.key(&self.cell, &["replacement", replacement.as_str()])
    }

    /// Restore follows the immutable replacement claim back to the signed Control record.
    pub async fn restore_birth(&self, birth: rtdb_history::lineage::ForkedBirth, birth_pool: &str) -> Result<DeclaredLossBirth> {
        self.open_admitted_birth(birth, birth_pool).await.map_err(Anomaly::with_prior_use_unknown)
    }

    async fn open_admitted_birth(&self, birth: rtdb_history::lineage::ForkedBirth, birth_pool: &str) -> Result<DeclaredLossBirth> {
        let replacement = birth.child().uuid();
        let claim = self.claims.read(&self.claim_key(replacement)?).await?.ok_or_else(unsettled)?.value;
        let key = self.import_key(&claim.source_cell, claim.source)?;
        let InstalledBirth { proof, .. } =
            self.imports.read(&key).await?.and_then(|record| record.value.installed()).ok_or_else(unsettled)?;
        let binding = &proof.binding;
        let point = birth.point().ok_or_else(another_import)?;
        if binding.replacement_database != replacement || binding.source_database != claim.source
            || binding.fence.loss.source_cell != claim.source_cell || binding.fence.loss.replacement_cell != self.cell
            || point.cut.basis.database_id() != claim.source.into_bytes() || point.cut.basis.version().0 != binding.covered_version
            || birth.imported_root() != Some(binding.replacement_birth_digest)
        {
            return Err(another_import());
        }
        let db = Db(replacement);
        let cell = Cell::new(self.cell.as_str());
        let births = Register::new(self.records.store().clone(), ControlFamily::RegionImport.declaration());
        let key = BornReplacement::key(&births, &self.cell, replacement)?;
        let born = births.read(&key).await?.ok_or_else(unsettled)?.value;
        let named = self.records.named(&cell, db).await?.ok_or_else(unsettled)?.value;
        let route = self.records.read_route(&cell, db).await?.ok_or_else(unsettled)?.value;
        // A move changes placement while preserving the original incarnation.
        if born.source != claim.source || born.version != binding.covered_version || born.time != point.cut.system_time
            || born.committed_birth_digest != binding.replacement_birth_digest || born.terms() != birth.terms()
            || named != born.named(replacement)
            || born.enrollment.pool().as_str() != birth_pool || route.database != db
            || route.incarnation != born.enrollment.incarnation()
        {
            return Err(another_import());
        }
        Ok(proof)
    }

    /// The import record of this intent's source database, refusing one bound to any other import.
    async fn read(&self, intent: &ImportIntent) -> Result<Option<Tagged<ImportRecord>>> {
        let current = self.imports.read(&self.import_key(&intent.fence.loss.source_cell, intent.source)?).await
            .map_err(Anomaly::with_prior_use_unknown)?;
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
        let key = self.import_key(&intent.fence.loss.source_cell, intent.source)?;
        if let CasOutcome::Applied(tag) = self.imports.create(&key, &ImportRecord::Claimed(intent.clone())).await? {
            return Ok(Tagged { value: ImportRecord::Claimed(intent.clone()), tag });
        }
        self.read(intent).await?.ok_or_else(unsettled)
    }

    /// Settle the claimed record with its signed receipt, or return the receipt an earlier attempt settled.
    async fn settle(&self, intent: &ImportIntent, observed: &Tag, receipt: InstalledBirth) -> Result<InstalledBirth> {
        let key = self.import_key(&intent.fence.loss.source_cell, intent.source)?;
        let record = ImportRecord::Installed(receipt.clone());
        let outcome = self.imports.cas(&key, Some(observed), &record).await;
        if matches!(outcome, Ok(CasOutcome::Applied(_))) {
            return Ok(receipt);
        }
        // A conflict or a lost response may have the same durable winner.
        // Never repeat the swap or substitute a different installed root.
        match self.read(intent).await?.and_then(|current| current.value.installed()) {
            Some(winner) if winner.proof.binding == receipt.proof.binding => Ok(winner),
            Some(_) => Err(another_import()),
            None => Err(outcome.err().unwrap_or_else(unsettled)),
        }
    }
}

/// Settles the signed birth separately from making it reachable through Control.
pub struct RegionalReplacementInstaller {
    imports: RegionImports,
    history: Arc<dyn ReplacementHistory>,
    signer: Arc<dyn Signer>,
}

impl RegionalReplacementInstaller {
    pub fn new(imports: RegionImports, history: Arc<dyn ReplacementHistory>, signer: Arc<dyn Signer>) -> Self {
        Self { imports, history, signer }
    }

    pub(super) async fn sign_destroyed(&self, destroyed: DestroyedRegion) -> Result<SignedDestroyedRegion> {
        self.history.sign_destroyed(destroyed).await
    }

    /// The key of this Control now.
    pub(super) fn control_key(&self) -> &PublicKey {
        self.signer.public_key()
    }

    /// The key that signed `proof`, or `None` where `proof` is not the receipt that this import settled with.
    pub(super) async fn signer_of(&self, intent: &ImportIntent, proof: &DeclaredLossBirth) -> Result<Option<PublicKey>> {
        match self.recorded(intent).await? {
            Some(installed) if installed.proof == *proof => Ok(Some(self.history.certified_key(&installed.control).await?)),
            _ => Ok(None),
        }
    }

    pub(super) async fn admit(
        &self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>, view: &CellRecoveryView,
        digest: [u8; 32], proof: DeclaredLossBirth,
    ) -> Result<DeclaredLossBirth> {
        if proof.binding != intent.bind_birth(digest) {
            return Err(another_import());
        }
        // ImportedHistory compares the signed digest with the independently recorded birth.
        let signer = self.signer_of(intent, &proof).await?.ok_or_else(another_import)?;
        proof.verify(cut, view, &self.imports.cell, intent.replacement, digest, &signer)?;
        let certified = cut.database(intent.source)?;
        let source = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(intent.source.into_bytes(), certified.covered_version),
            system_time: certified.covered_time,
        };
        self.history.admit(source, &proof).await?;
        Ok(proof)
    }

    pub(super) async fn installed(&self, intent: &ImportIntent) -> Result<Option<DeclaredLossBirth>> {
        Ok(self.recorded(intent).await?.map(|installed| installed.proof))
    }

    async fn recorded(&self, intent: &ImportIntent) -> Result<Option<InstalledBirth>> {
        let Some(installed) = self.imports.read(intent).await?.and_then(|record| record.value.installed()) else {
            return Ok(None);
        };
        let key = self.imports.claim_key(intent.replacement)?;
        let claim = self.imports.claims.read(&key).await.map_err(Anomaly::with_prior_use_unknown)?.ok_or_else(unsettled)?;
        if claim.value.source != intent.source || claim.value.source_cell != intent.fence.loss.source_cell {
            return Err(another_import().with_prior_use_unknown());
        }
        Ok(Some(installed))
    }

    pub(super) async fn install(&self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>) -> Result<DeclaredLossBirth> {
        let certified = cut.database(intent.source)?;
        if certified.covered_version == 0 || certified.covered_position != intent.covered_position
            || certified.covered_version != intent.covered_version
            || certified.certificate_digest != intent.database_certificate_digest
        {
            return Err(another_import());
        }
        if let Some(proof) = self.installed(intent).await? {
            return Ok(proof);
        }
        let claimed = self.imports.claim(intent).await?;
        if let Some(installed) = claimed.value.installed() {
            return Ok(installed.proof);
        }
        let committed_birth_digest = match self.history.bear(intent).await {
            Ok(digest) => digest,
            // A concurrent winner may already have woken the parked root.
            // Only its durable installation can enter the normal re-opening path.
            Err(error) => return self.installed(intent).await.map_err(Anomaly::with_prior_use_unknown)?
                .ok_or_else(|| error.with_prior_use_unknown()),
        };
        let receipt = async {
            let control = self.history.certify().await?;
            if control.spki != self.signer.spki() {
                return Err(Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, "The birth receipt has another signer than this Control"));
            }
            let proof = intent.bind_birth(committed_birth_digest).sign(cut, self.signer.as_ref())?;
            self.imports.settle(intent, &claimed.tag, InstalledBirth { proof, control }).await
        };
        Ok(receipt.await.map_err(Anomaly::with_prior_use_unknown)?.proof)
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
