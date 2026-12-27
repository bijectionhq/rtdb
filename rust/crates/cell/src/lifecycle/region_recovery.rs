//! Passive lifecycle for a surviving Cell to fence and import a declared regional loss.

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_blob::ObjectKey;
use rtdb_keys::family_head::recovery::{
    CertificateReadRefusal, CertificateReadReport, RecoveryActivation, RecoveryAuthority, RecoveryRead,
    RegionalFamilyRead,
    cell::{
        AdmittedLoss, BirthBinding, CellCertificate, CellCoverageRead, CellRecoveryRead, CellRecoveryView,
        DeclaredLossBirth, KeeperClock, ReaderGrant, RegionLoss, VerifiedCellCut, WriterAuthority, WriterFence,
        reader_live, verify_cell_cut, verify_fenced_database_cut,
    },
    replaced::{DestroyedRegion, RegionHoldDecision},
};
use rtdb_lineage::lineage_secrets::RegionDestruction;
use rtdb_value::{
    error::{Anomaly, ForbiddenKind, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};
use rtdb_domain::{
    names::CellName,
};
use uuid::Uuid;

pub mod assembly;
pub mod barrier;
pub mod buckets;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod buckets_step;
pub mod enrollment;
pub mod history;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(in crate::lifecycle) mod import_end_step;
mod import_run;
mod bucket_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod loss_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pass_step;
mod release_run;
mod replacement_run;
pub mod installer;
pub mod partner;
pub mod root;
pub mod shipping;
pub mod source;

pub use enrollment::CellWriterEnrollment;

pub struct ImportRequest {
    pub certificate: CellCertificate,
    pub fence: WriterFence,
    pub source: Uuid,
    pub replacement: Uuid,
}

pub struct SurvivingCertificateRequest {
    pub source_cell: CellName,
    pub source_database: Uuid,
    pub manifest_digest: [u8; 32],
    pub replacement: Option<DeclaredLossBirth>,
}

pub struct SurvivingCertificate {
    pub certificate: CellCertificate,
    pub view: CellRecoveryView,
    /// The checked database certificate, as this Cell's designated recovery node opened it.
    pub database: CertificateReadReport,
    pub checked_root: Option<[u8; 32]>,
    /// The key that signed the birth of the named replacement. Without one it is the key of this Control now.
    pub control_spki: Vec<u8>,
}

/// The view, fence and image installation come from mounted, surviving authorities.
#[async_trait]
pub trait RegionalRecovery: CellCoverageRead {
    async fn read_surviving_certificate(
        &self, request: SurvivingCertificateRequest,
    ) -> std::result::Result<SurvivingCertificate, CertificateReadRefusal>;
    /// Admit Control's loss decision with its expiring partner reader grant, then fence the lost writer.
    async fn fence(&self, admitted: AdmittedLoss, certificate: CellCertificate) -> Result<ReaderGrant>;
    async fn import(&self, request: ImportRequest) -> Result<DeclaredLossBirth>;
    /// Sign and record an operator's statement that a Cell this one replaced is destroyed, for a loss the family of
    /// `database` was imported from. The statement that stands is returned, an earlier one included.
    async fn record_destroyed(&self, request: DestroyedRegionRequest) -> Result<RegionDestruction>;
    /// Free a source database from a replacement whose id was spent before its birth, so that it can be imported under another
    /// id. It is refused when the witness names a replacement for the source or cannot be asked. A repeat finishes it.
    async fn release_import(&self, order: installer::ReleaseOrder) -> Result<()>;
}

/// The words of an operator who saw to the destruction of a lost Cell.
pub struct DestroyedRegionRequest {
    pub database: Uuid,
    pub source_cell: String,
    pub loss: Uuid,
    pub statement: String,
    pub holds: RegionHoldDecision,
}

/// Whole-Cell operator routes share one qualified lifecycle and one coverage witness.
#[derive(Clone)]
pub enum OperatorRecovery {
    Disabled,
    Qualified(QualifiedOperatorRecovery),
}

#[derive(Clone)]
pub struct QualifiedOperatorRecovery(Arc<dyn RegionalRecovery>);

impl OperatorRecovery {
    pub fn qualified(lifecycle: RecoveryLifecycle) -> Self {
        Self::Qualified(QualifiedOperatorRecovery(Arc::new(lifecycle)))
    }

    /// The commissioned partner-Cell lifecycle in Control: Control's own view and loss fence, the designated recovery
    /// node for opening and bearing, and the Control-registered replacement installer.
    pub fn commissioned(active: Arc<RecoveryActivation>, cell: String, region: String, ports: CommissionedPorts) -> Self {
        let CommissionedPorts { view, writer, partner, imports, history, signer } = ports;
        let installer = installer::RegionalReplacementInstaller::new(imports, history, signer);
        Self::qualified(RecoveryLifecycle::new(active, cell, region, RecoveryPorts {
            view,
            writer,
            partner,
            installer,
        }))
    }

    pub fn service(&self) -> Result<&dyn RegionalRecovery> {
        match self {
            Self::Disabled => Err(recovery_unavailable("Bucketed family recovery has not passed the activation gate")),
            Self::Qualified(qualified) => Ok(qualified.0.as_ref()),
        }
    }
}

/// What deploy opens for a partner Cell's Control: the source Cell's witness replica in this region as its view and the
/// journal its loss fence commits through, and the pool of the Cell's designated recovery node, which Control dials
/// (`crate::control::ControlPlane`) to open the source and bear replacements.
pub struct ControlRecoveryPorts {
    pub active: Arc<RecoveryActivation>,
    /// This Cell's region, the partner region of its source Cell.
    pub region: String,
    pub view: Arc<dyn CellRecoveryRead>,
    pub writer: Arc<dyn WriterAuthority>,
    pub pool: rtdb_store::register::Pool,
}

/// Supplies only the named partner-region recovery prefix and independent family key-home.
/// The role's provider grant enforces the literal prefix and expiry on every request.
#[async_trait]
pub trait RegionalSource: Send + Sync {
    async fn open(&self, cut: RegionalSourceCut<'_>) -> Result<RegionalOpening>;
}

pub struct RegionalSourceCut<'a> {
    pub source_cell: &'a str,
    pub fence: &'a WriterFence,
    pub founder: Uuid,
    pub domain: &'a str,
    pub region: &'a str,
    pub prefix: &'a ObjectKey,
    pub expires_at: Timestamp,
}

pub struct RegionalOpening {
    pub family: RegionalFamilyRead,
    pub authority: Arc<dyn RecoveryAuthority>,
    pub read: Box<dyn RecoveryRead>,
}

/// The mounted authorities of a commissioned replacement Cell's Control.
pub struct CommissionedPorts {
    pub view: Arc<dyn CellRecoveryRead>,
    pub writer: Arc<dyn WriterAuthority>,
    /// The Cell's designated recovery node, which opens the source and bears replacements.
    pub partner: Arc<dyn partner::PartnerNode>,
    pub imports: installer::RegionImports,
    pub history: Arc<dyn installer::ReplacementHistory>,
    /// Control's own signer, whose key verifies every birth receipt.
    pub signer: Arc<dyn rtdb_crypto::Signer>,
}

pub struct NodeRecoveryPorts {
    pub writer: Arc<CellWriterEnrollment>,
    pub coverage: Arc<dyn CellCoverageRead>,
    /// Present on every node of a Cell that ships recovery images: its held images and, on the one designated recovery
    /// node, the source Cell's pass coordination and bucket lifecycle and the partner Cell's import plane.
    pub shipping: Option<assembly::ShippingRecoveryPorts>,
}

#[derive(Clone, Debug, Eq, PartialEq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct ImportIntent {
    pub fence: WriterFence,
    pub source: Uuid,
    pub replacement: Uuid,
    pub covered_position: u64,
    pub covered_version: u64,
    pub database_certificate_digest: [u8; 32],
}

impl ImportIntent {
    pub fn bind_birth(&self, committed_birth_digest: [u8; 32]) -> BirthBinding {
        BirthBinding {
            fence: self.fence.clone(),
            source_database: self.source,
            covered_position: self.covered_position,
            covered_version: self.covered_version,
            database_certificate_digest: self.database_certificate_digest,
            replacement_database: self.replacement,
            replacement_birth_digest: committed_birth_digest,
        }
    }
}

pub struct RecoveryLifecycle {
    _active: Arc<RecoveryActivation>,
    cell: String,
    region: String,
    view: Arc<dyn CellRecoveryRead>,
    writer: Arc<dyn WriterAuthority>,
    partner: Arc<dyn partner::PartnerNode>,
    installer: installer::RegionalReplacementInstaller,
}

pub struct RecoveryPorts {
    pub view: Arc<dyn CellRecoveryRead>,
    pub writer: Arc<dyn WriterAuthority>,
    pub partner: Arc<dyn partner::PartnerNode>,
    pub installer: installer::RegionalReplacementInstaller,
}

impl RecoveryLifecycle {
    pub fn new(active: Arc<RecoveryActivation>, cell: String, region: String, ports: RecoveryPorts) -> Self {
        Self {
            _active: active,
            cell,
            region,
            view: ports.view,
            writer: ports.writer,
            partner: ports.partner,
            installer: ports.installer,
        }
    }

    fn destination(&self, loss: &RegionLoss) -> Result<()> {
        if !partner::destination(loss.replacement_cell == self.cell, loss.partner_region == self.region) {
            return Err(out_of_scope("Regional recovery must run on the named replacement Cell in the partner region"));
        }
        Ok(())
    }
}

#[async_trait]
impl CellCoverageRead for RecoveryLifecycle {
    async fn latest(&self, cell: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>> {
        self.view.latest(cell).await
    }
}

#[async_trait]
impl RegionalRecovery for RecoveryLifecycle {
    async fn read_surviving_certificate(
        &self, request: SurvivingCertificateRequest,
    ) -> std::result::Result<SurvivingCertificate, CertificateReadRefusal> {
        let source = request.source_cell.as_str();
        let (certificate, first) = self.latest(source).await?
            .ok_or_else(|| recovery_unavailable("The source Cell has no current recovery certificate"))?;
        let selected = verify_fenced_database_cut(&certificate, source, request.manifest_digest, request.source_database, &first)?;
        self.destination(&selected.fence().loss)?;
        let bucket = selected.database().bucket.clone();
        let mut installed = None;
        if let Some(proof) = &request.replacement {
            let intent = ImportIntent {
                fence: selected.fence().clone(), source: request.source_database,
                replacement: proof.binding.replacement_database,
                covered_position: selected.database().covered_position,
                covered_version: selected.database().covered_version,
                database_certificate_digest: selected.database().certificate_digest,
            };
            let signer = self.installer.signer_of(&intent, proof).await?
                .ok_or_else(|| out_of_scope("The requested replacement is not the settled regional birth"))?;
            installed = Some((proof, signer));
        }
        let checked = self.partner.read_certificate(&partner::PartnerCertificateRequest::from(&request)).await?;
        let evidence = loss_step::pair_evidence(
            checked.database.bucket == bucket, installed.as_ref(), checked.checked_root,
            checked.checked_root == request.replacement.as_ref().map(|proof| proof.binding.replacement_birth_digest),
        ).ok_or_else(|| CertificateReadRefusal::Integrity(Anomaly::from_code(
            rtdb_keys::errors::KEY_HOME_FAULT, "The recovery node checked another bucket or replacement root",
        )))?;
        let view = self.view.read_index(&certificate.manifest).await?;
        require_same_loss_view(&first, &view)?;
        let current = verify_fenced_database_cut(&certificate, source, request.manifest_digest, request.source_database, &view)?;
        let signer = match evidence {
            loss_step::Evidence::Source => self.installer.control_key(),
            loss_step::Evidence::Installed((proof, signer), root) => {
                proof.verify(current.cell_cut(), &view, &self.cell, proof.binding.replacement_database, root, signer)?;
                signer
            }
        };
        Ok(SurvivingCertificate {
            certificate, view, database: checked.database, checked_root: checked.checked_root,
            control_spki: signer.spki().to_vec(),
        })
    }

    async fn fence(&self, admitted: AdmittedLoss, certificate: CellCertificate) -> Result<ReaderGrant> {
        let loss = &admitted.loss;
        self.destination(loss)?;
        let view = self.view.read_index(&certificate.manifest).await?;
        let cut = verify_cell_cut(&certificate, &loss.source_cell, &view)?;
        loss.check(&cut)?;
        if !loss_step::grant_live(view.now.0, admitted.reader_expires_at.0) {
            return Err(Anomaly::from_code(
                Kind::NotFound(NotFoundKind::KeyExpired).code(), "The admitted loss's reader grant has already expired",
            ));
        }
        let receipt = self.writer.fence(&admitted).await?;
        let verify = async {
            if !loss_step::receipt_covers(receipt.fence.loss == *loss, admitted.reader_expires_at.0, receipt.expires_at.0) {
                return Err(out_of_scope("The writer receipt belongs to a different declared loss"));
            }
            let view = self.view.read_index(cut.manifest()).await?;
            receipt.fence.verify(&cut, &view).map(|_| ())
        };
        verify.await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(receipt)
    }

    async fn record_destroyed(&self, request: DestroyedRegionRequest) -> Result<RegionDestruction> {
        let DestroyedRegionRequest { database, source_cell, loss, statement, holds } = request;
        let destroyed = DestroyedRegion { source_cell, loss, replacement_cell: self.cell.clone(), statement, holds, carried_from: None };
        self.partner.record_destroyed(database, self.installer.sign_destroyed(destroyed).await?).await
    }

    async fn release_import(&self, order: installer::ReleaseOrder) -> Result<()> {
        self.installer.release(&order).await
    }

    async fn import(&self, request: ImportRequest) -> Result<DeclaredLossBirth> {
        let ImportRequest { certificate, fence, source, replacement } = request;
        self.destination(&fence.loss)?;
        let view = self.view.read_index(&certificate.manifest).await?;
        let selected = verify_fenced_database_cut(
            &certificate, &fence.loss.source_cell, fence.loss.manifest_digest, source, &view,
        )?;
        let cut = selected.cell_cut();
        fence.verify(cut, &view)?;
        let database = selected.database();
        require_replacement(cut, replacement)?;
        let intent = ImportIntent {
            fence,
            source,
            replacement,
            covered_position: database.covered_position,
            covered_version: database.covered_version,
            database_certificate_digest: database.certificate_digest,
        };
        let proof = self.installer.install(&intent, cut).await?;
        // Settlement may have raced a floor raise or lost its reply. Even an exact retry
        // must re-open the witness before making this birth reachable through Control.
        let admission = async {
            let reopened = self.read_surviving_certificate(SurvivingCertificateRequest {
                source_cell: CellName::try_from(intent.fence.loss.source_cell.clone())?,
                source_database: source, manifest_digest: intent.fence.loss.manifest_digest,
                replacement: Some(proof.clone()),
            }).await.map_err(|error| match error {
                CertificateReadRefusal::Unavailable(error) | CertificateReadRefusal::Integrity(error) => error,
            })?;
            let current = reopened.view;
            let root = reopened.checked_root.ok_or_else(|| recovery_unavailable("The replacement root was not reopened"))?;
            require_same_loss_view(&view, &current)?;
            let fresh = verify_cell_cut(&certificate, &intent.fence.loss.source_cell, &current)?;
            let proof = self.installer.admit(&intent, &fresh, &current, root, proof).await?;
            // Publication can outlive its reply. Confirm the source again before acknowledging it.
            let after = self.view.read_index(&certificate.manifest).await?;
            require_same_loss_view(&current, &after)?;
            let final_cut = verify_cell_cut(&certificate, &intent.fence.loss.source_cell, &after)?;
            intent.fence.verify(&final_cut, &after)?;
            Ok(proof)
        };
        admission.await.map_err(Anomaly::with_prior_use_unknown)
    }
}

fn require_replacement(cut: &VerifiedCellCut<'_>, replacement: Uuid) -> Result<()> {
    if !partner::fresh_replacement(replacement.as_u128(), cut.manifest().names(replacement)) {
        return Err(out_of_scope("Regional import requires a distinct replacement database"));
    }
    Ok(())
}

fn require_same_loss_view(first: &CellRecoveryView, current: &CellRecoveryView) -> Result<()> {
    match loss_step::recheck(
        first.head == current.head, first.latest == current.latest, first.writer == current.writer,
        first.cell == current.cell, first.now.0, current.now.0,
    ) {
        loss_step::Recheck::Changed => Err(recovery_unavailable("The Cell recovery observation changed during the certificate read")),
        loss_step::Recheck::Regressed => Err(Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, "The Cell recovery observation regressed")),
        loss_step::Recheck::Stable => Ok(()),
    }
}

struct ScopedReader<'a> {
    prefix: ObjectKey,
    expires_at: Timestamp,
    clock: &'a dyn KeeperClock,
    read: &'a dyn RecoveryRead,
}

#[async_trait]
impl RecoveryRead for ScopedReader<'_> {
    async fn get(&self, locator: &str) -> Result<Vec<u8>> {
        let key = ObjectKey::new(locator).map_err(|_| out_of_scope("Invalid recovery object name"))?;
        if key.strip_prefix(&self.prefix).is_none() {
            return Err(out_of_scope("Recovery object leaves the admitted prefix"));
        }
        self.check_time().await?;
        let sealed = self.read.get(key.as_str()).await?;
        self.check_time().await?;
        Ok(sealed)
    }
}

impl ScopedReader<'_> {
    /// The reader holds only while a fresh keeper round of this node's clock began strictly before its expiry
    /// ([`reader_live`], Logkeeper `judge_witness`). Judged before each object read and again after it, on a round begun
    /// after the reply arrived, so a reply is kept only if the read ended before the grant did.
    async fn check_time(&self) -> Result<()> {
        reader_live(self.expires_at, self.clock.round().await?)
    }
}

#[cfg(test)]
mod whole_way;

fn out_of_scope(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::OutOfScope).code(), message)
}

fn recovery_unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_keys::family_head::recovery::{IssuerMark, cell::{WriterGeneration, keeper_rounds::KeeperAt}};
    use std::sync::{Arc, atomic::{AtomicI64, AtomicUsize, Ordering}};

    struct BucketReader<'a> {
        reads: AtomicUsize,
        time: &'a KeeperAt,
    }

    #[test]
    fn the_partner_needs_both_coordinates_and_an_unused_identifier() {
        assert!(partner::destination(true, true));
        assert!(!partner::destination(false, true));
        assert!(!partner::destination(true, false));
        assert!(!partner::fresh_replacement(Uuid::nil().as_u128(), false));
        assert!(!partner::fresh_replacement(u128::MAX, true));
        assert!(partner::fresh_replacement(u128::MAX, false));
    }

    #[test]
    fn a_changed_manifest_or_fence_withholds_surviving_evidence() {
        let view = || CellRecoveryView {
            cell: "source".into(),
            head: IssuerMark { issuer: Uuid::from_u128(1), position: 2, chain: [2; 32] },
            now: Timestamp(10),
            latest: Some([3; 32]),
            live_buckets: Vec::new(),
            writer: WriterGeneration::Retired(ReaderGrant {
                fence: WriterFence {
                    loss: RegionLoss {
                        operation: Uuid::from_u128(4),
                        source_cell: "source".into(),
                        replacement_cell: "partner".into(),
                        partner_region: "region-b".into(),
                        manifest_digest: [3; 32],
                        expected_writer_generation: std::num::NonZeroU64::MIN,
                    },
                    generation: std::num::NonZeroU64::new(2).unwrap(),
                },
                expires_at: Timestamp(20),
            }),
        };
        let first = view();
        let mut current = view();
        assert!(require_same_loss_view(&first, &current).is_ok());
        current.now = Timestamp(11);
        assert!(require_same_loss_view(&first, &current).is_ok());
        current.writer = WriterGeneration::Serving { generation: std::num::NonZeroU64::MIN, admitted_loss: None };
        assert_eq!(require_same_loss_view(&first, &current).unwrap_err().code, rtdb_keys::errors::KEY_HOME);
        let mut current = view();
        current.latest = Some([5; 32]);
        assert_eq!(require_same_loss_view(&first, &current).unwrap_err().code, rtdb_keys::errors::KEY_HOME);
        let mut current = view();
        current.now = Timestamp(9);
        assert_eq!(require_same_loss_view(&first, &current).unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
        current.head.position += 1;
        assert_eq!(require_same_loss_view(&first, &current).unwrap_err().code, rtdb_keys::errors::KEY_HOME);
        let mut current = view();
        current.cell = "another".into();
        assert_eq!(require_same_loss_view(&first, &current).unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
    }

    #[async_trait]
    impl RecoveryRead for BucketReader<'_> {
        async fn get(&self, locator: &str) -> Result<Vec<u8>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.time.0.store(8, Ordering::SeqCst);
            Ok(locator.as_bytes().to_vec())
        }
    }

    #[tokio::test]
    async fn a_regional_reader_refuses_neighbouring_prefixes_and_discards_a_reply_at_expiry() {
        let clock = KeeperAt(Arc::new(AtomicI64::new(1)));
        let backend = BucketReader { reads: AtomicUsize::new(0), time: &clock };
        let reader = ScopedReader {
            prefix: ObjectKey::new("recovery/cell/1").unwrap(),
            expires_at: Timestamp(8),
            clock: &clock,
            read: &backend,
        };
        for locator in
            ["recovery/cell/1", "recovery/cell/10/image", "recovery/cell/1/../image", "keys/recovery/cell/1/image"]
        {
            assert!(reader.get(locator).await.unwrap_err().is(&Kind::Forbidden(ForbiddenKind::OutOfScope)));
        }
        assert_eq!(backend.reads.load(Ordering::SeqCst), 0);
        let expired = Kind::NotFound(NotFoundKind::KeyExpired);
        assert!(reader.get("recovery/cell/1/database/image").await.unwrap_err().is(&expired));
        assert!(reader.get("recovery/cell/1/database/image").await.unwrap_err().is(&expired));
        assert_eq!(backend.reads.load(Ordering::SeqCst), 1);
    }
}
