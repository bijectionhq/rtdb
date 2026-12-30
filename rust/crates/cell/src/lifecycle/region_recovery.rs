//! Passive lifecycle for a surviving Cell to fence and import a declared regional loss.

use rtdb_domain::time::TimeOracle;
use rtdb_value::error::public;
use std::{collections::BTreeSet, num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use rtdb_unit_contract::ObjectKey;
use rtdb_recovery_proof::{
    CertificateReadRefusal,
    cell::{AdmittedLoss, BirthBinding, CellCertificate, CellCoverageRead, CellRecoveryRead, CellRecoveryView, DeclaredLossBirth, ReaderGrant, RegionLoss, WriterFence, WriterGeneration},
    verified::{VerifiedCellCut, verify_cell_cut, verify_fenced_database_cut},
    failover::{FailedOver, Failover, FailoverEnd, MAX_FAILOVER_DATABASES, SignedFailover}, replaced::DestroyedRegion,
};
use rtdb_dr_recovery::family_head::recovery::{
    RecoveryActivation, RecoveryAuthority, RecoveryRead, RegionalFamilyRead,
    cell::{WriterAuthority, reader_live},
};
use rtdb_unit_store::birth_records::RegionDestruction;
use rtdb_value::{
    error::{Anomaly, ConflictKind, IncorrectKind, Kind, NotFoundKind, Result},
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
mod region_recovery_w39_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pass_step;
mod release_run;
mod replacement_run;
pub mod installer;
pub mod messages;
pub mod partner;
pub mod root;
pub mod shipping;
pub mod source;
pub mod types;

pub use enrollment::CellWriterEnrollment;

/// How long this Cell may read the images of a lost one after an order. Each order for the same loss moves the end.
const READER_GRANT_MICROS: i64 = 6 * 60 * 60 * 1_000_000;

/// One database of a lost Cell, and the id under which it goes on here.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TakeOver {
    pub source: Uuid,
    pub replacement: Uuid,
}

/// An operator's order to take over databases of a lost Cell. The expected writer generation and the end of the reader's grant
/// are read from the witness, so the order names neither.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailoverRequest {
    operation: Uuid,
    source_cell: String,
    manifest_digest: [u8; 32],
    databases: Vec<TakeOver>,
}

impl FailoverRequest {
    pub fn new(operation: Uuid, source_cell: String, manifest_digest: [u8; 32], databases: Vec<TakeOver>) -> Result<Self> {
        let invalid = |message: &'static str| Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message));
        if operation.is_nil() || source_cell.is_empty() { return invalid("A failover names its loss and the lost Cell"); }
        if !region_recovery_w39_step::is_counted(databases.len(), MAX_FAILOVER_DATABASES) { return invalid("A failover names 1 to 64 databases"); }
        let ids: BTreeSet<Uuid> = databases.iter().flat_map(|named| [named.source, named.replacement]).collect();
        if !region_recovery_w39_step::names_each_once(ids.len(), databases.len(), ids.contains(&Uuid::nil())) { return invalid("A failover names each database once"); }
        Ok(Self { operation, source_cell, manifest_digest, databases })
    }

    pub fn databases(&self) -> &[TakeOver] { &self.databases }
}

/// The generation that a loss of the Cell has to expect: the serving one, or the one that a settled loss retired.
fn expected_generation(writer: &WriterGeneration) -> NonZeroU64 {
    match writer {
        WriterGeneration::Serving { generation, .. } => *generation,
        WriterGeneration::Retired(grant) => grant.fence.loss.expected_writer_generation,
    }
}

struct SurvivingCertificateRequest {
    source_cell: CellName,
    source_database: Uuid,
    manifest_digest: [u8; 32],
    replacement: Option<DeclaredLossBirth>,
}

struct SurvivingCertificate {
    view: CellRecoveryView,
    checked_root: Option<[u8; 32]>,
}

/// The view, fence and image installation come from mounted, surviving authorities.
#[async_trait]
pub trait RegionalRecovery: CellCoverageRead {
    fn attest_cut(&self, coverage: &rtdb_recovery_proof::verified::VerifiedCoverage<'_>, challenge: &[u8; 16]) -> Result<Vec<u8>>;
    /// Fence the lost writer, then take every named database over or free it from an id that can never be born. It is signed only
    /// when each has its end. A repeat of the same order goes on where the last one stopped.
    async fn failover(&self, request: FailoverRequest) -> Result<SignedFailover>;
    /// Sign and record an operator's statement that a Cell this one replaced is destroyed, for a loss the family of
    /// `database` was imported from. The statement that stands is returned, an earlier one included.
    async fn record_destroyed(&self, request: DestroyedRegionRequest) -> Result<RegionDestruction>;
}

/// The words of an operator who saw to the destruction of a lost Cell.
pub struct DestroyedRegionRequest {
    pub database: Uuid,
    pub source_cell: String,
    pub loss: Uuid,
    pub statement: String,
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

    /// Imports one database. Where that fails because its id was spent before the birth, no import can ever end, and the source is
    /// freed from the id. The release judges that by itself and changes nothing otherwise, so the failure of the import stands then.
    async fn take_over(&self, certificate: &CellCertificate, fence: &WriterFence, named: TakeOver) -> Result<FailedOver> {
        let TakeOver { source, replacement } = named;
        let error = match self.import(certificate, fence, named).await {
            Ok(birth) => return Ok(FailedOver::serves(birth)),
            Err(error) => error,
        };
        let order = installer::ReleaseOrder {
            source_cell: fence.loss.source_cell.clone(), operation: fence.loss.operation, source, replacement,
        };
        match self.installer.release(&order).await {
            Ok(()) => {
                tracing::warn!(%source, %replacement, "A database of a lost Cell was freed from an id that was spent before its birth");
                Ok(FailedOver { source, replacement, end: FailoverEnd::IdSpent })
            }
            Err(held) => {
                tracing::debug!(%source, %replacement, code = %held.code.name, "The database stays bound to its replacement");
                Err(error)
            }
        }
    }

    /// Admit the loss with its expiring partner reader grant, then fence the lost writer.
    async fn fence(&self, admitted: &AdmittedLoss, certificate: &CellCertificate) -> Result<ReaderGrant> {
        let loss = &admitted.loss;
        self.destination(loss)?;
        let view = self.view.read_index(&certificate.manifest).await?;
        let cut = verify_cell_cut(certificate, &loss.source_cell, &view)?;
        loss.check(&cut)?;
        if !loss_step::grant_live(view.now.0, admitted.reader_expires_at.0) {
            return Err(Anomaly::from_code(
                Kind::NotFound(NotFoundKind::KeyExpired).code(), "The admitted loss's reader grant has already expired",
            ));
        }
        let receipt = self.writer.fence(admitted).await?;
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

    async fn import(&self, certificate: &CellCertificate, fence: &WriterFence, named: TakeOver) -> Result<DeclaredLossBirth> {
        let TakeOver { source, replacement } = named;
        self.destination(&fence.loss)?;
        let view = self.view.read_index(&certificate.manifest).await?;
        let selected = verify_fenced_database_cut(
            certificate, &fence.loss.source_cell, fence.loss.manifest_digest, source, &view,
        )?;
        let cut = selected.cell_cut();
        fence.verify(cut, &view)?;
        let database = selected.database();
        require_replacement(cut, replacement)?;
        let intent = ImportIntent {
            fence: fence.clone(),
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
            let fresh = verify_cell_cut(certificate, &intent.fence.loss.source_cell, &current)?;
            let proof = self.installer.admit(&intent, &fresh, &current, root, proof).await?;
            // Publication can outlive its reply. Confirm the source again before acknowledging it.
            let after = self.view.read_index(&certificate.manifest).await?;
            require_same_loss_view(&current, &after)?;
            let final_cut = verify_cell_cut(certificate, &intent.fence.loss.source_cell, &after)?;
            intent.fence.verify(&final_cut, &after)?;
            Ok(proof)
        };
        admission.await.map_err(Anomaly::with_prior_use_unknown)
    }

    /// Opens the certificate and image of one database again under the settled fence, and the witness after them.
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
        if let loss_step::Evidence::Installed((proof, signer), root) = evidence {
            proof.verify(current.cell_cut(), &view, &self.cell, proof.binding.replacement_database, root, signer)?;
        }
        Ok(SurvivingCertificate { view, checked_root: checked.checked_root })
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
    fn attest_cut(&self, coverage: &rtdb_recovery_proof::verified::VerifiedCoverage<'_>, challenge: &[u8; 16]) -> Result<Vec<u8>> {
        self.installer.sign_cut(&rtdb_recovery_proof::failover::CutObservation::latest(coverage, &self.cell, challenge))
    }

    async fn failover(&self, request: FailoverRequest) -> Result<SignedFailover> {
        let FailoverRequest { operation, source_cell, manifest_digest, databases } = request;
        let (certificate, view) = self.latest(&source_cell).await?
            .ok_or_else(|| recovery_unavailable("The lost Cell has no recovery certificate"))?;
        let cut = verify_cell_cut(&certificate, &source_cell, &view)?;
        if cut.digest() != manifest_digest {
            return Err(Anomaly::from_code(
                Kind::Conflict(ConflictKind::Conflict).code(), "The order does not name the newest certified cut of the Cell. Read the cut again",
            ));
        }
        // An order that could never end fences nothing.
        for named in &databases {
            cut.database(named.source)?;
            require_replacement(&cut, named.replacement)?;
        }
        let admitted = AdmittedLoss {
            loss: RegionLoss {
                operation, source_cell, replacement_cell: self.cell.clone(), partner_region: self.region.clone(), manifest_digest,
                expected_writer_generation: expected_generation(&view.writer),
            },
            reader_expires_at: Timestamp(region_recovery_w39_step::grant_end(view.now.0, READER_GRANT_MICROS)),
        };
        let grant = self.fence(&admitted, &certificate).await?;
        // One after the other: each checks that nothing else moved the witness of the lost Cell while it read there.
        let (mut ended, mut unsettled) = (Vec::with_capacity(databases.len()), None);
        for named in databases {
            match self.take_over(&certificate, &grant.fence, named).await {
                Ok(end) => ended.push(end),
                Err(error) => {
                    tracing::warn!(source = %named.source, replacement = %named.replacement, code = %error.code.name, "A database was not taken over");
                    unsettled.get_or_insert(error);
                }
            }
        }
        // The fence stands and other databases may be taken over, so no refusal of one database speaks for the whole order.
        if let Some(error) = unsettled { return Err(error.with_prior_use_unknown()); }
        self.installer.sign_failover(Failover { grant, databases: ended }).await.map_err(Anomaly::with_prior_use_unknown)
    }

    async fn record_destroyed(&self, request: DestroyedRegionRequest) -> Result<RegionDestruction> {
        let DestroyedRegionRequest { database, source_cell, loss, statement } = request;
        let destroyed = DestroyedRegion { source_cell, loss, replacement_cell: self.cell.clone(), statement, carried_from: None };
        self.partner.record_destroyed(database, self.installer.sign_destroyed(destroyed).await?).await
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
    clock: &'a dyn TimeOracle,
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
        reader_live(self.expires_at, self.clock.time_window().await?)
    }
}

#[cfg(test)]
mod whole_way;

fn out_of_scope(message: &'static str) -> Anomaly {
    Anomaly::from_code(public::OUT_OF_SCOPE.code(), message)
}

fn recovery_unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_recovery_proof::{IssuerMark, cell::WriterGeneration};
    use rtdb_dr_recovery::family_head::recovery::cell::keeper_rounds::KeeperAt;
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
            assert!(reader.get(locator).await.unwrap_err().has_detail(public::OUT_OF_SCOPE));
        }
        assert_eq!(backend.reads.load(Ordering::SeqCst), 0);
        let expired = Kind::NotFound(NotFoundKind::KeyExpired);
        assert!(reader.get("recovery/cell/1/database/image").await.unwrap_err().is(&expired));
        assert!(reader.get("recovery/cell/1/database/image").await.unwrap_err().is(&expired));
        assert_eq!(backend.reads.load(Ordering::SeqCst), 1);
    }
}

fn exporter(opener: &rtdb_writer::DatabaseOpener) -> rtdb_dr_export::image_export::Exporter<'_, rtdb_writer::DatabaseOpener> {
    rtdb_dr_export::image_export::Exporter::new(opener, opener.incidents().as_ref())
}
