//! Passive lifecycle for a surviving Cell to fence and import a declared regional loss.

use std::sync::Arc;

use async_trait::async_trait;
use logkeeper_contract::{BoxFuture, CellId, ReadResult, Refusal};
use rtdb_blob::ObjectKey;
use rtdb_crypto::PublicKey;
use rtdb_effects::WallClock;
use rtdb_keys::family_head::recovery::{
    CertificateReadRefusal, LineageKey, RecoveryActivation, RecoveryAuthority, RecoveryImageBuilder, RecoveryRead,
    RegionalFamilyRead, RestoreRequest, VerifiedCertificateRead, admit_restore,
    cell::{
        AdmittedLoss, BirthBinding, CellCertificate, CellCoverageRead, CellRecoveryRead, CellRecoveryView, DatabaseCut,
        DeclaredLossBirth, RegionLoss, VerifiedCellCut, WriterAuthority, WriterFence, WriterJournal,
        verify_cell_cut, verify_fenced_database_cut,
    },
    image::CertifiedImageBuilder,
};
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
pub mod history;
pub mod installer;
pub mod root;
pub mod shipping;
pub mod source;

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
}

pub struct SurvivingCertificate {
    pub certificate: CellCertificate,
    pub view: CellRecoveryView,
    pub database: VerifiedCertificateRead,
}

/// The view, fence and image installation come from mounted, surviving authorities.
#[async_trait]
pub trait RegionalRecovery: CellCoverageRead {
    async fn read_surviving_certificate(
        &self, request: SurvivingCertificateRequest,
    ) -> std::result::Result<SurvivingCertificate, CertificateReadRefusal>;
    /// Admit Control's loss decision with its expiring partner reader grant, then fence the lost writer.
    async fn fence(&self, admitted: AdmittedLoss, certificate: CellCertificate) -> Result<WriterFence>;
    async fn import(&self, request: ImportRequest) -> Result<DeclaredLossBirth>;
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
    pub fn qualified<B: RecoveryImageBuilder + 'static>(lifecycle: RecoveryLifecycle<B>) -> Self
    where
        B::Image: 'static,
    {
        Self::Qualified(QualifiedOperatorRecovery(Arc::new(lifecycle)))
    }

    /// The commissioned partner-Cell lifecycle: certified images, opened through the scoped surviving-region reader,
    /// install through the Control-registered replacement installer.
    pub fn commissioned(
        active: Arc<RecoveryActivation>, cell: String, region: String, clock: Arc<dyn WallClock>,
        ports: CommissionedPorts,
    ) -> Self {
        let CommissionedPorts { view, writer, source, imports, history, signer } = ports;
        let installer = installer::RegionalReplacementInstaller::new(imports, history, signer);
        Self::qualified(RecoveryLifecycle::new(active, cell, region, clock, RecoveryPorts {
            view,
            writer,
            source,
            builder: CertifiedImageBuilder,
            installer: Arc::new(installer),
        }))
    }

    pub fn service(&self) -> Result<&dyn RegionalRecovery> {
        match self {
            Self::Disabled => Err(recovery_unavailable("Bucketed family recovery has not passed the activation gate")),
            Self::Qualified(qualified) => Ok(qualified.0.as_ref()),
        }
    }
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

/// The mounted authorities of a commissioned replacement Cell.
pub struct CommissionedPorts {
    pub view: Arc<dyn CellRecoveryRead>,
    pub writer: Arc<dyn WriterAuthority>,
    pub source: Arc<dyn RegionalSource>,
    pub imports: installer::RegionImports,
    pub history: Arc<dyn installer::ReplacementHistory>,
    pub signer: Arc<dyn rtdb_crypto::Signer>,
}

pub struct NodeRecoveryPorts {
    pub writer: Arc<CellWriterEnrollment>,
    pub coverage: Arc<dyn CellCoverageRead>,
    /// The source Cell's shipping assembly, on the one node configured to ship.
    pub source: Option<assembly::SourceRecoveryPorts>,
}

/// The installer owns durable replacement birth and exact retry. Each intent permanently binds the
/// selected database to the original loss, manifest and source without assuming any source credentials.
#[async_trait]
pub trait ReplacementInstaller<Image>: Send + Sync {
    fn signing_key(&self) -> &PublicKey;
    async fn installed(&self, intent: &ImportIntent) -> Result<Option<InstalledBirth>>;
    /// Seal the checked history under the source's inherited lineage, whose key `lineage` this Cell wraps under its own
    /// key home, consume the registered source custody, and install the new identity and signed receipt before serving
    /// it. Retries recover the same birth.
    async fn install(
        &self, intent: &ImportIntent, cut: &VerifiedCellCut<'_>, image: Image, lineage: LineageKey,
    ) -> Result<InstalledBirth>;
}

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

pub struct InstalledBirth {
    pub committed_birth_digest: [u8; 32],
    pub proof: DeclaredLossBirth,
}

pub struct RecoveryLifecycle<B: RecoveryImageBuilder> {
    active: Arc<RecoveryActivation>,
    cell: String,
    region: String,
    clock: Arc<dyn WallClock>,
    view: Arc<dyn CellRecoveryRead>,
    writer: Arc<dyn WriterAuthority>,
    source: Arc<dyn RegionalSource>,
    builder: B,
    installer: Arc<dyn ReplacementInstaller<B::Image>>,
}

pub struct RecoveryPorts<B: RecoveryImageBuilder> {
    pub view: Arc<dyn CellRecoveryRead>,
    pub writer: Arc<dyn WriterAuthority>,
    pub source: Arc<dyn RegionalSource>,
    pub builder: B,
    pub installer: Arc<dyn ReplacementInstaller<B::Image>>,
}

impl<B: RecoveryImageBuilder> RecoveryLifecycle<B> {
    pub fn new(
        active: Arc<RecoveryActivation>,
        cell: String,
        region: String,
        clock: Arc<dyn WallClock>,
        ports: RecoveryPorts<B>,
    ) -> Self {
        Self {
            active,
            cell,
            region,
            clock,
            view: ports.view,
            writer: ports.writer,
            source: ports.source,
            builder: ports.builder,
            installer: ports.installer,
        }
    }

    fn destination(&self, loss: &RegionLoss) -> Result<()> {
        if loss.replacement_cell != self.cell || loss.partner_region != self.region {
            return Err(out_of_scope("Regional recovery must run on the named replacement Cell in the partner region"));
        }
        Ok(())
    }

    async fn open_source(
        &self, cut: &VerifiedCellCut<'_>, database: &DatabaseCut, fence: &WriterFence, witnessed_now: Timestamp,
    ) -> Result<(RegionalOpening, ObjectKey, Timestamp)> {
        fence.admit_reader(witnessed_now)?;
        let expires_at = database.bucket.expires_at.min(fence.reader_expires_at);
        let prefix = ObjectKey::new(cut.manifest().prefix.as_str())
            .map_err(|_| out_of_scope("Invalid Cell recovery reader prefix"))?;
        let opening = self.source.open(RegionalSourceCut {
            source_cell: &cut.manifest().cell,
            fence,
            founder: database.bucket.founder,
            domain: &database.bucket.domain,
            region: &self.region,
            prefix: &prefix,
            expires_at,
        }).await?;
        if opening.family.region() != self.region {
            return Err(out_of_scope("Family material is outside the admitted recovery region"));
        }
        Ok((opening, prefix, expires_at))
    }

    fn check_installation(
        &self,
        receipt: InstalledBirth,
        cut: &VerifiedCellCut<'_>,
        intent: &ImportIntent,
    ) -> Result<DeclaredLossBirth> {
        let binding = &receipt.proof.binding;
        if *binding != intent.bind_birth(receipt.committed_birth_digest) {
            return Err(out_of_scope("The installed replacement belongs to another regional import"));
        }
        binding.check(cut)?;
        receipt.proof.verify_installation(
            &self.cell,
            intent.replacement,
            receipt.committed_birth_digest,
            self.installer.signing_key(),
        )?;
        Ok(receipt.proof)
    }
}

/// Serves the local writer checks from the same independent authority used to settle a regional loss.
pub struct CellWriterEnrollment {
    _active: Arc<RecoveryActivation>,
    journal: Arc<dyn WriterJournal>,
    cell: CellId,
    generation: std::num::NonZeroU64,
}

impl CellWriterEnrollment {
    pub fn new(
        active: Arc<RecoveryActivation>,
        journal: Arc<dyn WriterJournal>,
        cell: CellId,
        generation: std::num::NonZeroU64,
    ) -> Self {
        Self { _active: active, journal, cell, generation }
    }
}

impl rtdb_log::database_scope::CellWriteFence for CellWriterEnrollment {
    fn check(&self, cell: &CellId) -> BoxFuture<'_, ReadResult<()>> {
        let matches = cell == &self.cell;
        Box::pin(async move {
            if !matches {
                return Err(Refusal::Fenced);
            }
            let current = self.journal.read_generation(self.cell.as_str()).await.map_err(|_| Refusal::Unreachable)?;
            current.admit(self.generation).map_err(|_| Refusal::Fenced)
        })
    }
}

#[async_trait]
impl<B: RecoveryImageBuilder> CellCoverageRead for RecoveryLifecycle<B> {
    async fn latest(&self, cell: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>> {
        self.view.latest(cell).await
    }
}

#[async_trait]
impl<B: RecoveryImageBuilder> RegionalRecovery for RecoveryLifecycle<B> {
    async fn read_surviving_certificate(
        &self, request: SurvivingCertificateRequest,
    ) -> std::result::Result<SurvivingCertificate, CertificateReadRefusal> {
        let source = request.source_cell.as_str();
        let (certificate, first) = self.latest(source).await?
            .ok_or_else(|| recovery_unavailable("The source Cell has no current recovery certificate"))?;
        let selected = verify_fenced_database_cut(&certificate, source, request.manifest_digest, request.source_database, &first)?;
        self.destination(&selected.fence().loss)?;
        let (opening, prefix, expires_at) = self.open_source(
            selected.cell_cut(), selected.database(), selected.fence(), first.now,
        ).await?;
        let reader = ScopedReader { prefix, expires_at, clock: self.clock.as_ref(), read: opening.read.as_ref() };
        let checked = opening.family.read_fenced_certificate(
            &self.active, &selected, &reader, opening.authority.as_ref(), &self.builder,
        ).await?;
        let view = self.view.read_index(&certificate.manifest).await?;
        require_same_loss_view(&first, &view)?;
        verify_fenced_database_cut(&certificate, source, request.manifest_digest, request.source_database, &view)?;
        reader.check_time()?;
        Ok(SurvivingCertificate { certificate, view, database: checked })
    }

    async fn fence(&self, admitted: AdmittedLoss, certificate: CellCertificate) -> Result<WriterFence> {
        let loss = &admitted.loss;
        self.destination(loss)?;
        let view = self.view.read_index(&certificate.manifest).await?;
        let cut = verify_cell_cut(&certificate, &loss.source_cell, &view)?;
        loss.check(&cut)?;
        if admitted.reader_expires_at <= view.now {
            return Err(Anomaly::from_code(
                Kind::NotFound(NotFoundKind::KeyExpired).code(), "The admitted loss's reader grant has already expired",
            ));
        }
        let receipt = self.writer.fence(&admitted).await?;
        let verify = async {
            if receipt.loss != *loss || receipt.reader_expires_at != admitted.reader_expires_at {
                return Err(out_of_scope("The writer receipt belongs to a different declared loss"));
            }
            let view = self.view.read_index(cut.manifest()).await?;
            receipt.verify(&cut, &view)
        };
        verify.await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(receipt)
    }

    async fn import(&self, request: ImportRequest) -> Result<DeclaredLossBirth> {
        let ImportRequest { certificate, fence, source, replacement } = request;
        self.destination(&fence.loss)?;
        let view = self.view.read_index(&certificate.manifest).await?;
        let cut = verify_cell_cut(&certificate, &fence.loss.source_cell, &view)?;
        fence.verify(&cut, &view)?;
        let database = cut.database(source)?;
        if replacement.is_nil() || cut.database(replacement).is_ok() {
            return Err(out_of_scope("Regional import requires a distinct replacement database"));
        }
        let intent = ImportIntent {
            fence,
            source,
            replacement,
            covered_position: database.covered_position,
            covered_version: database.covered_version,
            database_certificate_digest: database.certificate_digest,
        };
        if let Some(receipt) = self.installer.installed(&intent).await? {
            return self.check_installation(receipt, &cut, &intent);
        }

        let (opening, prefix, expires_at) = self.open_source(&cut, database, &intent.fence, view.now).await?;
        let reader = ScopedReader { prefix, expires_at, clock: self.clock.as_ref(), read: opening.read.as_ref() };
        let request = RestoreRequest { verified: &cut, source, fence: &intent.fence, member: replacement };
        let image =
            admit_restore(&self.active, &opening.family, request, &reader, opening.authority.as_ref(), &self.builder)
                .await?;
        let lineage = opening.authority.inherited_lineage(&database.bucket).await?;
        let receipt = self.installer.install(&intent, &cut, image, lineage).await?;
        self.check_installation(receipt, &cut, &intent).map_err(Anomaly::with_prior_use_unknown)
    }
}

fn require_same_loss_view(first: &CellRecoveryView, current: &CellRecoveryView) -> Result<()> {
    if first.head != current.head || first.latest != current.latest || first.fence != current.fence {
        return Err(recovery_unavailable("The Cell recovery observation changed during the certificate read"));
    }
    if first.cell != current.cell || first.now > current.now {
        return Err(Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, "The Cell recovery observation regressed"));
    }
    Ok(())
}

struct ScopedReader<'a> {
    prefix: ObjectKey,
    expires_at: Timestamp,
    clock: &'a dyn WallClock,
    read: &'a dyn RecoveryRead,
}

#[async_trait]
impl RecoveryRead for ScopedReader<'_> {
    async fn get(&self, locator: &str) -> Result<Vec<u8>> {
        let key = ObjectKey::new(locator).map_err(|_| out_of_scope("Invalid recovery object name"))?;
        if key.strip_prefix(&self.prefix).is_none() {
            return Err(out_of_scope("Recovery object leaves the admitted prefix"));
        }
        self.check_time()?;
        let sealed = self.read.get(key.as_str()).await?;
        self.check_time()?;
        Ok(sealed)
    }
}

impl ScopedReader<'_> {
    fn check_time(&self) -> Result<()> {
        if self.clock.now().as_micros() >= self.expires_at.0 {
            return Err(Anomaly::from_code(
                Kind::NotFound(NotFoundKind::KeyExpired).code(),
                "The scoped recovery reader has expired",
            ));
        }
        Ok(())
    }
}

fn out_of_scope(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::OutOfScope).code(), message)
}

fn recovery_unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_effects::WallTime;
    use rtdb_keys::family_head::recovery::IssuerMark;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    struct Time(AtomicI64);

    impl WallClock for Time {
        fn now(&self) -> WallTime {
            WallTime::from_micros(self.0.load(Ordering::SeqCst))
        }
    }

    struct BucketReader<'a> {
        reads: AtomicUsize,
        time: &'a Time,
    }

    #[test]
    fn a_changed_manifest_or_fence_withholds_surviving_evidence() {
        let view = || CellRecoveryView {
            cell: "source".into(),
            head: IssuerMark { issuer: Uuid::from_u128(1), position: 2, chain: [2; 32] },
            now: Timestamp(10),
            latest: Some([3; 32]),
            live_buckets: Vec::new(),
            fence: Some(WriterFence {
                loss: RegionLoss {
                    operation: Uuid::from_u128(4),
                    source_cell: "source".into(),
                    replacement_cell: "partner".into(),
                    partner_region: "region-b".into(),
                    manifest_digest: [3; 32],
                    expected_writer_generation: std::num::NonZeroU64::MIN,
                },
                generation: std::num::NonZeroU64::new(2).unwrap(),
                reader_expires_at: Timestamp(20),
            }),
        };
        let first = view();
        let mut current = view();
        current.now = Timestamp(11);
        assert!(require_same_loss_view(&first, &current).is_ok());
        current.fence = None;
        assert_eq!(require_same_loss_view(&first, &current).unwrap_err().code, rtdb_keys::errors::KEY_HOME);
        let mut current = view();
        current.latest = Some([5; 32]);
        assert_eq!(require_same_loss_view(&first, &current).unwrap_err().code, rtdb_keys::errors::KEY_HOME);
        let mut current = view();
        current.now = Timestamp(9);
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
        let clock = Time(AtomicI64::new(1));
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
