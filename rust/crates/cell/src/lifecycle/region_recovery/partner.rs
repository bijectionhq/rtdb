//! The partner Cell's designated recovery node: the storage half of a regional import.
//!
//! Control opens no storage domain, so it never opens a declared loss's source history nor bears a replacement. One
//! designated node of the partner Cell (the one node of `recoveryShipping.pool`) holds the source
//! opening (the scoped partner-region reader, the surviving family read and the recovery authority) and this Cell's
//! storage plane (its unit store, its fork families' key home and the [`ReplacementRoot`]).
//! Control dials it over the authenticated peer channel (`peer::Request::PartnerRecovery`, admitted only from this
//! Cell's Control) to check a fenced certificate, bear a replacement and open its first writer.
//! Control keeps every decision it owns: the loss fence, the import and birth records, the inherited founder entry,
//! the signed birth receipt and the replacement's admission.

#[path = "partner_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod partner_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod birth_read_step;

pub(super) use partner_step::{destination, fresh_replacement};

use rtdb_domain::time::TimeOracle;
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_blob::{Dated, Observed};
use rtdb_unit_contract::ObjectKey;
use futures::StreamExt as _;
use rtdb_domain::{names::CellName, write_fence::{CellWriteFence, WriteRefusal}};
use rtdb_history::attachment::tenant_access::TenantAccess;
use rtdb_frame_evidence::{frame_header::FrameHeader, stored_frame::StoredFrame};
use rtdb_history::lineage::{Birth, BirthTerms, ForkPoint, ForkedBirth};
use rtdb_log::{RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::Lsn;
use rtdb_recovery_proof::{
    CertificateReadRefusal, cell::{CellRecoveryRead, DatabaseCut, ReaderGrant, WriterFence},
    verified::{VerifiedCellCut, verify_cell_cut, verify_fenced_database_cut},
    replaced::{ReplacedRegion, SignedDestroyedRegion},
};
use rtdb_dr_recovery::family_head::recovery::{
    RecoveryActivation, RecoveryImage, RestoreRequest, admit_restore, cell::{admit_reader, keep_after},
    image::{CertifiedImage, CertifiedImageBuilder, ImageAccess},
};
use rtdb_unit_store::birth_records::{
    RegionDestruction, family_root, lineage_of, record_region_destruction, replaced_regions,
};
use rtdb_unit_store::birth_records::StorageKeys;
use rtdb_reclaim::ImportWindow;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{
    error::{Anomaly, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};
use uuid::Uuid;

use super::{
    RegionalOpening, RegionalSource, RegionalSourceCut, ScopedReader, SurvivingCertificateRequest,
    out_of_scope, recovery_unavailable, require_replacement, require_same_loss_view,
    types::{ReleaseOrder, ReplacementBirth, ReplacementRoot},
};
pub use super::messages::{
    PartnerAnswer, PartnerBirth, PartnerBirthRequest, PartnerCertificate, PartnerCertificateRequest,
    PartnerFounder, PartnerRequest,
};

/// Control's port to its Cell's designated recovery node.
#[async_trait]
pub trait PartnerNode: Send + Sync {
    /// Open the fenced source database's certificate in the partner region and check it against the surviving family.
    async fn read_certificate(
        &self, request: &PartnerCertificateRequest,
    ) -> std::result::Result<PartnerCertificate, CertificateReadRefusal>;

    /// Arm the timer that ends an import into `replacement` which stopped, at the keepers' time `at`, when no attempt can bear it
    /// any more. `attempt` names the timer, so a repeat arms the same one.
    async fn arm_import(&self, replacement: Uuid, attempt: Uuid, at: i64) -> Result<()>;

    /// Whether the id `replacement` is spent, so that no birth gets it any more.
    async fn is_spent(&self, replacement: Uuid) -> Result<bool>;

    /// Has the witness of the lost Cell give up the replacement of `order`, whose id is spent. `Some` is the replacement that it
    /// names on, and then nothing changed.
    async fn give_up(&self, order: &ReleaseOrder) -> Result<Option<Uuid>>;

    /// Restore the fenced source database's checked image and bear `replacement` from it in this Cell's storage plane.
    /// An exact retry returns the first birth's facts; the born replacement serves nothing until Control admits it.
    async fn bear(&self, request: &PartnerBirthRequest) -> Result<PartnerBirth>;

    async fn open_writer(&self, replacement: Uuid, source: rtdb_storage_encoding::coord::TimedCut, root: [u8; 32], terms: BirthTerms) -> Result<rtdb_cell_registers::records::ServingScope>;

    /// Record, for a loss the family of `database` was imported from, that the lost Cell's storage is destroyed. Returns
    /// the statement that stands.
    async fn record_destroyed(&self, database: Uuid, statement: SignedDestroyedRegion) -> Result<RegionDestruction>;
}

impl From<&SurvivingCertificateRequest> for PartnerCertificateRequest {
    fn from(request: &SurvivingCertificateRequest) -> Self {
        Self {
            source_cell: request.source_cell.as_str().to_owned(),
            source_database: request.source_database,
            manifest_digest: request.manifest_digest,
            replacement: request.replacement.as_ref().map(|proof| proof.binding.replacement_database),
        }
    }
}

fn check_replacement(birth: &ReplacementBirth<'_>) -> Result<()> {
    use partner_step::BirthCheck;
    let ReplacementBirth { source, lost, replacement, point, binding, image, lineage } = birth;
    let whole = partner_step::whole_source(
        source.as_u128(), image.database().as_u128(), replacement.as_u128(),
        u128::from_be_bytes(point.cut.basis.database_id()),
    );
    match partner_step::birth_check(
        whole, *binding == image.binding(binding.certificate_digest), point.cut == binding.cut,
        lineage.founder() == binding.lineage, lost.since().0, point.cut.system_time.0,
    ) {
        BirthCheck::Mismatch => Err(fault("A replacement birth disagrees with its checked image")),
        BirthCheck::Admit => Ok(()),
    }
}

/// The storage plane of this Cell: roots the family at the replacement, wraps the inherited family key under this Cell's
/// key home and bears the replacement's catalog through the [`ReplacementRoot`]. Every step is idempotent.
pub struct ReplacementPlane {
    cell: CellName,
    units: Arc<UnitStore>,
    families: StorageKeys,
    root: Arc<dyn ReplacementRoot>,
    clock: Arc<dyn TimeOracle>,
}

impl ReplacementPlane {
    /// `clock` is the keepers' clock that ends the imports of a family ([`Self::require_images`]).
    pub fn new(
        cell: CellName, units: Arc<UnitStore>, families: StorageKeys, root: Arc<dyn ReplacementRoot>,
        clock: Arc<dyn TimeOracle>,
    ) -> Self {
        Self { cell, units, families, root, clock }
    }

    /// Check the birth against its image, then inherit the family and bear the replacement. Nothing is written before
    /// the checks pass.
    pub async fn bear(&self, birth: ReplacementBirth<'_>) -> Result<PartnerBirth> {
        check_replacement(&birth)?;
        let ReplacementBirth { source, lost, replacement, point, binding, image, lineage } = &birth;
        let access = match image.birth().rebased(&self.cell)?.access {
            ImageAccess::Closed => None,
            ImageAccess::Hidden => Some(TenantAccess::Hidden),
            ImageAccess::Open => Some(TenantAccess::Open),
            ImageAccess::Restricted { identities, ceilings } => Some(TenantAccess::restricted(identities, ceilings)),
        };
        let bound = binding.digest()?;
        let replaced = image.base().replaced.followed_by((*lost).clone())?;
        // The birth goes first, so that a member leads to the adopted key wherever this attempt stops, and so that the clock is
        // read after it. A repeat takes the same steps and reads the clock again.
        let recorded = Dated::read(self.root.inherit(*replacement, lineage.founder(), &replaced)).await?;
        self.require_images(*replacement, recorded.answered()).await?;
        self.families.adopt(lineage).await?;
        let committed_birth_digest = self.root.bear(&birth).await?;
        self.require_inherited_lineage(*replacement, binding.lineage).await?;
        Ok(PartnerBirth {
            source: *source,
            replacement: *replacement,
            version: point.cut.basis.version().0,
            time: point.cut.system_time,
            committed_birth_digest,
            binding: bound,
            database_certificate_digest: binding.certificate_digest,
            access,
            statement: image.birth().statement,
            audience_seed: image.birth().audience_seed,
            founder: lineage.founder(),
            founder_bound: image.base().founder.into(),
            destroyed: image.base().destroyed.clone(),
        })
    }

    /// Refuses an import once the images of its family may have ended. Its birth record had answered at `recorded`, and the
    /// round has to begin after that. From when they certainly have, the disposal of the
    /// family's last member destroys the lineage key for good ([`ImportWindow`]). It lists the members after that, so it
    /// finds every import that passes here. One that is refused is ended unborn by the timer that it armed
    /// ([`crate::lifecycle::acts::LifecycleActs::end_unborn_import`]).
    async fn require_images(&self, replacement: Uuid, recorded: Observed) -> Result<()> {
        let Some(images_end) = replaced_regions(&self.units, replacement).await?.images_end() else {
            return Err(fault("An imported family names no lost region"));
        };
        let window = ImportWindow::until(images_end);
        let round = Dated::read(self.clock.time_window()).await?;
        let (lower, upper) = (round.lower().timestamp(), round.upper());
        let admitted = window.admits(recorded, round.since(), lower, upper);
        let Some(expired) = partner_step::image_access(admitted, window.has_ended(lower, upper)) else {
            return Ok(());
        };
        Err(if expired {
            Anomaly::from_code(Kind::NotFound(NotFoundKind::KeyExpired).code(), "The recovery images of this family have ended")
        } else {
            Anomaly::from_code(rtdb_keys::errors::ROUND_UNDETERMINED,
                "The keeper round straddles the end of the family's recovery images; a fresh round decides")
        })
    }

    /// Records Control's signed statement that a region this family was imported from is destroyed. The record owner checks
    /// the signature and that it is this Cell's Control.
    pub async fn record_destroyed(
        &self, database: Uuid, statement: SignedDestroyedRegion, recorded_at: Timestamp,
    ) -> Result<RegionDestruction> {
        record_region_destruction(&self.units, database, statement, recorded_at).await
    }

    /// The replacement's lineage is the certified source lineage, its key is held in this Cell's key home, and the
    /// replacement roots the family here, so disposing it destroys the key.
    async fn require_inherited_lineage(&self, replacement: Uuid, founder: Uuid) -> Result<()> {
        if !partner_step::lineage_matches(founder.as_u128(), lineage_of(&self.units, replacement).await?.as_u128())
            || !partner_step::has_root(founder.as_u128(), family_root(&self.units, replacement).await?.map(|id| id.as_u128()))
            || !self.families.holds(founder).await?
        {
            return Err(fault("A regional replacement must inherit the certified source lineage under this Cell's key home"));
        }
        Ok(())
    }
}

/// What deploy opens on the partner Cell's designated recovery node.
pub struct PartnerRecoveryPorts {
    pub active: Arc<RecoveryActivation>,
    /// This Cell, the replacement Cell every admitted loss names.
    pub cell: CellName,
    /// This Cell's region, the partner region every admitted loss names.
    pub region: String,
    /// This node's keepers' clock: every reader admission under the loss's grant is judged on a fresh round of it.
    pub clock: Arc<dyn TimeOracle>,
    pub view: Arc<dyn CellRecoveryRead>,
    pub source: Arc<dyn RegionalSource>,
    pub plane: ReplacementPlane,
    /// What every writer of this node asks before it acknowledges. An import opens no writer where no region is behind it.
    pub fence: Arc<dyn CellWriteFence>,
}

/// Passive Object: the designated recovery node's end of [`PartnerNode`].
pub struct PartnerRecovery {
    active: Arc<RecoveryActivation>,
    cell: CellName,
    region: String,
    clock: Arc<dyn TimeOracle>,
    view: Arc<dyn CellRecoveryRead>,
    source: Arc<dyn RegionalSource>,
    plane: ReplacementPlane,
    fence: Arc<dyn CellWriteFence>,
}

impl PartnerRecovery {
    pub fn new(ports: PartnerRecoveryPorts) -> Self {
        let PartnerRecoveryPorts { active, cell, region, clock, view, source, plane, fence } = ports;
        Self { active, cell, region, clock, view, source, plane, fence }
    }

    /// Answer one request from this Cell's Control.
    pub async fn answer(&self, request: PartnerRequest, node: &dyn crate::lifecycle::serving::NodeServingPort) -> Result<PartnerAnswer> {
        match request {
            PartnerRequest::ReadCertificate(request) => self.certificate_answer(&request).await,
            PartnerRequest::Bear(request) => {
                // Before the source's image is opened: from then on the witness names the replacement.
                let spent = node.acts().is_spent(rtdb_store::register::Db(request.replacement)).await?;
                if !partner_step::may_act(spent, false) {
                    return Err(spent_replacement(request.replacement));
                }
                self.bear(&request).await.map(PartnerAnswer::Born)
            }
            PartnerRequest::IsSpent { replacement } => node.acts().is_spent(rtdb_store::register::Db(replacement)).await.map(PartnerAnswer::Spent),
            PartnerRequest::GiveUp(order) => self.give_up(node, order).await,
            PartnerRequest::RecordDestroyed { database, statement } => {
                let recorded_at = self.clock.time_window().await?.upper();
                self.plane.record_destroyed(database, statement, recorded_at).await.map(PartnerAnswer::Destroyed)
            }
            PartnerRequest::OpenWriter { replacement, source, root, terms } => {
                self.open_writer(node, replacement, source, root, terms).await
            }
        }
    }

    async fn give_up(&self, node: &dyn crate::lifecycle::serving::NodeServingPort, order: ReleaseOrder) -> Result<PartnerAnswer> {
        let replacement = rtdb_store::register::Db(order.replacement);
        if !partner_step::may_act(node.acts().is_spent(replacement).await?, true) {
            return Err(out_of_scope("Only a replacement whose id is spent is given up"));
        }
        let fenced = node.acts().is_fenced_unborn(replacement).await?;
        self.view.give_up_exposure(&order.source_cell, order.operation, order.source, order.replacement, fenced).await
            .map(|names| PartnerAnswer::GivenUp { names })
    }

    async fn certificate_answer(&self, request: &PartnerCertificateRequest) -> Result<PartnerAnswer> {
        Ok(match self.read_certificate(request).await {
            Ok(report) => PartnerAnswer::Certificate(report),
            Err(CertificateReadRefusal::Unavailable(refusal)) => PartnerAnswer::CertificateRefused { integrity: false, refusal },
            Err(CertificateReadRefusal::Integrity(refusal)) => PartnerAnswer::CertificateRefused { integrity: true, refusal },
        })
    }

    /// Wakes the first writer of a replacement that this node bore, and answers its scope once its birth record is committed.
    async fn open_writer(
        &self, node: &dyn crate::lifecycle::serving::NodeServingPort, replacement: Uuid,
        source: rtdb_storage_encoding::coord::TimedCut, root: [u8; 32], terms: BirthTerms,
    ) -> Result<PartnerAnswer> {
        let expected = ForkedBirth::imported(replacement.into(), source.basis.database, ForkPoint { cut: source }, root, terms)?;
        let seats = node.seats();
        let log = seats.pool_log();
        self.require_enrolled().await?;
        match first_record(log.log.as_ref(), replacement).await? {
            Some(first) => require_birth(&first, expected)?,
            None => require_initial(log.log.as_ref(), replacement, root).await?,
        }
        let (verdict, hold) = node.wake_demand(replacement.into()).await?;
        let (crate::lifecycle::serving::Verdict::Accept { scope }, Some(hold)) = (verdict, hold) else {
            return Err(recovery_unavailable("The replacement writer did not open"));
        };
        let observed = crate::observed::Observed::read(
            &seats.registers().control_records(), seats.cell(), log, rtdb_store::register::Db(replacement),
        ).await?.ok_or_else(|| recovery_unavailable("The replacement has no standing"))?;
        let first = first_record(log.log.as_ref(), replacement).await?
            .ok_or_else(|| recovery_unavailable("The replacement has no committed birth record"))?;
        require_birth(&first, expected)?;
        self.require_enrolled().await?;
        hold.require_active_writer(&scope, &observed).await?;
        Ok(PartnerAnswer::Opened(scope))
    }

    /// Refuses once the witness has given the writers of this Cell up, and where it doesn't watch them at all.
    async fn require_enrolled(&self) -> Result<()> {
        if self.fence.region().is_none() {
            return Err(recovery_unavailable("The recovery pool has no Cell writer enrollment"));
        }
        self.fence.check(&self.cell).await.map_err(|refused| match refused {
            WriteRefusal::Fenced => StorageRefusal::Fenced.anomaly(),
            WriteRefusal::Unwitnessed => Anomaly::from_code(
                rtdb_log::errors::REGION_UNWITNESSED, "The recovery witness did not confirm the writers of this Cell",
            ),
        })
    }

    fn destination(&self, fence: &WriterFence) -> Result<()> {
        if !partner_step::destination(fence.loss.replacement_cell == self.cell.as_str(), fence.loss.partner_region == self.region) {
            return Err(out_of_scope("Regional recovery must run on the named replacement Cell in the partner region"));
        }
        Ok(())
    }

    /// Opens the source behind the settled fence once its reader is admitted on a fresh keeper round of this node's
    /// clock ([`admit_reader`]); no host clock decides it.
    async fn open_source(
        &self, cut: &VerifiedCellCut<'_>, database: &DatabaseCut, grant: &ReaderGrant,
    ) -> Result<(RegionalOpening, ObjectKey, Timestamp)> {
        admit_reader(grant, self.clock.time_window().await?)?;
        let expires_at = database.bucket.expires_at.min(grant.expires_at);
        let prefix = ObjectKey::new(database.object_prefix()?)?;
        let opening = self.source.open(RegionalSourceCut {
            source_cell: &cut.manifest().cell,
            fence: &grant.fence,
            founder: database.bucket.founder,
            domain: &database.bucket.domain,
            region: &self.region,
            prefix: &prefix,
            expires_at,
        }).await?;
        if opening.family.region() != self.region {
            return Err(out_of_scope("Family material is outside the admitted recovery region"));
        }
        // The round before the open refuses early; one begun after the open completed admits it.
        Ok((keep_after(grant, self.clock.as_ref(), opening).await?, prefix, expires_at))
    }
}

fn spent_replacement(replacement: Uuid) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::CLAIMED_ID_TAKEN, format!(
        "The id {replacement} is spent, so the import can never bear it; repeat the failover, which frees its source, and import it \
         under another id",
    ))
}

impl PartnerRecovery {
    async fn read_certificate(
        &self, request: &PartnerCertificateRequest,
    ) -> std::result::Result<PartnerCertificate, CertificateReadRefusal> {
        let source = request.source_cell.as_str();
        let (certificate, first) = self.view.latest(source).await?
            .ok_or_else(|| recovery_unavailable("The source Cell has no current recovery certificate"))?;
        let selected = verify_fenced_database_cut(&certificate, source, request.manifest_digest, request.source_database, &first)?;
        self.destination(selected.fence())?;
        let (opening, prefix, expires_at) = self.open_source(selected.cell_cut(), selected.database(), selected.grant()).await?;
        let reader = ScopedReader { prefix, expires_at, clock: self.clock.as_ref(), read: opening.read.as_ref() };
        let (checked, image) = opening.family.read_fenced_certificate(
            &self.active, &selected, &reader, opening.authority.as_ref(), &CertifiedImageBuilder,
        ).await?;
        let checked_root = if let Some(replacement) = request.replacement {
            let binding = image.check_certified(selected.database())?;
            self.plane.require_inherited_lineage(replacement, binding.lineage).await?;
            let actual = self.plane.root.reopen(replacement, &binding, &image).await?;
            opening.family.confirm_checked_head(&checked).await?;
            Some(actual)
        } else {
            None
        };
        drop(image);
        let view = self.view.read_index(&certificate.manifest).await?;
        require_same_loss_view(&first, &view)?;
        verify_fenced_database_cut(&certificate, source, request.manifest_digest, request.source_database, &view)?;
        reader.check_time().await?;
        Ok(PartnerCertificate { database: checked.report(), checked_root })
    }

    pub(super) async fn bear(&self, request: &PartnerBirthRequest) -> Result<PartnerBirth> {
        let PartnerBirthRequest { fence, source, replacement } = request;
        self.destination(fence)?;
        let source_cell = fence.loss.source_cell.as_str();
        let (certificate, view) = self.view.latest(source_cell).await?
            .ok_or_else(|| recovery_unavailable("The source Cell has no current recovery certificate"))?;
        let cut = verify_cell_cut(&certificate, source_cell, &view)?;
        let grant = fence.verify(&cut, &view)?;
        let database = cut.database(*source)?;
        require_replacement(&cut, *replacement)?;
        let (opening, prefix, expires_at) = self.open_source(&cut, database, grant).await?;
        let reader = ScopedReader { prefix, expires_at, clock: self.clock.as_ref(), read: opening.read.as_ref() };
        let restore = RestoreRequest { verified: &cut, source: *source, grant, member: *replacement };
        let image: CertifiedImage = admit_restore(
            &self.active, &opening.family, restore, &reader, opening.authority.as_ref(), &CertifiedImageBuilder,
            self.clock.as_ref(),
        ).await?;
        let lineage = opening.authority.inherited_lineage(&database.bucket, self.clock.time_window().await?).await?;
        // A round begun after the key was read admits it; on refusal the key is dropped before the birth wraps it.
        let lineage = keep_after(grant, self.clock.as_ref(), lineage).await?;
        let binding = image.check_certified(database)?;
        let (_, logical) = RecoveryImage::cut(&image);
        let manifest = cut.manifest();
        // The siblings that are still to be imported need the key that this birth adopts.
        let images_end = manifest.databases.iter().fold(database.bucket.expires_at, |end, cut| {
            Timestamp(partner_step::sibling_end(
                database.bucket.founder.as_u128(), cut.bucket.founder.as_u128(), end.0, cut.bucket.expires_at.0,
            ))
        });
        let lost = ReplacedRegion::new(
            &manifest.cell, fence.loss.operation, &manifest.source_region, logical.system_time, images_end,
        )?;
        let born = self.plane.bear(ReplacementBirth {
            source: *source,
            lost: &lost,
            replacement: *replacement,
            point: ForkPoint { cut: logical },
            binding,
            image: &image,
            lineage: &lineage,
        }).await?;
        if born.database_certificate_digest != database.certificate_digest {
            return Err(fault("The born replacement binds another database certificate"));
        }
        Ok(born)
    }
}

/// The opening of the first record of `database`; `None` while its log has no record.
async fn first_record(log: &dyn RtdbLog, database: Uuid) -> Result<Option<FrameHeader>> {
    const FIRST: Lsn = Lsn(1);
    let database = database.into();
    if !birth_read_step::birth_reachable(log.tip(database).await.map_err(StorageRefusal::anomaly)?.0, FIRST.0) { return Ok(None); }
    let mut frames = log.read(database, FIRST, FIRST).map_err(StorageRefusal::anomaly)?;
    match frames.next().await {
        Some(Ok((FIRST, frame))) => Ok(Some(StoredFrame::decode(&frame.body)?.opening.header)),
        Some(Err(StorageRefusal::Gone)) => {
            Err(recovery_unavailable("The log no longer has the birth record of the replacement, so its birth can't be confirmed"))
        }
        Some(Err(refused)) => Err(refused.anomaly()),
        Some(Ok(_)) | None => Err(recovery_unavailable("The log did not give the birth record of the replacement")),
    }
}

/// An earlier wake may have opened the log and written nothing. The log keeps the root that it was born on until then.
async fn require_initial(log: &dyn RtdbLog, database: Uuid, root: [u8; 32]) -> Result<()> {
    let installed = log.durable_root(database.into()).await.map_err(StorageRefusal::anomaly)?;
    if installed.is_some_and(|installed| partner_step::stands_on_birth_root(installed.digest() == root, installed.cursor().through().0)) {
        return Ok(());
    }
    Err(fault("The log of the replacement does not begin on the root of its birth"))
}

fn require_birth(first: &FrameHeader, expected: ForkedBirth) -> Result<()> {
    let named = first.birth().and_then(Birth::forked) == Some(expected);
    let opened = expected.open_import(1, first.coordinates()?.place()).is_some();
    if partner_step::opens_import(named, opened) { return Ok(()); }
    Err(fault("The birth record of the replacement disagrees with the installed root"))
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}
