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

pub(super) use partner_step::{destination, fresh_replacement};

use std::sync::Arc;

use async_trait::async_trait;
use rtdb_blob::{Dated, ObjectKey, Observed};
use rtdb_history::attachment::tenant_access::TenantAccess;
use rtdb_domain::names::CellName;
use rtdb_history::lineage::{AudienceSeed, BirthStatement, BirthTerms, ForkPoint};
use rtdb_recovery_proof::{
    CertificateReadRefusal, CertificateReadReport, cell::{CellRecoveryRead, DatabaseCut, ReaderGrant, WriterFence},
    verified::{VerifiedCellCut, verify_cell_cut, verify_fenced_database_cut},
    replaced::{DestroyedRegion, ReplacedRegion, SignedDestroyedRegion},
};
use rtdb_dr_recovery::family_head::recovery::{
    RecoveryActivation, RecoveryImage, RestoreRequest, admit_restore, cell::{KeeperClock, admit_reader, keep_after},
    image::{CertifiedImage, CertifiedImageBuilder, FounderBound, ImageAccess, ImageLineage},
};
use logkeeper_contract::OnlineBounds;
use rtdb_log::database_scope::PoolLog;
use rtdb_lineage::birth_records::{
    RegionDestruction, family_root, lineage_of, record_region_destruction, replaced_regions,
};
use rtdb_keys::family_secrets::KeyHomeLineageSecrets;
use rtdb_reclaim::ImportWindow;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{
    error::{Anomaly, Kind, NotFoundKind, Result},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{
    RegionalOpening, RegionalSource, RegionalSourceCut, ScopedReader, SurvivingCertificateRequest,
    history::ReplacementRoot, installer::{ReleaseOrder, ReplacementBirth}, out_of_scope, recovery_unavailable,
    require_replacement, require_same_loss_view,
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

    async fn open_writer(&self, replacement: Uuid, source: rtdb_value::coord::TimedCut, root: [u8; 32], terms: BirthTerms) -> Result<rtdb_cell_registers::records::ServingScope>;

    /// Record, for a loss the family of `database` was imported from, that the lost Cell's storage is destroyed. Returns
    /// the statement that stands.
    async fn record_destroyed(&self, database: Uuid, statement: SignedDestroyedRegion) -> Result<RegionDestruction>;
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerCertificateRequest {
    pub source_cell: String,
    pub source_database: Uuid,
    pub manifest_digest: [u8; 32],
    pub replacement: Option<Uuid>,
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

/// Only the designated node opens the installed object. Control compares this observation to its register.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerCertificate {
    pub database: CertificateReadReport,
    pub checked_root: Option<[u8; 32]>,
}

/// One replacement's birth from one fenced source database. The source Cell's certificate is the one the fence names.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerBirthRequest {
    pub fence: WriterFence,
    pub source: Uuid,
    pub replacement: Uuid,
}

/// The facts a born replacement fixed, which Control records, re-establishes the founder from and admits under.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PartnerBirth {
    pub custody: rtdb_history::disposal::Custody,
    pub source: Uuid,
    pub replacement: Uuid,
    /// The source's logical version and system time at the certified cut.
    pub version: u64,
    pub time: Timestamp,
    pub committed_birth_digest: [u8; 32],
    /// The digest of the image binding the birth used, and the database certificate digest it binds.
    pub binding: [u8; 32],
    pub database_certificate_digest: [u8; 32],
    /// The source's tenant access as this Cell names it; `None` when the source served no tenant.
    pub access: Option<TenantAccess>,
    /// What the source's birth states, and so the replacement's.
    pub statement: BirthStatement,
    /// The seed of the salt under which both sign their audience.
    pub audience_seed: AudienceSeed,
    /// The inherited fork family's founder and the stale-work bound the checked image certified for it.
    pub founder: Uuid,
    pub founder_bound: PartnerFounder,
    /// The statements of destroyed regions that the checked image carries. They end no wait here before this Cell's Control
    /// signed them.
    pub destroyed: Vec<DestroyedRegion>,
}

/// [`FounderBound`] on the peer channel.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub enum PartnerFounder {
    Unregistered,
    Undeclared,
    Declared(u64),
}

impl From<FounderBound> for PartnerFounder {
    fn from(bound: FounderBound) -> Self {
        match bound {
            FounderBound::Unregistered => Self::Unregistered,
            FounderBound::Undeclared => Self::Undeclared,
            FounderBound::Declared(micros) => Self::Declared(micros),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum PartnerRequest {
    ReadCertificate(PartnerCertificateRequest),
    Bear(PartnerBirthRequest),
    OpenWriter { replacement: Uuid, source: rtdb_value::coord::TimedCut, root: [u8; 32], terms: BirthTerms },
    RecordDestroyed { database: Uuid, statement: SignedDestroyedRegion },
    /// Whether the id is spent.
    IsSpent { replacement: Uuid },
    GiveUp(ReleaseOrder),
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub enum PartnerAnswer {
    Certificate(PartnerCertificate),
    /// The certificate read was refused: unavailable, or with `integrity`, the evidence failed to check.
    CertificateRefused { integrity: bool, refusal: Anomaly },
    Born(PartnerBirth),
    Opened(rtdb_cell_registers::records::ServingScope),
    /// The statement that stands, which an earlier request may have recorded.
    Destroyed(RegionDestruction),
    Spent(bool),
    /// The replacement that the witness still names.
    GivenUp { names: Option<Uuid> },
}

fn check_replacement(birth: &ReplacementBirth<'_>) -> Result<()> {
    use partner_step::BirthCheck;
    let ReplacementBirth { source, lost, replacement, point, binding, image, lineage } = birth;
    let whole = partner_step::whole_source(
        source.as_u128(), image.database().as_u128(), replacement.as_u128(),
        u128::from_be_bytes(point.cut.basis.database_id()), point.filter.is_some(),
    );
    match partner_step::birth_check(
        whole, *binding == image.binding(binding.certificate_digest), point.cut == binding.cut,
        lineage.founder() == binding.lineage, lost.since().0, point.cut.system_time.0,
        image.birth().lineage_policy == ImageLineage::Immutable,
    ) {
        BirthCheck::Mismatch => Err(fault("A replacement birth disagrees with its checked image")),
        BirthCheck::Immutable => Err(Anomaly::from_code(
            rtdb_cell_registers::errors::IMMUTABLE_LINEAGE, "An immutable lineage is never succeeded from surviving history",
        )),
        BirthCheck::Admit => Ok(()),
    }
}

/// The storage plane of this Cell: roots the family at the replacement, wraps the inherited family key under this Cell's
/// key home and bears the replacement's catalog through the [`ReplacementRoot`]. Every step is idempotent.
pub struct ReplacementPlane {
    cell: CellName,
    units: Arc<UnitStore>,
    families: KeyHomeLineageSecrets,
    root: Arc<dyn ReplacementRoot>,
    clock: Arc<dyn KeeperClock>,
}

impl ReplacementPlane {
    /// `clock` is the keepers' clock that ends the imports of a family ([`Self::require_images`]).
    pub fn new(
        cell: CellName, units: Arc<UnitStore>, families: KeyHomeLineageSecrets, root: Arc<dyn ReplacementRoot>,
        clock: Arc<dyn KeeperClock>,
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
            custody: image.birth().custody,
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
        let round = Dated::read(self.clock.round()).await?;
        let (lower, upper) = (Timestamp(round.earliest_end_us()), Timestamp(round.latest_begin_us()));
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
    pub clock: Arc<dyn KeeperClock>,
    pub view: Arc<dyn CellRecoveryRead>,
    pub source: Arc<dyn RegionalSource>,
    pub plane: ReplacementPlane,
}

/// The keepers' clock of this node's own pool: each round is a fresh cell-clock round of the pool's keepers
/// (`rtdb_log::KeeperTime::scope_round` under the pool's own policy floor), as fork expiry takes it, needing no held
/// database.
pub struct PoolKeeperClock(PoolLog);

impl PoolKeeperClock {
    pub fn new(logs: PoolLog) -> Self { Self(logs) }
}

#[async_trait]
impl KeeperClock for PoolKeeperClock {
    async fn round(&self) -> Result<OnlineBounds> {
        let time = rtdb_log::KeeperTime::new(&self.0.database(Uuid::nil()));
        time.scope_round(time.policy_floor()).await
    }
}

/// Passive Object: the designated recovery node's end of [`PartnerNode`].
pub struct PartnerRecovery {
    active: Arc<RecoveryActivation>,
    cell: CellName,
    region: String,
    clock: Arc<dyn KeeperClock>,
    view: Arc<dyn CellRecoveryRead>,
    source: Arc<dyn RegionalSource>,
    plane: ReplacementPlane,
}

impl PartnerRecovery {
    pub fn new(ports: PartnerRecoveryPorts) -> Self {
        let PartnerRecoveryPorts { active, cell, region, clock, view, source, plane } = ports;
        Self { active, cell, region, clock, view, source, plane }
    }

    /// Answer one request from this Cell's Control.
    pub async fn answer(&self, request: PartnerRequest, node: &crate::agent::residency::NodeServing) -> Result<PartnerAnswer> {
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
                let recorded_at = Timestamp(self.clock.round().await?.latest_begin_us());
                self.plane.record_destroyed(database, statement, recorded_at).await.map(PartnerAnswer::Destroyed)
            }
            PartnerRequest::OpenWriter { replacement, source, root, terms } => {
                Self::open_writer(node, replacement, source, root, terms).await
            }
        }
    }

    async fn give_up(&self, node: &crate::agent::residency::NodeServing, order: ReleaseOrder) -> Result<PartnerAnswer> {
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

    async fn open_writer(
        node: &crate::agent::residency::NodeServing, replacement: Uuid,
        source: rtdb_value::coord::TimedCut, root: [u8; 32], terms: BirthTerms,
    ) -> Result<PartnerAnswer> {
        let expected = rtdb_history::lineage::ForkedBirth::imported(
            replacement.into(), source.basis.database, ForkPoint { cut: source, filter: None }, root, terms,
        )?;
        let log = node.seats().pool_log().database(replacement);
        let generation = log.cell_write_fence().filter(|fence| fence.region().is_some())
            .ok_or_else(|| recovery_unavailable("The recovery pool has no Cell writer enrollment"))?;
        generation.check(&log.db.cell).await.map_err(rtdb_log::log_error)?;
        let current = log.observe_head().await.map_err(rtdb_log::log_error)?;
        if let Some(birth) = current.birth(&log.db).map_err(rtdb_log::log_error)? {
            require_genesis(&birth, &log.db, expected)?;
        } else {
            require_initial(&current.head.value, &log.db, root)?;
        }
        let (verdict, hold) = node.wake(replacement.into(), crate::agent::residency::WakeKind::Demand).await?;
        let (crate::peer::Verdict::Accept { scope }, Some(hold)) = (verdict, hold) else {
            return Err(recovery_unavailable("The replacement writer did not open"));
        };
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let birth = observed.birth(&log.db).map_err(rtdb_log::log_error)?
            .ok_or_else(|| recovery_unavailable("The replacement has no committed genesis"))?;
        require_genesis(&birth, &log.db, expected)?;
        generation.check(&log.db.cell).await.map_err(rtdb_log::log_error)?;
        hold.require_active_writer(&scope, &observed).await?;
        Ok(PartnerAnswer::Opened(scope))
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
        admit_reader(grant, self.clock.round().await?)?;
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
        let lineage = opening.authority.inherited_lineage(&database.bucket, self.clock.round().await?).await?;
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
            point: ForkPoint { cut: logical, filter: None },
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

// A wake may have installed the first segment before publishing its singleton.
// It may finish that attempt, but cannot publish a route without the post-wake opening.
fn require_initial(head: &logkeeper_contract::Head, db: &rtdb_domain::placement::DbRef, root: [u8; 32]) -> Result<()> {
    let valid = match head {
        logkeeper_contract::Head::Sealed { cut, proof } => partner_step::parked(
            cut.opaque_root_digest == root, matches!(proof, logkeeper_contract::DurablePoint::Empty),
        ),
        logkeeper_contract::Head::Open { genesis, .. } => partner_step::initial_head(
            genesis.log_ref == rtdb_log::log_address::log_ref(db), genesis.base.0,
            matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty { opaque_root_digest } if opaque_root_digest == root),
        ),
        logkeeper_contract::Head::Ended { .. } => false,
    };
    if valid { return Ok(()); }
    Err(fault("The replacement has no matching parked root or initial segment"))
}

fn require_genesis(
    birth: &rtdb_log::sealed_frame::SealedBirth, db: &rtdb_domain::placement::DbRef, expected: rtdb_history::lineage::ForkedBirth,
) -> Result<()> {
    let genesis = &birth.witness.genesis;
    let coordinates = birth.frame.opening.header.coordinates()?;
    let fork = birth.forked(&rtdb_frame_evidence::frame_facts::AlignedFacts)?;
    let matches = partner_step::genesis_matches(
        genesis.log_ref == rtdb_log::log_address::log_ref(db),
        matches!(genesis.predecessor, logkeeper_contract::Predecessor::Empty { .. }), fork == Some(expected),
    );
    if !partner_step::opens_import(matches, expected.open_import(genesis.base.0, coordinates.place()).is_some()) {
        return Err(fault("The observed replacement genesis disagrees with the installed root"));
    }
    Ok(())
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}
