//! Per-database pipelines and the base capabilities they compose.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::{Head, Lsn};
use rtdb_fold_persisted::{
    durable_roots::{ColdImage, ColdRoot, retained::RegisteredForkBirth},
    history::DbHead,
    persisted::history::ForkFrom,
};
use rtdb_history::{
    evidence::{CarriedVersionCut, PlacedEvidence}, fork_filter::ForkFilter, frame_header::FrameCoordinates,
};
use rtdb_log::{AppliedWatch, DatabaseLog, log_error, scoped_head::HeadObservation, sealed_frame::SealedFrame};
use rtdb_store::fork_upload::staging::WritingForkStaging;
use rtdb_tx::{floor::FloorRaise, transact::{FencePremises, GuardedWrite, Receipt, ReceiptMatch}};
use rtdb_typed::{
    erase::binding::DescendantBindingReader,
    reservation::Turn,
    submit::{Submit, SubmitGrant, SubmitSeal, SubmitWork},
};
use rtdb_unit_store::{seal_archive::Archive, unit_store::UnitStore};
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    id::Place,
    labels::{DecisionVisibility, LabelScope},
    timestamp::Timestamp,
};
use uuid::Uuid;

use crate::{Parked, Restored, WriterHandle, adapter_submit::SpeculativeSubmit, turns::TurnAuthority};

mod retained_fork;
pub use retained_fork::{BirthLayoutStorage, RetainedForks, RetainedForkSource};

mod hold;
pub use hold::FamilyHold;

mod order;
pub use order::{ExactStream, LifecycleStream, SeatedOrder, WriteStream};

mod codecs;
pub use codecs::{ContinuingAppender, RuntimeCodecs};

mod cursors;
pub use cursors::{CursorCover, CursorPinOrder, CursorRetention, HoldBound};

mod loss;
pub use loss::{ComposedSuccessor, LostHome, SuccessorOwner, SuccessorSources};

mod stream;
pub use stream::{SeatedPrefix, SeatedStream};

mod seated_access;
pub use seated_access::{HomeReceipt, SeatedRead, SeatedBinding, SeatedCapture, SeatedAccess};

mod followed;
pub use followed::{CertificateFrames, FollowedOwners, FollowedPrefix, FollowedServices, FollowedStream};

/// Selection evidence issued by a writer or reader after opening its checked prefix.
#[derive(Clone)]
pub struct AuthenticatedOpening {
    database: [u8; 16],
    admits_placed_family: bool,
}

impl AuthenticatedOpening {
    pub(crate) fn from_head(database: [u8; 16], head: &DbHead) -> Self {
        Self { database, admits_placed_family: head.placed() }
    }

    /// Captures the same authenticated prefix the replica publishes to its readers.
    pub fn followed(follower: &rtdb_tx::follower::Follower) -> Option<Self> {
        if follower.regressed().is_some() {
            return None;
        }
        let head = follower.head()?;
        Some(Self::from_head(*follower.db_log().database.as_bytes(), &head.meta))
    }

    pub fn database(&self) -> [u8; 16] { self.database }

    pub fn admits_placed_family(&self) -> bool { self.admits_placed_family }
}

/// The passive registry installed at composition.
#[derive(Clone, Default)]
pub struct DatabaseRuntimes {
    placed: Option<Arc<dyn RuntimeFactory>>,
}

impl DatabaseRuntimes {
    pub fn with_placed(factory: Arc<dyn RuntimeFactory>) -> Self {
        Self { placed: Some(factory) }
    }

    /// The catalog admission established by this opening includes inherited birth admissions.
    pub fn select(&self, opening: &AuthenticatedOpening) -> Option<Arc<dyn RuntimeFactory>> {
        opening.admits_placed_family().then(|| self.placed.clone()).flatten()
    }

    pub fn open(&self, base: BaseCapabilities) -> Result<RuntimeBundle> {
        match self.select(base.opening()) {
            Some(factory) => factory.open(base),
            None if base.opening().admits_placed_family() => Err(Anomaly::from_code(
                rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED,
                "This process has no runtime for the admitted catalog family",
            )),
            None => Ok(base.open()),
        }
    }
}

pub trait RuntimeFactory: Send + Sync {
    fn open(&self, base: BaseCapabilities) -> Result<RuntimeBundle>;
    fn codecs(&self) -> Option<&'static dyn RuntimeCodecs> { None }
    fn family_hold(&self) -> Option<&'static dyn FamilyHold> { None }
    fn retained_forks(&self) -> Option<&'static dyn RetainedForks> { None }
}

/// Identity of one installation. Captures retain it while they use any of the three pipelines.
#[derive(Clone, Default)]
pub struct InstallationGeneration(Arc<()>);

impl PartialEq for InstallationGeneration {
    fn eq(&self, other: &Self) -> bool { Arc::ptr_eq(&self.0, &other.0) }
}

impl Eq for InstallationGeneration {}

#[derive(Clone)]
pub struct RuntimeBundle {
    pub write: Arc<dyn WritePipeline>,
    pub lifecycle: Arc<dyn LifecyclePipeline>,
    pub read: Arc<dyn ReadPipeline>,
    pub generation: InstallationGeneration,
}

/// The current installation at one live attachment.
#[derive(Default)]
pub struct RuntimeSlot {
    installed: Option<(AuthenticatedOpening, RuntimeBundle)>,
}

impl RuntimeSlot {
    pub fn open(&mut self, runtimes: &DatabaseRuntimes, base: BaseCapabilities) -> Result<RuntimeBundle> {
        let opening = base.opening().clone();
        if let Some((current, bundle)) = &self.installed {
            if current.database() != opening.database() {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "An attachment cannot switch its database"));
            }
            if current.admits_placed_family() == opening.admits_placed_family() {
                if current.admits_placed_family() {
                    base.require_placed_opening()?;
                }
                return Ok(bundle.clone());
            }
            if current.admits_placed_family() {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_REGRESSED,
                    "The attached prefix lost its catalog runtime admission"));
            }
        }
        let bundle = runtimes.open(base)?;
        self.installed = Some((opening, bundle.clone()));
        Ok(bundle)
    }
}

/// A single stream on the existing ordered writer task. Opening a bundle starts no task.
pub struct BaseCapabilities {
    opening: AuthenticatedOpening,
    stream: Arc<WriterHandle>,
    reader: Option<Arc<dyn ReadPipeline>>,
    seated_open: Result<()>,
}

impl BaseCapabilities {
    pub async fn authenticated(stream: Arc<WriterHandle>) -> Result<Self> {
        let (opening, seated_open) = stream.authenticated_runtime_opening().await?;
        Ok(Self { opening, stream, reader: None, seated_open })
    }

    pub fn followed(
        opening: AuthenticatedOpening, stream: Arc<WriterHandle>, reader: Arc<dyn ReadPipeline>,
    ) -> Result<Self> {
        if opening.database() != stream.database_id() {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "The followed runtime belongs to another database"));
        }
        Ok(Self { opening, stream, reader: Some(reader), seated_open: Ok(()) })
    }

    pub fn opening(&self) -> &AuthenticatedOpening { &self.opening }

    pub fn require_placed_opening(&self) -> Result<()> { self.seated_open.clone() }

    pub fn seated_access(&self) -> SeatedAccess {
        if self.reader.is_some() {
            return SeatedAccess::default();
        }
        self.stream.seated_access.clone()
    }

    pub fn open(self) -> RuntimeBundle {
        let pipeline = Arc::new(BasePipeline(self.stream));
        RuntimeBundle {
            write: pipeline.clone(),
            lifecycle: pipeline.clone(),
            read: self.reader.unwrap_or(pipeline),
            generation: InstallationGeneration::default(),
        }
    }
}

pub enum AdmittedWrite {
    Local(GuardedWrite),
    Principal { write: GuardedWrite, visibility: DecisionVisibility, namespace: Option<[u8; 32]> },
    Scoped { write: GuardedWrite, labels: LabelScope, namespace: [u8; 32], visibility: DecisionVisibility },
    Granted { write: GuardedWrite, epoch: u64, expiry: Timestamp },
    Adapter(Box<AdmittedAdapterWrite>),
}

pub struct AdmittedAdapterWrite {
    pub epoch: u64,
    pub principal: [u8; 32],
    pub submit: Submit,
    pub seal: SubmitSeal,
    pub grant: Option<SubmitGrant>,
    pub visibility: DecisionVisibility,
    pub turn: Turn,
    pub work: Option<SubmitWork>,
    pub speculation: SpeculativeSubmit,
    pub fences: FencePremises,
    pub custody_edep: Option<u64>,
    pub descendant_reader: Option<Arc<dyn DescendantBindingReader>>,
}

pub struct AppliedWrite {
    pub receipt: Receipt,
    pub frame: Option<SealedFrame>,
}

#[derive(Clone, Copy)]
pub struct AnchoredReceipt<'a> {
    pub key: &'a [u8],
    pub namespace: Option<[u8; 32]>,
    pub anchor: Place,
    pub wanted: ReceiptMatch,
}

#[async_trait]
pub trait WritePipeline: Send + Sync {
    async fn submit(&self, write: AdmittedWrite) -> Result<AppliedWrite>;
    async fn receipt(&self, key: &[u8]) -> Result<Option<Receipt>>;
    async fn anchored_receipt(&self, query: AnchoredReceipt<'_>) -> Result<Option<Receipt>>;
    fn progress(&self) -> AppliedWatch;
    async fn turns(&self) -> Result<Arc<dyn TurnAuthority>>;
}

pub enum ForkRequest<'a> {
    Position {
        log: &'a DatabaseLog,
        observed: &'a HeadObservation,
        archive: &'a Archive<'a>,
        version: Version,
    },
    Certified(CertifiedFork<'a>),
}

pub struct CertifiedFork<'a> {
    pub storage: &'a crate::DatabaseOpener,
    pub log: DatabaseLog,
    pub parent: CertifiedForkParent,
    pub child: Uuid,
    pub proof: &'a CarriedVersionCut,
    pub time: Timestamp,
    pub window: Duration,
    pub filter: Option<ForkFilter>,
    pub staging: WritingForkStaging,
}

#[derive(Clone, Copy)]
pub enum CertifiedForkParent {
    Live,
    Retained { birth_time: Timestamp },
}

pub struct RegisteredForkFloor<'a> {
    pub log: &'a DatabaseLog,
    pub observed: &'a HeadObservation,
    pub store: &'a UnitStore,
    pub birth: &'a RegisteredForkBirth,
    pub version: Version,
}

pub enum ForkImageRequest {
    Cold {
        child: Uuid,
        from: ForkFrom,
        window: Duration,
        selection: Option<(ForkFilter, rtdb_value::coord::TimedCut)>,
        staging: WritingForkStaging,
        birth_time: Timestamp,
    },
    Checked {
        child: Uuid,
        cut: rtdb_value::coord::TimedCut,
        window: Duration,
        filter: Option<ForkFilter>,
        staging: WritingForkStaging,
    },
    Ordinary {
        child: Uuid,
        from: ForkFrom,
        window: Option<Duration>,
        window_cap: Duration,
        selection: Option<(ForkFilter, rtdb_value::coord::TimedCut)>,
        staging: Option<WritingForkStaging>,
    },
}

/// The cut selected by the birth, with the loss procedure's contemporaneous owner roots.
pub enum ForkDeadlineOrigin<'a> {
    Fork(rtdb_value::coord::TimedCut),
    Loss { lost: Uuid, successor: Option<&'a SuccessorSources> },
}

pub struct ForkDeadlineRequest<'a> {
    pub storage: &'a crate::DatabaseOpener,
    pub logs: &'a rtdb_log::PoolLog,
    pub pool: &'a rtdb_store::register::Pool,
    pub birth: &'a RegisteredForkBirth,
    pub origin: ForkDeadlineOrigin<'a>,
}

pub struct RetainedForkCertificate<'a> {
    pub storage: &'a crate::DatabaseOpener,
    pub log: DatabaseLog,
    pub cut: Version,
}

pub enum LiveForkCertificate {
    Checked(Option<PlacedEvidence>),
    InspectRetained,
}

pub enum ForkComposition {
    LogPosition(Lsn),
    RequiresCertificate,
    Image(ColdImage),
}

#[async_trait]
pub trait LifecyclePipeline: Send + Sync {
    async fn flush(&self) -> Result<Option<Lsn>>;
    async fn park(&self) -> Result<Parked>;
    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise>;
    async fn restore(&self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored>;
    async fn fork(&self, request: ForkRequest<'_>) -> Result<ForkComposition>;
    async fn check_registered_fork_floor(&self, request: RegisteredForkFloor<'_>) -> Result<()>;
    async fn fork_image(&self, request: ForkImageRequest) -> Result<ColdImage>;
    async fn live_fork_certificate(&self, cut: Version) -> Result<LiveForkCertificate>;
    async fn retained_fork_certificate(&self, request: RetainedForkCertificate<'_>) -> Result<Option<PlacedEvidence>>;
    /// Returns composed roots when multiple owner listings supply the birth.
    async fn fork_deadlines(&self, request: ForkDeadlineRequest<'_>) -> Result<Option<rtdb_log::deadline::RowDeadlineRoots>>;
}

#[async_trait]
pub trait FloorFrameRead: Send + Sync {
    async fn floor_frame(
        &self, log: &DatabaseLog, head: &HeadObservation, archive: Option<&Archive<'_>>, version: Version,
    ) -> Result<Option<SealedFrame>>;
}

/// The seal-only reader also serves evidence endpoints that open no database.
pub struct VerifiedFloorFrames;

#[async_trait]
impl FloorFrameRead for VerifiedFloorFrames {
    async fn floor_frame(
        &self, log: &DatabaseLog, head: &HeadObservation, archive: Option<&Archive<'_>>, version: Version,
    ) -> Result<Option<SealedFrame>> {
        search_floor_frame(log, head, archive, version).await
    }
}

/// Lifetime of a registered owner feed's backstop lease.
pub trait OwnerFeedLease: Send + Sync {}

#[async_trait]
pub trait OwnerFeed: Send + Sync {
    async fn register(&self) -> Result<Box<dyn OwnerFeedLease>>;
    async fn request_mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version>;
}

/// Placement boundaries of the captured head used to decide a feed window.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FeedPlacement {
    pub first: Option<Version>,
    pub next_boundary: Option<Version>,
}

#[async_trait]
pub trait ReadPipeline: FloorFrameRead {
    fn feed_placement(&self, _head: &DbHead, _after: Version) -> FeedPlacement { FeedPlacement::default() }

    async fn applied_head(&self) -> Result<rtdb_fold_persisted::head::HeadState>;

    async fn followed_stream(&self) -> Result<Option<FollowedStream>> { Ok(None) }

    async fn followed_owners(&self) -> Result<Option<FollowedOwners>> { Ok(None) }

    fn owner_feed(&self) -> Option<&dyn OwnerFeed> { None }
}

struct BasePipeline(Arc<WriterHandle>);

#[async_trait]
impl WritePipeline for BasePipeline {
    async fn submit(&self, write: AdmittedWrite) -> Result<AppliedWrite> {
        let receipt = match write {
            AdmittedWrite::Local(write) => self.0.transact(write).await?,
            AdmittedWrite::Principal { write, visibility, namespace } => {
                self.0.transact_admitted(write, visibility, namespace).await?
            }
            AdmittedWrite::Scoped { write, labels, namespace, visibility } => {
                self.0.transact_scoped(write, labels, namespace, visibility).await?
            }
            AdmittedWrite::Granted { write, epoch, expiry } => self.0.transact_at_epoch(write, epoch, expiry).await?,
            AdmittedWrite::Adapter(write) => {
                let AdmittedAdapterWrite {
                    epoch, principal, submit, seal, grant, visibility, turn, work, speculation, fences, custody_edep,
                    descendant_reader,
                } = *write;
                let (receipt, frame) = self.0.adapter_submit_with_fences(
                    epoch, principal, submit, seal, grant, visibility, turn, work, speculation, fences, custody_edep,
                    descendant_reader,
                ).await?;
                return Ok(AppliedWrite { receipt, frame });
            }
        };
        Ok(AppliedWrite { receipt, frame: None })
    }

    async fn receipt(&self, key: &[u8]) -> Result<Option<Receipt>> {
        match self.0.tx_status(key).await {
            Err(error) if error.code == rtdb_tx::errors::UNKNOWN_TRANSACTION => Ok(None),
            result => result.map(Some),
        }
    }

    async fn anchored_receipt(&self, query: AnchoredReceipt<'_>) -> Result<Option<Receipt>> {
        match self.0.base_anchored_receipt(query).await {
            Err(error) if error.code == rtdb_tx::errors::UNKNOWN_TRANSACTION => Ok(None),
            result => result.map(Some),
        }
    }

    fn progress(&self) -> AppliedWatch { self.0.watch_applied() }

    async fn turns(&self) -> Result<Arc<dyn TurnAuthority>> { self.0.base_turns().await }
}

#[async_trait]
impl LifecyclePipeline for BasePipeline {
    async fn flush(&self) -> Result<Option<Lsn>> { self.0.flush().await }

    async fn park(&self) -> Result<Parked> { self.0.park().await }

    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise> { self.0.raise_floor(requested.0).await }

    async fn restore(&self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.0.restore_to(time, keep_undone).await
    }

    async fn fork(&self, request: ForkRequest<'_>) -> Result<ForkComposition> {
        let ForkRequest::Position { log, observed, version, .. } = request else {
            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "An aligned runtime cannot compose a certified fork"));
        };
        let stream = aligned_fork_stream(log, &observed.head.value).await?;
        Ok(ForkComposition::LogPosition(stream.own_lsn(version)?))
    }

    async fn check_registered_fork_floor(&self, _: RegisteredForkFloor<'_>) -> Result<()> { Ok(()) }

    async fn fork_image(&self, request: ForkImageRequest) -> Result<ColdImage> {
        match request {
            ForkImageRequest::Cold { child, from, window, selection, staging, birth_time } => {
                let origin = self.0.cold_fork_point(child, from).await?.with_birth_time(birth_time);
                match selection {
                    Some((filter, cut)) => self.0.filtered_birth(child, &origin, window, &filter, cut, Some(staging)).await,
                    None => self.0.shared_birth(child, &origin, window, Some(staging)).await,
                }
            }
            ForkImageRequest::Checked { child, cut, window, filter, staging } => {
                self.0.fork_image_at_checked_cut(child, cut, window, filter, staging).await
            }
            ForkImageRequest::Ordinary { child, from, window, window_cap, selection, staging } => {
                self.0.fork_image(child, from, window, window_cap, selection, staging).await
            }
        }
    }

    async fn live_fork_certificate(&self, _: Version) -> Result<LiveForkCertificate> {
        Ok(LiveForkCertificate::InspectRetained)
    }

    async fn retained_fork_certificate(&self, _: RetainedForkCertificate<'_>) -> Result<Option<PlacedEvidence>> {
        Ok(None)
    }

    async fn fork_deadlines(&self, _: ForkDeadlineRequest<'_>) -> Result<Option<rtdb_log::deadline::RowDeadlineRoots>> {
        Ok(None)
    }
}

#[async_trait]
impl ReadPipeline for BasePipeline {
    async fn applied_head(&self) -> Result<rtdb_fold_persisted::head::HeadState> { self.0.applied_head().await }
}

#[async_trait]
impl FloorFrameRead for BasePipeline {
    async fn floor_frame(
        &self, log: &DatabaseLog, head: &HeadObservation, archive: Option<&Archive<'_>>, version: Version,
    ) -> Result<Option<SealedFrame>> {
        VerifiedFloorFrames.floor_frame(log, head, archive, version).await
    }
}

fn unreadable_stream() -> Anomaly {
    Anomaly::from_code(crate::errors::STREAM_COORDINATES, "The parent's stream map is unreadable; retry")
}

async fn aligned_fork_stream(log: &DatabaseLog, head: &Head) -> Result<FrameCoordinates> {
    let root = match head {
        Head::Cold(image) => Some(&image.root),
        Head::End { root, .. } => root.as_ref(),
        Head::Hot { .. } => None,
    };
    if let Some(root) = root {
        return match ColdRoot::decode(root)? {
            ColdRoot::Root(root) => FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier)
                .map_err(|_| unreadable_stream()),
            ColdRoot::Fork(_) | ColdRoot::Empty { .. } => Ok(FrameCoordinates::default()),
        };
    }
    let Some(segment) = head.segment() else { return Ok(FrameCoordinates::default()) };
    let newest = log.segments.query(&segment).await.map_err(log_error)?.commit;
    if newest < segment.genesis.base {
        return Ok(FrameCoordinates::default());
    }
    let page = log.segments.read(&segment, newest, 1).await.map_err(log_error)?;
    let (_, record) = page.records.first().filter(|(at, _)| *at == newest).ok_or_else(unreadable_stream)?;
    let batch = log.segments.plain_batch(&segment, newest).await.map_err(log_error)?;
    let proof = rtdb_log::segment_log::commitment::verify_opening(&segment, newest, record, &batch)?;
    let header = &proof.opening().header;
    if header.requires_extension() {
        return Err(Anomaly::from_code(rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED,
            "The aligned fork path cannot open an extension frame"));
    }
    header.coordinates()?.require_aligned()
}

/// Evidence-only clients can resolve a floor even when the protected suffix is unavailable.
/// The already installed fact registry interprets each seal-verified frame arm.
async fn search_floor_frame(
    log: &DatabaseLog, head: &HeadObservation, archive: Option<&Archive<'_>>, version: Version,
) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
    let value = &head.head.value;
    let mut through = value.recorded();
    if let Head::Hot { genesis, .. } = value {
        let segment = logkeeper_contract::SegmentRef::new(genesis.clone());
        if let Some(seal) = log.segments.latest_seal(&segment).await.map_err(log_error)? {
            through = seal.last;
        }
        if let Some(frame) = rtdb_log::sealed_frame::find_line_frame(log.database().into(), version, Lsn(1), through, log.facts(), |at| {
            live_frame(log, head, at)
        }).await? {
            return Ok(Some(frame));
        }
    }
    match archive {
        Some(archive) => Ok(archive.signed_floor(version, through, log.facts()).await?
            .filter(|frame| frame.witness.genesis.db.same_database(&log.db))),
        None => Ok(None),
    }
}

/// Read the seal at its physical position without deciding its version-line role.
pub async fn live_frame(
    log: &DatabaseLog, head: &HeadObservation, at: Lsn,
) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
    if let Some(segment) = log.segment_holding_from(&head.head.value, at).await.map_err(log_error)? {
        match log.frame_batch(&segment, at).await {
            Ok(batch) => return batch.take(at).map(Some),
            Err(error) if matches!(error.category(), rtdb_value::error::AnomalyCategory::NotFound | rtdb_value::error::AnomalyCategory::Unavailable) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_fold_persisted::{
        catalog::roots::base_inventory,
        history::ReservationSnapshot,
    };
    use rtdb_format::log_record::{Record, reservation::ReservationRecord};
    use rtdb_history::admission::SchemaAdmitted;
    use rtdb_value::schema::Schema;

    struct Installed;

    impl RuntimeFactory for Installed {
        fn open(&self, base: BaseCapabilities) -> Result<RuntimeBundle> { Ok(base.open()) }
    }

    #[test]
    fn only_a_placed_catalog_family_selects_the_runtime() {
        let runtimes = DatabaseRuntimes::with_placed(Arc::new(Installed));
        let database = [1; 16];
        let inventory = base_inventory();
        let head = DbHead::genesis(database);
        for (family, id) in [
            (ReservationSnapshot::NAME, ReservationSnapshot::ID),
            (ReservationRecord::NAME, ReservationRecord::ID),
            (Record::NAME, Record::ID),
        ] {
            let admitted = head.admit_schemas(SchemaAdmitted::from_single(family, id), &inventory).unwrap();
            assert!(runtimes.select(&AuthenticatedOpening::from_head(database, &admitted)).is_none(), "{family}");
        }
        let birth = rtdb_fold_persisted::history::test_head::admit_for_routing(&head).unwrap();
        assert!(runtimes.select(&AuthenticatedOpening::from_head(database, &birth)).is_some());
    }

    #[tokio::test]
    async fn an_attachment_keeps_its_generation_until_placed_admission_and_refuses_regression() {
        use crate::pipeline::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let stream = Arc::new(WriterHandle::new(cell.writer(DATABASE, 1).await));
        let aligned = stream.authenticated_runtime_opening().await.unwrap();
        assert!(!aligned.admits_placed_family());
        let placed_birth = rtdb_fold_persisted::history::test_head::admit_for_routing(&DbHead::genesis(aligned.database())).unwrap();
        let placed = AuthenticatedOpening::from_head(aligned.database(), &placed_birth);
        let runtimes = DatabaseRuntimes::with_placed(Arc::new(Installed));
        let mut slot = RuntimeSlot::default();
        let base = |opening| BaseCapabilities { opening, stream: stream.clone(), reader: None };

        let first = slot.open(&runtimes, base(aligned.clone())).unwrap();
        assert!(first.generation == slot.open(&runtimes, base(aligned.clone())).unwrap().generation);
        let promoted = slot.open(&runtimes, base(placed.clone())).unwrap();
        assert!(first.generation != promoted.generation);
        assert!(promoted.generation == slot.open(&runtimes, base(placed.clone())).unwrap().generation);
        let error = slot.open(&runtimes, base(aligned)).err().unwrap();
        assert_eq!(error.code, rtdb_log::errors::LOG_REGRESSED);
        assert!(promoted.generation == slot.open(&runtimes, base(placed)).unwrap().generation);
    }

    #[test]
    fn installation_generation_tracks_the_bundle_identity() {
        let opened = InstallationGeneration::default();
        assert!(opened == opened.clone());
        assert!(opened != InstallationGeneration::default());
    }
}
