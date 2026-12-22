//! Per-database pipelines and the base capabilities they compose.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::{Head, Lsn};
use rtdb_fold_persisted::{
    durable_roots::{ColdImage, ColdRoot, birth_object},
    history::{DbHead, evidence::live_frame},
    persisted::history::ForkFrom,
};
use rtdb_history::{
    fork_filter::ForkFilter, frame_header::FrameCoordinates,
};
use rtdb_log::{AppliedWatch, DatabaseLog, log_error, scoped_head::HeadObservation, sealed_frame::{SealedFrame, SignedHomeBoundary}};
use rtdb_store::fork_upload::staging::WritingForkStaging;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_tx::{floor::FloorRaise, transact::{FencePremises, GuardedWrite, Receipt}};
use rtdb_typed::{
    erase::binding::DescendantBindingReader,
    reservation::Turn,
    submit::{Submit, SubmitGrant, SubmitWork},
};
use rtdb_reclaim_ledger::seal_archive::Archive;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    labels::{DecisionVisibility, LabelScope},
    timestamp::Timestamp,
};
use uuid::Uuid;

use crate::{Parked, Restored, WriterHandle, turns::TurnAuthority};
use rtdb_tx::adapter::AdapterSubmitOptions;

pub use crate::pipeline::writer::AnchoredReceipt;

mod followed;
pub use followed::FollowedServices;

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

    fn require_home(&self) -> Result<()> {
        if self.admits_placed_family() {
            return Err(Anomaly::from_code(rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED,
                "This process has no runtime for the admitted catalog family"));
        }
        Ok(())
    }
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
    pub fn open(&mut self, base: BaseCapabilities) -> Result<RuntimeBundle> {
        base.opening.require_home()?;
        if let Some((current, bundle)) = &self.installed {
            if current.database() != base.opening.database() {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "An attachment cannot switch its database"));
            }
            return Ok(bundle.clone());
        }
        let opening = base.opening.clone();
        let bundle = base.into_bundle();
        self.installed = Some((opening, bundle.clone()));
        Ok(bundle)
    }
}

/// A single stream on the existing ordered writer task. Opening a bundle starts no task.
pub struct BaseCapabilities {
    opening: AuthenticatedOpening,
    stream: Arc<WriterHandle>,
    reader: Option<Arc<dyn ReadPipeline>>,
}

impl BaseCapabilities {
    pub async fn authenticated(stream: Arc<WriterHandle>) -> Result<Self> {
        let meta = stream.authenticated_head_meta().await?;
        let opening = AuthenticatedOpening::from_head(stream.database_id(), &meta);
        Ok(Self { opening, stream, reader: None })
    }

    pub fn followed(
        opening: AuthenticatedOpening, stream: Arc<WriterHandle>, reader: Arc<dyn ReadPipeline>,
    ) -> Result<Self> {
        if opening.database() != stream.database_id() {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_SCOPE, "The followed runtime belongs to another database"));
        }
        Ok(Self { opening, stream, reader: Some(reader) })
    }

    pub fn open(self) -> Result<RuntimeBundle> {
        self.opening.require_home()?;
        Ok(self.into_bundle())
    }

    fn into_bundle(self) -> RuntimeBundle {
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
    pub grant: Option<SubmitGrant>,
    pub visibility: DecisionVisibility,
    pub turn: Turn,
    pub work: Option<SubmitWork>,
    pub options: AdapterSubmitOptions,
    pub fences: FencePremises,
    pub custody_edep: Option<u64>,
    pub descendant_reader: Option<Arc<dyn DescendantBindingReader>>,
}

pub struct AppliedWrite {
    pub receipt: Receipt,
    pub frame: Option<SealedFrame>,
}

#[async_trait]
pub trait WritePipeline: Send + Sync {
    async fn submit(&self, write: AdmittedWrite) -> Result<AppliedWrite>;
    async fn receipt(&self, key: &rtdb_value::retry_identity::RetryIdentity) -> Result<Option<Receipt>>;
    async fn anchored_receipt(&self, query: AnchoredReceipt<'_>) -> Result<Option<Receipt>>;
    fn progress(&self) -> AppliedWatch;
    async fn turns(&self) -> Result<Arc<dyn TurnAuthority>>;
}

pub enum ForkRequest<'a> {
    Position {
        log: &'a DatabaseLog,
        observed: &'a HeadObservation,
        version: Version,
    },
    Certified,
}



pub enum ForkImageRequest {
    Cold {
        child: Uuid,
        from: ForkFrom,
        /// The window the child was asked to keep. `None` keeps its parent's.
        window: Option<Duration>,
        selection: Option<(ForkFilter, rtdb_value::coord::TimedCut)>,
        staging: WritingForkStaging,
        birth_time: Timestamp,
        witnessed_floor: Option<Timestamp>,
        terms: rtdb_history::lineage::BirthTerms,
    },
    Ordinary {
        child: Uuid,
        from: ForkFrom,
        window: Option<Duration>,
        selection: Option<(ForkFilter, rtdb_value::coord::TimedCut)>,
        staging: Option<WritingForkStaging>,
        terms: rtdb_history::lineage::BirthTerms,
    },
}

#[async_trait]
pub trait LifecyclePipeline: Send + Sync {
    async fn flush(&self) -> Result<Option<Lsn>>;
    async fn park(&self) -> Result<Parked>;
    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise>;
    async fn restore(&self, time: Timestamp) -> Result<Restored>;
    async fn fork(&self, request: ForkRequest<'_>) -> Result<Lsn>;
    async fn fork_image(&self, request: ForkImageRequest) -> Result<ColdImage>;
}

#[async_trait]
pub trait FloorFrameRead: Send + Sync {
    async fn floor_frame(
        &self, log: &DatabaseLog, head: &HeadObservation, archive: Option<&Archive<'_>>, version: Version,
    ) -> Result<Option<SignedHomeBoundary>>;
}

/// The seal-only reader also serves evidence endpoints that open no database.
pub struct VerifiedFloorFrames;

#[async_trait]
impl FloorFrameRead for VerifiedFloorFrames {
    async fn floor_frame(
        &self, log: &DatabaseLog, head: &HeadObservation, archive: Option<&Archive<'_>>, version: Version,
    ) -> Result<Option<SignedHomeBoundary>> {
        search_floor_frame(log, head, archive, version).await
    }
}

#[async_trait]
pub trait ReadPipeline: FloorFrameRead {
    async fn applied_frontier(&self) -> Result<rtdb_fold_persisted::AppliedFrontier>;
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
                    epoch, principal, submit, grant, visibility, turn, work, options, fences, custody_edep,
                    descendant_reader,
                } = *write;
                let (receipt, frame) = self.0.adapter_submit_with_fences(
                    epoch, principal, submit, grant, visibility, turn, work, options, fences, custody_edep,
                    None, descendant_reader,
                ).await?;
                return Ok(AppliedWrite { receipt, frame });
            }
        };
        Ok(AppliedWrite { receipt, frame: None })
    }

    async fn receipt(&self, key: &rtdb_value::retry_identity::RetryIdentity) -> Result<Option<Receipt>> {
        rtdb_tx::transact::optional_receipt(self.0.tx_status(key).await)
    }

    async fn anchored_receipt(&self, query: AnchoredReceipt<'_>) -> Result<Option<Receipt>> {
        rtdb_tx::transact::optional_receipt(self.0.base_anchored_receipt(query).await)
    }

    fn progress(&self) -> AppliedWatch { self.0.watch_applied() }

    async fn turns(&self) -> Result<Arc<dyn TurnAuthority>> { self.0.base_turns().await }
}

#[async_trait]
impl LifecyclePipeline for BasePipeline {
    async fn flush(&self) -> Result<Option<Lsn>> { self.0.flush().await }

    async fn park(&self) -> Result<Parked> { self.0.park().await }

    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise> { self.0.raise_floor(requested.0).await }

    async fn restore(&self, time: Timestamp) -> Result<Restored> {
        self.0.restore_to(time).await
    }

    async fn fork(&self, request: ForkRequest<'_>) -> Result<Lsn> {
        let ForkRequest::Position { log, observed, version, .. } = request else {
            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "An aligned runtime cannot compose a certified fork"));
        };
        let stream = aligned_fork_stream(log, observed, self.0.buffers().object_store()).await?;
        stream.own_lsn(version)
    }


    async fn fork_image(&self, request: ForkImageRequest) -> Result<ColdImage> {
        match request {
            ForkImageRequest::Cold { child, from, window, selection, staging, birth_time, witnessed_floor, terms } => {
                let mut origin = self.0.cold_fork_point(child, from).await?.with_birth_time(birth_time);
                if let Some(floor) = witnessed_floor {
                    origin = origin.with_witnessed_floor(floor);
                }
                let window = window.unwrap_or(origin.point.window);
                match selection {
                    Some((filter, cut)) => self.0.filtered_birth(child, &origin, window, &filter, cut, Some(staging), terms).await,
                    None => self.0.shared_birth(child, &origin, window, Some(staging), terms).await,
                }
            }
            ForkImageRequest::Ordinary { child, from, window, selection, staging, terms } => {
                self.0.fork_image(child, from, window, selection, staging, terms).await
            }
        }
    }



}

#[async_trait]
impl ReadPipeline for BasePipeline {
    async fn applied_frontier(&self) -> Result<rtdb_fold_persisted::AppliedFrontier> { self.0.applied_frontier().await }
}

#[async_trait]
impl FloorFrameRead for BasePipeline {
    async fn floor_frame(
        &self, log: &DatabaseLog, head: &HeadObservation, archive: Option<&Archive<'_>>, version: Version,
    ) -> Result<Option<SignedHomeBoundary>> {
        VerifiedFloorFrames.floor_frame(log, head, archive, version).await
    }
}

fn unreadable_stream() -> Anomaly {
    Anomaly::from_code(crate::errors::STREAM_COORDINATES, "The parent's stream map is unreadable; retry")
}

/// The line that a database on `root` goes on from.
fn root_line(root: ColdRoot) -> Result<FrameCoordinates> {
    match root {
        ColdRoot::Root(root) => FrameCoordinates::aligned_at(Lsn(root.root_publish.through.0), root.root_publish.frontier),
        // A regional replacement's stream is aligned at its certified cut from its birth.
        ColdRoot::Imported(imported) => FrameCoordinates::aligned_at(Lsn(0), imported.birth_version()),
        ColdRoot::Fork(fork) => fork.line(),
        ColdRoot::Empty { .. } => Ok(FrameCoordinates::default()),
    }.map_err(|_| unreadable_stream())
}

async fn aligned_fork_stream(log: &DatabaseLog, observed: &HeadObservation, store: &UnitStore) -> Result<FrameCoordinates> {
    let head = &observed.head.value;
    let root = match head {
        Head::Cold(image) => Some(&image.root),
        Head::End { root, .. } => root.as_ref(),
        Head::Hot { .. } => None,
    };
    if let Some(root) = root {
        return root_line(ColdRoot::decode(root)?);
    }
    let Some(segment) = head.segment() else { return Ok(FrameCoordinates::default()) };
    let newest = log.segments.query(&segment).await.map_err(log_error)?.commit;
    if newest < segment.genesis.base {
        // A writer that woke and committed nothing. The signed birth fixes the line of the database for good.
        if let Some(birth) = observed.birth(&log.db).map_err(log_error)? { return birth.version_line(log.facts()); }
        // The first writer of the database signs its birth with its first commit, and a Hot head names no root. The root
        // that the database was born on was stored before its head, and its kind says where the versions start.
        let born = birth_object(store, log.database()).await?.ok_or_else(unreadable_stream)?;
        return root_line(born.decode()?);
    }
    let page = log.segments.read(&segment, newest, 1).await.map_err(log_error)?;
    let proof = rtdb_log::segment_log::commitment::verify_opening(&segment, &page, newest, log.verifier.replication())?;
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
) -> Result<Option<SignedHomeBoundary>> {
    let value = &head.head.value;
    let mut through = value.recorded();
    if matches!(value, Head::Hot { .. }) {
        if let Some(seal) = log.latest_seal_from(head).await.map_err(log_error)? {
            through = seal.last;
        }
        if let Some(frame) = rtdb_log::sealed_frame::find_home_frame(log.database().into(), version, Lsn(1), through, log.facts(), |at| {
            live_frame(log, head, at)
        }).await? {
            return Ok(Some(frame));
        }
    }
    match archive {
        Some(archive) => Ok(archive.signed_floor(version, through, log.facts()).await?
            .filter(|boundary| boundary.frame().witness.genesis.db.same_database(&log.db))),
        None => Ok(None),
    }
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

    #[test]
    fn only_a_placed_catalog_family_is_refused_at_selection() {
        let database = [1; 16];
        let inventory = base_inventory();
        let head = DbHead::genesis(database);
        for (family, id) in [
            (ReservationSnapshot::NAME, ReservationSnapshot::ID),
            (ReservationRecord::NAME, ReservationRecord::ID),
            (Record::NAME, Record::ID),
        ] {
            let admitted = head.admit_schemas(SchemaAdmitted::from_single(family, id), &inventory).unwrap();
            assert!(AuthenticatedOpening::from_head(database, &admitted).require_home().is_ok(), "{family}");
        }
        let birth = rtdb_fold_persisted::history::test_admission::admit_retired_family(&head).unwrap();
        assert_eq!(AuthenticatedOpening::from_head(database, &birth).require_home().unwrap_err().code,
            rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
    }

    #[tokio::test]
    async fn a_base_installation_refuses_a_child_with_an_inherited_placed_catalog() {
        use crate::pipeline::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let stream = Arc::new(WriterHandle::new(cell.writer(DATABASE, 1).await));
        let admitted = rtdb_fold_persisted::history::test_admission::admit_retired_family(&DbHead::genesis(DATABASE.into_bytes())).unwrap();
        let opening = AuthenticatedOpening::from_head(DATABASE.into_bytes(), &admitted);
        let result = BaseCapabilities { opening, stream, reader: None }.open();
        assert_eq!(result.err().unwrap().code, rtdb_history::errors::FRAME_EXTENSION_UNSUPPORTED);
    }

    #[tokio::test]
    async fn a_certified_fork_is_refused_by_the_single_log_lifecycle() {
        use crate::pipeline::test_support::{Cell, DATABASE};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let stream = Arc::new(WriterHandle::new(cell.writer(DATABASE, 1).await));
        let base = BaseCapabilities::authenticated(stream).await.unwrap();
        let runtime = base.open().unwrap();

        let refused = runtime.lifecycle.fork(ForkRequest::Certified).await.err().unwrap();
        assert_eq!(refused.code, crate::errors::SHARD_UNSUPPORTED);
    }

    #[test]
    fn installation_generation_tracks_the_bundle_identity() {
        let opened = InstallationGeneration::default();
        assert!(opened == opened.clone());
        assert!(opened != InstallationGeneration::default());
    }
}
