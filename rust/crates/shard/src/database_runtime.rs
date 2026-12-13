//! Shard decisions over an authenticated database opening.

use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
use rtdb_history::evidence::PlacedEvidence;
use rtdb_log::{log_error, restorable_floor::RestorableFloor};
use rtdb_value::{coord::{DatabaseId, Version}, error::Result};
use rtdb_writer::{
    Parked, Restored,
    turns::TurnAuthority,
    runtime::{
        AdmittedWrite, AnchoredReceipt, AppliedWrite, BaseCapabilities, CertifiedFork, CertifiedForkParent, FloorFrameRead, FollowedOwners, ForkComposition, ForkDeadlineOrigin, ForkDeadlineRequest,
        ForkImageRequest, ForkRequest, HomeReceipt, LifecyclePipeline,
        LiveForkCertificate, OwnerFeed, OwnerFeedLease, ReadPipeline, RegisteredForkFloor, RetainedForkCertificate, RuntimeBundle,
        RuntimeFactory, SeatedAccess, WritePipeline,
    },
};
use rtdb_tx::floor::FloorRaise;
use rtdb_value::timestamp::Timestamp;
use logkeeper_contract::Lsn;

mod birth_deadlines;
mod followed;
mod fork_certificate;
mod seated_reads;
pub(crate) use followed::OwnerHistory;
pub(crate) use seated_reads::SeatedHomeRead;

pub(crate) use birth_deadlines::require_placed_birth_layouts;

/// The installed route resolves the current Home on each reconnect.
pub trait OwnerFeedPorts: Send + Sync {
    fn port_of(&self, database: DatabaseId) -> Arc<dyn crate::ShardPort>;
}

#[derive(Default)]
pub struct ShardRuntimeFactory {
    owner_feeds: Option<Arc<dyn OwnerFeedPorts>>,
}

impl ShardRuntimeFactory {
    pub fn with_owner_feeds(ports: Arc<dyn OwnerFeedPorts>) -> Self {
        Self { owner_feeds: Some(ports) }
    }
}

impl RuntimeFactory for ShardRuntimeFactory {
    fn codecs(&self) -> Option<&'static dyn rtdb_writer::runtime::RuntimeCodecs> {
        Some(&crate::multi::ShardRuntimeCodecs)
    }

    fn family_hold(&self) -> Option<&'static dyn rtdb_writer::runtime::FamilyHold> {
        Some(&crate::multi::family_hold::PlacedFamilyHold)
    }

    fn retained_forks(&self) -> Option<&'static dyn rtdb_writer::runtime::RetainedForks> { Some(&RetainedForks) }

    fn open(&self, base: BaseCapabilities) -> Result<RuntimeBundle> {
        base.require_placed_opening()?;
        let database = DatabaseId(base.opening().database());
        let seated = base.seated_access();
        let mut bundle = base.open();
        bundle.write = Arc::new(ShardWrite { base: bundle.write, seated: seated.clone() });
        let feed = match self.owner_feeds.as_ref() {
            Some(ports) => OwnerFeedRoute::Addressed(AddressedOwnerFeed {
                base: bundle.read.clone(), database, ports: ports.clone(), port: OnceLock::new(),
            }),
            None => OwnerFeedRoute::Seated(seated.clone()),
        };
        bundle.read = Arc::new(PlacedRead { base: bundle.read, feed, seated: seated.clone() });
        bundle.lifecycle = Arc::new(ShardLifecycle { base: bundle.lifecycle, read: bundle.read.clone(), database, seated });
        Ok(bundle)
    }
}

struct ShardWrite {
    base: Arc<dyn WritePipeline>,
    seated: SeatedAccess,
}

#[async_trait]
impl WritePipeline for ShardWrite {
    async fn submit(&self, write: AdmittedWrite) -> Result<AppliedWrite> { self.base.submit(write).await }

    async fn receipt(&self, key: &[u8]) -> Result<Option<rtdb_tx::transact::Receipt>> { self.base.receipt(key).await }

    async fn anchored_receipt(&self, query: AnchoredReceipt<'_>) -> Result<Option<rtdb_tx::transact::Receipt>> {
        let (capture, home): (_, HomeReceipt<'_>) = match self.seated.capture() {
            Some(capture) => (capture, Box::pin(self.base.anchored_receipt(query))),
            None => {
                let aligned = self.base.anchored_receipt(query).await;
                let Some(capture) = self.seated.capture() else { return aligned; };
                (capture, Box::pin(async move { aligned }))
            }
        };
        let receipt = capture.reader().anchored_receipt(query, home).await;
        if capture.is_current() { receipt } else { Err(seat_withdrawn()) }
    }

    fn progress(&self) -> rtdb_log::AppliedWatch { self.base.progress() }

    async fn turns(&self) -> Result<Arc<dyn TurnAuthority>> {
        if let Some(home) = self.seated.turns() {
            return Ok(home);
        }
        let aligned = self.base.turns().await?;
        Ok(self.seated.turns().unwrap_or(aligned))
    }
}

struct PlacedRead {
    base: Arc<dyn ReadPipeline>,
    feed: OwnerFeedRoute,
    seated: SeatedAccess,
}

#[async_trait]
impl FloorFrameRead for PlacedRead {
    async fn floor_frame(
        &self, log: &rtdb_log::DatabaseLog, head: &rtdb_log::scoped_head::HeadObservation,
        archive: Option<&rtdb_unit_store::seal_archive::Archive<'_>>, version: Version,
    ) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.base.floor_frame(log, head, archive, version).await
    }
}

#[async_trait]
impl ReadPipeline for PlacedRead {
    fn feed_placement(
        &self, head: &rtdb_fold_persisted::history::DbHead, after: Version,
    ) -> rtdb_writer::runtime::FeedPlacement {
        rtdb_writer::runtime::FeedPlacement {
            first: crate::placed_from(head),
            next_boundary: crate::feed_boundary(head, after),
        }
    }

    async fn applied_head(&self) -> Result<rtdb_fold_persisted::head::HeadState> {
        let capture = match self.seated.capture() {
            Some(capture) => capture,
            None => {
                let aligned = self.base.applied_head().await;
                let Some(capture) = self.seated.capture() else { return aligned; };
                capture
            }
        };
        let head = capture.reader().applied_head();
        if capture.is_current() { head } else { Err(seat_withdrawn()) }
    }

    async fn followed_owners(&self) -> Result<Option<FollowedOwners>> {
        let Some(stream) = self.base.followed_stream().await? else { return Ok(None); };
        let owners = followed::owners(stream).await?;
        self.base.applied_head().await?;
        Ok(owners)
    }

    fn owner_feed(&self) -> Option<&dyn OwnerFeed> {
        match &self.feed {
            OwnerFeedRoute::Addressed(_) => Some(&self.feed),
            OwnerFeedRoute::Seated(seat) => seat.capture().map(|_| &self.feed as &dyn OwnerFeed),
        }
    }
}

enum OwnerFeedRoute {
    Addressed(AddressedOwnerFeed),
    Seated(SeatedAccess),
}

fn seat_withdrawn() -> rtdb_value::error::Anomaly {
    use rtdb_value::error::{Anomaly, ConflictKind, Kind};
    Anomaly::from_code(Kind::Conflict(ConflictKind::GenerationEnded).code(), "The selected runtime's seat ended")
}

#[async_trait]
impl OwnerFeed for OwnerFeedRoute {
    async fn register(&self) -> Result<Box<dyn OwnerFeedLease>> {
        match self {
            Self::Addressed(feed) => feed.register().await,
            Self::Seated(seat) => {
                let capture = seat.capture().ok_or_else(seat_withdrawn)?;
                let lease = capture.reader().register().await?;
                capture.is_current().then_some(lease).ok_or_else(seat_withdrawn)
            }
        }
    }

    async fn request_mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> {
        match self {
            Self::Addressed(feed) => feed.request_mark(through, principal).await,
            Self::Seated(seat) => {
                let capture = seat.capture().ok_or_else(seat_withdrawn)?;
                let marked = capture.reader().request_mark(through, principal).await?;
                capture.is_current().then_some(marked).ok_or_else(seat_withdrawn)
            }
        }
    }
}

struct AddressedOwnerFeed {
    base: Arc<dyn ReadPipeline>,
    database: DatabaseId,
    ports: Arc<dyn OwnerFeedPorts>,
    port: OnceLock<Arc<dyn crate::ShardPort>>,
}

impl AddressedOwnerFeed {
    fn port(&self) -> &Arc<dyn crate::ShardPort> {
        self.port.get_or_init(|| self.ports.port_of(self.database))
    }
}

impl OwnerFeedLease for crate::HomeRegistration {}

#[async_trait]
impl OwnerFeed for AddressedOwnerFeed {
    async fn register(&self) -> Result<Box<dyn OwnerFeedLease>> {
        self.base.applied_head().await?;
        let lease = crate::HomeRegistration::open(self.port().clone()).await?;
        self.base.applied_head().await?;
        Ok(Box::new(lease))
    }

    async fn request_mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> {
        self.base.applied_head().await?;
        let marked = self.port().mark(through, principal).await?;
        self.base.applied_head().await?;
        Ok(marked)
    }
}

pub(crate) struct RetainedForks;

#[async_trait]
impl rtdb_writer::runtime::RetainedForks for RetainedForks {
    fn places_owners(&self, head: &rtdb_fold_persisted::head::HeadState) -> bool {
        use crate::HeadPlacement as _;
        use rtdb_format::log_record::shard::ShardId;

        let placement = head.meta.shard_placement();
        placement.shards().any(|shard| shard != ShardId::HOME && !placement.ranges_of(shard).is_empty())
            || !head.catalog().shard_roots().is_empty()
    }

    fn referenced_owners(&self, head: &rtdb_fold_persisted::head::HeadState) -> Vec<uuid::Uuid> {
        use crate::HeadPlacement as _;

        let owners = head.meta.shard_placement().owner_databases();
        owners.current.into_iter().chain(owners.retired).collect()
    }

    async fn listed_cut(&self, source: rtdb_writer::runtime::RetainedForkSource<'_>) -> Result<rtdb_value::coord::TimedCut> {
        crate::multi::fork::listed_cut(source.head, source.root, source.from, source.buffers).await
    }

    async fn compose_listed(
        &self, source: rtdb_writer::runtime::RetainedForkSource<'_>, child: uuid::Uuid, limits: rtdb_fold_persisted::meta::HeadLimits,
    ) -> Result<rtdb_writer::ComposedChild> {
        crate::multi::fork::compose_listed(source.head, child, source.from, source.root, source.buffers, limits).await
    }

    async fn admit_layouts(
        &self, storage: rtdb_writer::runtime::BirthLayoutStorage<'_>, composed: &rtdb_writer::ComposedChild,
        filter: Option<&rtdb_history::fork_filter::ForkFilter>,
    ) -> Result<()> {
        require_placed_birth_layouts(storage, composed, filter).await
    }
}

struct ShardLifecycle {
    base: Arc<dyn LifecyclePipeline>,
    read: Arc<dyn ReadPipeline>,
    database: DatabaseId,
    seated: SeatedAccess,
}

impl ShardLifecycle {
    async fn certified_fork(&self, request: CertifiedFork<'_>) -> Result<rtdb_fold_persisted::durable_roots::ColdImage> {
        use rtdb_fold_persisted::persisted::history::ForkFrom;
        use rtdb_value::coord::TimedCut;

        let CertifiedFork { storage, log, parent, child, proof, time, window, filter, staging } = request;
        let basis = proof.basis();
        if self.database.0 != basis.database_id() || self.database.0 != *log.database().as_bytes() {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_log::errors::LOG_SCOPE,
                "The certified fork belongs to another database"));
        }
        let cut = basis.version();
        let wanted = crate::certified_cut(proof.certificate())?;
        let current = match parent {
            CertifiedForkParent::Live => match self.live_fork_certificate(cut).await? {
                LiveForkCertificate::Checked(evidence) => evidence,
                LiveForkCertificate::InspectRetained => return Err(seat_withdrawn()),
            },
            CertifiedForkParent::Retained { .. } => self.retained_fork_certificate(RetainedForkCertificate { storage, log, cut }).await?,
        };
        let current = current.as_ref().map(crate::certified_cut).transpose()?;
        if wanted.0 != cut || current != Some(wanted) {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
                "The parent's current incarnation cannot certify the requested fork version"));
        }

        let exact = TimedCut { basis, system_time: time };
        let image = match parent {
            CertifiedForkParent::Live => ForkImageRequest::Checked { child, cut: exact, window, filter, staging },
            CertifiedForkParent::Retained { birth_time } => {
                let buffers = storage.buffers();
                let retained = RegisteredRetainedRoot::newest_published(buffers.object_store().as_ref(), self.database.uuid())
                    .await?.ok_or_else(|| rtdb_value::error::Anomaly::from_code(
                        rtdb_fold_persisted::errors::BASIS_RETIRED, "The certified fork has no retained parent root",
                    ))?;
                let head = self.read.applied_head().await?;
                let resolved = crate::multi::fork::listed_cut(&head, retained, ForkFrom::Position(basis.position()), &buffers).await?;
                if resolved != exact {
                    return Err(rtdb_value::error::Anomaly::from_code(rtdb_fold_persisted::errors::FORK_POSITION,
                        "The retained cut has another version or system time"));
                }
                let from = ForkFrom::Exact { position: basis.position(), time };
                let selection = filter.map(|filter| (filter, exact));
                ForkImageRequest::Cold { child, from, window, selection, staging, birth_time }
            }
        };
        self.fork_image(image).await
    }
}

#[async_trait]
impl LifecyclePipeline for ShardLifecycle {
    async fn flush(&self) -> Result<Option<Lsn>> { self.base.flush().await }

    async fn park(&self) -> Result<Parked> { self.base.park().await }

    async fn raise_floor(&self, requested: Version) -> Result<FloorRaise> { self.base.raise_floor(requested).await }

    async fn restore(&self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.base.restore(time, keep_undone).await
    }

    async fn fork(&self, request: ForkRequest<'_>) -> Result<ForkComposition> {
        let (log, observed, archive, version) = match request {
            ForkRequest::Certified(request) => {
                if crate::placed_from(&self.read.applied_head().await?.meta).is_none() {
                    return self.base.fork(ForkRequest::Certified(request)).await;
                }
                return self.certified_fork(request).await.map(ForkComposition::Image);
            }
            ForkRequest::Position { log, observed, archive, version } => (log, observed, archive, version),
        };
        let Some(mark) = observed.placement_mark() else {
            return self.base.fork(ForkRequest::Position { log, observed, archive, version }).await;
        };
        let placed_from = crate::mark_placed_from(&mark, log.db.db.0.to_be_bytes())?;
        if placed_from <= version {
            return Ok(ForkComposition::RequiresCertificate);
        }
        crate::placed_fork_cut_lsn(log, observed, version, archive).await.map(ForkComposition::LogPosition)
    }

    async fn check_registered_fork_floor(&self, request: RegisteredForkFloor<'_>) -> Result<()> {
        if request.observed.placement_mark().is_none() {
            return self.base.check_registered_fork_floor(request).await;
        }
        let RegisteredForkFloor { log, observed, store, birth, version } = request;
        let fork = birth.fork();
        let source = RegisteredRetainedRoot::require(store, log.database(), Lsn(fork.at), fork.root).await?;
        let floor = RestorableFloor::from_head(&observed.head).map_err(log_error)?;
        source.check_fork_floor(store, version, Version(floor.position)).await
    }

    async fn fork_image(&self, request: ForkImageRequest) -> Result<rtdb_fold_persisted::durable_roots::ColdImage> {
        self.base.fork_image(request).await
    }

    async fn live_fork_certificate(&self, cut: Version) -> Result<LiveForkCertificate> {
        let Some(capture) = self.seated.capture() else { return self.base.live_fork_certificate(cut).await; };
        let evidence = capture.reader().fork_certificate(cut).await?;
        if !capture.is_current() {
            return Err(rtdb_value::error::Anomaly::from_code(crate::errors::CERTIFICATE_REQUIRED,
                "The fork's placed parent is no longer seated").with_context("cut", cut.0.into()));
        }
        Ok(LiveForkCertificate::Checked(evidence))
    }

    async fn retained_fork_certificate(&self, request: RetainedForkCertificate<'_>) -> Result<Option<PlacedEvidence>> {
        if self.database.0 != *request.log.database().as_bytes() {
            return Err(rtdb_value::error::Anomaly::from_code(rtdb_log::errors::LOG_SCOPE,
                "The retained certificate belongs to another database"));
        }
        fork_certificate::retained(self.read.applied_head().await?, request).await
    }

    async fn fork_deadlines(&self, request: ForkDeadlineRequest<'_>) -> Result<Option<rtdb_log::deadline::RowDeadlineRoots>> {
        if matches!(&request.origin, ForkDeadlineOrigin::Loss { .. })
            && !request.birth.fork().shared.as_ref().is_some_and(|shared| shared.owner == request.birth.database())
        {
            return self.base.fork_deadlines(request).await;
        }
        birth_deadlines::compose(self.read.applied_head().await?, request).await
    }
}
