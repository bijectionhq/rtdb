//! The writer's flush cut (bounded-writer-cutover §2.3).
//!
//! A cut appends `FlushCut` through the newest completed transaction, which seals the live index there, and uploads one L0 file per table written since its last flush while later writes go on committing.
//! It then appends one `Publish` per table, with which that table's rows leave the live index, writes the catalog pages, appends an `RootPublish` through the tip the `FlushCut` follows, and drops each rolled log segment the newest root's checkpoint covers (IDEAL §0.1).

use rtdb_value::coord::HOME_OWNER;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_unit_store::unit_store::UnitStore;
use futures::StreamExt;
use logkeeper_contract::{Head, Versioned};
use rtdb_log::{deadline::RowDeadlineRoots, no_writer, restorable_floor::{DeadlineTrim, RestorableFloor}};
use rtdb_row_deadlines::DeadlineStore;
use rtdb_store::register::Db;
use crate::retention::{RetentionSnapshot, floor_step::held_time};
use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, sync::Arc, time::Duration};

use rtdb_catalog::PublishRecord;
use rtdb_effects::plan::{Next, drive, lent};
use {rtdb_value::hash::Digest, rtdb_fold_core::digest::chain_link};
use self::commit_step::{Standing, TableStep, standing, table_step};
use self::derived_step::{PlanningRoot, keeps_judgement};
use self::root_basis::{
    Again, ChainStart, NewestImage, ParkCheck, ParkedHead, Policy, SealedTip, answers_for, certifies_cut, chain_start,
    completes_now, holds_object, park_check, projected, repeats, stays_in_force, still_stands,
};
use self::root_place::Placed;
use self::root_run::{Ask, Named, Refusal, RootRun, Told};
use self::root_step::{Certificate, certificate, holds_prefix, may_cut, owes_jobs, parks_as_it_is};
use self::drop_scope::{Boundary, JournalledDrop, JournalledKey, drop_end, drop_through, owed_outside, withheld};
use self::segment_sweep::{Below, Pass, Rest, Row, Span, describes, goes_on, rests_on};
use self::idle_root::{IdleRoot, NewestRoot, first_root_due, idle_root, leaves_tail, may_cut_catalog};
use rtdb_fold_persisted::catalog::{BoundedCatalog, BoundedCatalogDecision, PageCache};
use rtdb_catalog::CatalogEvent;
use rtdb_fold_persisted::head::HeadState;
use rtdb_catalog::Limits;
use rtdb_erase_ledger::masking_mark::decision::ToldThrough;
use rtdb_fold_persisted::live::{FrozenLive, coverage::{Cover, Covered}};
use rtdb_catalog::{Decision, PublicationRequest};
use rtdb_fold_persisted::history::{DbHead, settlement::Settlement};
use rtdb_maintenance::jobs::{JobReply, JobRequest, JobRoot, RetirementOwner};
use crate::flush_cut::{FlushPolicy, PublicationStores, flush_cut};
use rtdb_fold_persisted::catalog::roots::{rewrite_root, write_root};
use rtdb_blob::key::ObjectKey;
use rtdb_reclaim_ledger::collection::{CollectionRecords, ParkAdmission, ParkedObject, RegisteredRoot, Retirement, RetirementWrite, StagedRoot, TrimEvidence, TrimRefusal, WriterRoots, immediate_local_predecessor};
use rtdb_unit_store::publication::{UploadTag, ending::{self, EndMark}};
use rtdb_unit_store::unit_store::LineageStore;
use rtdb_unit_store::keyrings::PublicationKeys;
use logkeeper_contract::Lsn;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{StatsSeed, TableRef}, timestamp::Timestamp, coord::Version},
    rtdb_budget::memory::MemoryBudget, rtdb_value::object::ObjectRef, rtdb_catalog::publish::RootPublish,
};

use crate::due::{Disposition, DueSet};
use super::{AppendAuthority, WriterCore};
use rtdb_tx::replay::{BoundaryError, Committed, CutTip, FrameChain, PendingCut, RootPublished, SegmentOpening, SegmentStart};
use rtdb_fold_persisted::durable_roots::{RootRef, publication::{CertifiedRoot, Claim, FileRecords, InStore, PublishableNow, PublishedCheckpoint, Stored, claim_outlasts, put_root}};
use rtdb_log::segment_log::next;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod commit_step;
mod cut_root;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derived_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derived_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drain_run;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_scope;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod flush_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod idle_root;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod plan_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod root_basis;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_place;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_run;
mod root_size;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_sweep;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod turn_step;
pub use cut_root::CutRoot;

/// The window a root cut's `Collect` due item is rounded up to.

/// How many times a root is cut again because an erase entry naming a table it sketches landed while it was written.
pub const DROP_ATTEMPTS: usize = 4;

/// A root's object with what names it.
fn named(stored: Stored<RootPublish>, retires: bool) -> (Stored<RootPublish>, Named) {
    let root = Named { through: stored.named().through.0, root: stored.named().root, retires };
    (stored, root)
}

/// Maximum lifetime of a live-epoch writer upload claim before collection may reconcile it against
/// reachability and unrooted log-tail records without waiting for the writer epoch to end.
pub(crate) const WRITER_UPLOAD_LEASE: Duration = Duration::from_secs(15 * 60);

/// Remaining lease margin required before appending a `Publish` or `RootPublish` naming leased uploads,
/// preventing a late-completing writer from committing objects after collection could reclaim them.
pub(crate) const UPLOAD_COMMIT_MARGIN: Duration = Duration::from_secs(5 * 60);

/// The refusal of a derived publication whose uploads collection may soon take.
fn late_job() -> Anomaly {
    Anomaly::from_code(rtdb_maintenance::errors::JOB_LATE, "The claim on the uploads of a derived job ends too soon to publish it")
}

/// Whether every object of `added` has an upload claim of `root`'s writer epoch that ends no earlier than the end that the job
/// is held to. A job whose uploads have no end is held by its writer's epoch.
async fn claimed_to(store: &UnitStore, database: uuid::Uuid, root: &JobRoot, added: &[rtdb_value::object::ObjectName]) -> Result<bool> {
    use rtdb_unit_store::publication::claims::Claimant;

    if !flush_step::asks_claims(root.upload_expires, added.is_empty()) { return Ok(true); }
    let claims = CollectionRecords::new(store).claims(database).await?;
    for name in added {
        let key = ObjectKey::new(rtdb_value::object::published_object_key(*name)?)?;
        let held = claims.get(&key).is_some_and(|claims| claims.iter().any(|claim| matches!(
            claim.claimant, Claimant::WriterEpoch { epoch, expires, .. } if holds_object(epoch.0, expires, root.epoch, root.upload_expires))));
        if !held { return Ok(false); }
    }
    Ok(true)
}

/// What a root covers: a flush cut's `FlushCut`, with the fold metadata frozen there, or the head as it stands.
#[derive(Clone)]
pub(super) enum RootCut {
    Flush { through: Version, meta: Arc<DbHead> },
    Head,
}

/// Passive: when to cut and the bounded resources a cut runs in.
/// It holds no log state; the applied `RootPublish` positions live on `Committed`, where followers fold them too.
pub(crate) struct FlushCut {
    policy: FlushPolicy,
    l0_limit: u32,
    pub(super) flow: super::flow::Flow,
    memory: Arc<MemoryBudget>,
    /// The oldest erase-ledger state under which versions still outside a published root were written.
    pub(super) unrooted: Option<rtdb_fold_core::erasure::LedgerMark>,
    /// The next root names sketch pages that no erase job reached, since a `SketchesDropped` was appended or may have been.
    pub(super) sketches_dropped: bool,
    /// Holds each cut's upload until a test releases a permit.
    #[cfg(test)]
    pub(super) upload_gate: Option<Arc<tokio::sync::Semaphore>>,
    #[cfg(test)]
    pub(super) table_gate: Option<Arc<tokio::sync::Barrier>>,
    #[cfg(test)]
    pub(super) checkpoint_gate: Option<Arc<tokio::sync::Barrier>>,
    #[cfg(test)]
    pub(super) retention_gate: Option<Arc<tokio::sync::Barrier>>,
}

/// Why a cut runs: policy can wait for its thresholds, a park or a fork cannot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Trigger {
    Policy,
    Park,
}

/// A parked image with no live rows, named by an `RootPublish` that covers its predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Parked {
    /// The version the root covers.
    pub frontier: Version,
    /// The log position of the record the root covers.
    pub through: Lsn,
    pub root: ObjectRef,
    /// The log position of the root's `RootPublish`.
    pub publish_at: Lsn,
    /// What the control plane must schedule for the database while it is parked.
    pub due: DueSet,
}

impl FlushCut {
    pub(crate) fn new(limits: &Limits, max_age: Duration, memory: Arc<MemoryBudget>) -> Self {
        Self {
            flow: super::flow::Flow::default(),
            l0_limit: limits.l0_files_per_table,
            policy: FlushPolicy::for_budget(limits.unpublished_bytes, max_age), memory, unrooted: None, sketches_dropped: false,
            #[cfg(test)]
            upload_gate: None,
            #[cfg(test)]
            table_gate: None,
            #[cfg(test)]
            checkpoint_gate: None,
            #[cfg(test)]
            retention_gate: None,
        }
    }

    pub(crate) fn due(&self, head: &HeadState, now: Timestamp, trigger: Trigger) -> bool {
        let live = head.live();
        if !plan_step::has_live_work(live.last_writes().is_empty(), live.batch_times().is_empty()) {
            return false;
        }
        let oldest = live.batch_times().values().next()
            .map(|oldest| Duration::from_micros(flush_step::waited(now.0, oldest.0)));
        plan_step::flush_due_now(
            true,
            trigger == Trigger::Park,
            self.policy.due(live.live_batch_bytes(), oldest),
            self.bytes_due(head),
            rtdb_effects::buggify!("writer.flush.force_due_on_policy", 60_000),
        )
    }

    pub(super) fn bytes_due(&self, head: &HeadState) -> bool {
        let live = head.live();
        self.flow.bytes_due(self.policy.bytes, live.live_batch_bytes(), self.l0_limit, || {
            live.last_writes().keys().map(|table| head.catalog().l0_count(table)).max().unwrap_or(0)
        }) || (live.live_batch_bytes() > 0 && rtdb_effects::buggify!("writer.flush.force_bytes_due", 60_000))
    }

    pub(super) fn idle_delay(&self, head: &HeadState, now: Timestamp) -> Option<Duration> {
        let oldest = head.live().batch_times().values().next()?;
        let age = Duration::from_micros(flush_step::waited(now.0, oldest.0));
        Some(self.policy.max_age.saturating_sub(age))
    }

}

/// Immutable pages of one publication, before binding the reader and writer floors.
struct RootImage {
    catalog: BoundedCatalog,
    root: ObjectRef,
    fold: Digest,
}

impl RootImage {
    async fn write(
        catalog: &BoundedCatalog, since: &BoundedCatalog, through: Lsn, publication: &Publication, size: &root_size::RootSize,
    ) -> Result<Self> {
        let through = rtdb_value::coord::Lsn(through.0);
        let written = size.told(catalog, write_root(catalog, since, through, &publication.store).await)?;
        Self::written(written, through, publication).await
    }

    /// The image of a cut whose root is already `published`.
    async fn rewrite(catalog: &BoundedCatalog, since: &BoundedCatalog, published: &RootPublish, publication: &Publication) -> Result<Self> {
        let written = rewrite_root(catalog, since, published, &publication.store).await?.ok_or_else(changed_cut)?;
        Self::written(written, published.through, publication).await
    }

    async fn written(
        (root, catalog): (ObjectRef, BoundedCatalog), through: rtdb_value::coord::Lsn, publication: &Publication,
    ) -> Result<Self> {
        publication.keys.publish().await?;
        let fold = catalog.fold_digest(through)?;
        Ok(Self { catalog, root, fold })
    }

    async fn retirement(&self, since: &BoundedCatalog, previous: Option<ObjectRef>, through: u64, store: &UnitStore) -> Result<Retirement> {
        let changes = rtdb_fold_persisted::catalog::retirement::root_changes(
            since, &self.catalog, previous, &self.root, self.catalog.names(), store,
        ).await?;
        Ok(Retirement::from_keys(through, self.root.digest, changes.retired, changes.added)?.sealed_by(changes.seals))
    }

    /// `meta` is the fold metadata at the cut `covered` was decided for. Both must be of one database: a root of another
    /// one's coverage would claim versions that its own files do not hold. `told` is that database's too, at the cut or
    /// above it.
    fn publish(
        &self, covered: Covered, told: ToldThrough, through: Lsn, meta: &DbHead, chain: &FrameChain,
        reader_lease_floor: Timestamp, writer_history_floor: u64,
    ) -> Result<RootPublish> {
        if covered.database() != meta.head().basis.database {
            return Err(Anomaly::from_code(crate::errors::ROOT_COVERS_UNFLUSHED, "The coverage of a root belongs to another database"));
        }
        require_told_root(told, covered.database(), covered.through())?;
        let chain = root_chain(chain, through)?;
        Ok(RootPublish {
            frontier: Version(covered.through()), through: rtdb_value::coord::Lsn(through.0), root: self.root.digest,
            chain, fold: self.fold, t_through: meta.head().system_time, reader_lease_floor, writer_history_floor,
        })
    }
}

/// Refuses a root of `database` at `through` whose erases `told` does not answer for.
pub(super) fn require_told_root(told: ToldThrough, database: rtdb_value::coord::DatabaseId, through: u64) -> Result<()> {
    if !answers_for(told.database() == database, told.through(), through) {
        return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "The masking mark was read for another root"));
    }
    Ok(())
}

fn changed_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "An existing cut changed during publication")
}

/// The chain digest a root covering `through` names.
pub(super) fn root_chain(chain: &FrameChain, through: Lsn) -> Result<Digest> {
    chain.covering(through.0).ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH_CHAIN, "The frame chain stands at another position than its root"))
}

/// The immutable basis of a root. Later transactions may advance the live index
/// while the same cut, applied catalog and preceding root remain in force.
struct RootBasis {
    history: rtdb_reclaim_ledger::root_history::RootCheckpoint,
    /// No row or batch time was live at or below the cut. The files of a table never shrink, so this stays true.
    covered: Covered,
    /// The masking mark had reached every erase at or below the cut. The mark only rises, so this stays true.
    told: ToldThrough,
    through: Lsn,
    meta: Arc<DbHead>,
    catalog: Arc<BoundedCatalog>,
    previous: Option<(Lsn, ObjectRef)>,
    existing: Option<RootPublish>,
    erase: rtdb_fold_core::erasure::LedgerMark,
    /// The family erases the database was born owing and had not resolved at the cut. A resolution above the cut, as after
    /// a boundary cut that opened a segment, leaves them owed here.
    owed: Vec<rtdb_keys::family_head::recovery::image::AppliedClosure>,
}

impl RootBasis {
    fn frontier(&self) -> Version { Version(self.covered.through()) }

    fn publication(&self, image: &RootImage, chain: &FrameChain, reader: Timestamp, history: u64) -> Result<RootPublish> {
        let Some(existing) = &self.existing else {
            return image.publish(self.covered, self.told, self.through, &self.meta, chain, reader, history);
        };
        let again = Again {
            same_object: existing.root == image.root.digest,
            same_fold: existing.fold == image.fold,
            same_chain: existing.chain == root_chain(chain, self.through)?,
            same_time: existing.t_through == self.meta.head().system_time,
            same_frontier: existing.frontier == self.frontier(),
        };
        if !repeats(again) { return Err(changed_cut()); }
        Ok(existing.clone())
    }

    fn predecessor(state: &Committed) -> Option<(Lsn, ObjectRef)> {
        state.root_publishes.as_ref().map(|(_, newest)| (newest.at, newest.root))
    }

    fn pending_tip(&self, state: &Committed) -> Option<CutTip> {
        state.cut.as_ref()
            .filter(|cut| plan_step::pending_tip_matches(cut.through(), self.frontier().0, Arc::ptr_eq(&cut.meta, &self.meta)))
            .map(|cut| cut.tip)
    }

    fn matches(&self, state: &Committed) -> Result<bool> {
        Ok(still_stands(
            state.stream.own_lsn(self.frontier())?.0, self.through.0, Self::predecessor(state) == self.previous,
            Arc::ptr_eq(state.transactions.head().catalog(), &self.catalog),
        ))
    }
}

pub(super) struct Checkpoint {
    basis: RootBasis,
    catalogs: rtdb_fold_persisted::catalog::roots::Catalogs,
    since: Option<Arc<BoundedCatalog>>,
    database: uuid::Uuid,
    scan: ChainScan,
    publication: Publication,
    upload_expires: u64,
    store: Arc<UnitStore>,
    size: root_size::RootSize,
    #[cfg(test)]
    gate: Option<Arc<tokio::sync::Barrier>>,
}

pub(super) struct PreparedRoot {
    basis: RootBasis,
    image: RootImage,
    chain: FrameChain,
    retirement: Option<RetirementWrite>,
    upload_expires: u64,
}

/// The writer takes the keeper observation between groups so lane progress
/// cannot be newer than the applied prefix used to interpret it.
pub(super) struct RetentionPlan {
    pages: PreparedRoot,
    snapshot: RetentionSnapshot,
    pin: Option<Timestamp>,
    log: rtdb_log::segment_log::SegmentLog,
    observed: Versioned<Head>,
    /// [`WriterCore::loss_start`] when the plan was made. The root this plan prepares is not registered yet.
    loss_start: Option<Version>,
    tip: CutTip,
    consumed: rtdb_log::segment_log::ImageEnd,
    objects: Option<DeadlineStore>,
    memory: Arc<MemoryBudget>,
    clock: Arc<dyn bijection_effects::Monotonic>,
    #[cfg(test)]
    gate: Option<Arc<tokio::sync::Barrier>>,
}

pub(super) struct PreparedCut {
    pages: PreparedRoot,
    tip: CutTip,
    policy: PreparedPolicy,
    root: CertifiedRoot,
}

/// A floor and a trim, with all that they were judged under.
struct PreparedPolicy {
    snapshot: RetentionSnapshot,
    pin: Option<Timestamp>,
    segment: logkeeper_contract::SegmentId,
    slots: Option<logkeeper_contract::Digest32>,
    in_force: RestorableFloor,
    floor: RestorableFloor,
    trim: Option<DeadlineTrim>,
}

/// A certified root whose object is not written yet, with its pages.
struct Unplaced {
    root: CertifiedRoot,
    pages: PreparedRoot,
}

/// A root that the register holds, and whether files retire with it.
struct Registered {
    staged: StagedRoot,
    root: CertifiedRoot,
    retires: bool,
}

/// Which floor a root needs in force before it is published.
enum FloorRule<'a> {
    /// The one that was prepared with the cut, while its policy stands.
    Prepared(&'a PreparedPolicy),
    /// The one that `window` leaves at `through`.
    Window { through: Timestamp, window: Duration },
}

/// Carries out the steps of [`root_place`] for one root whose pages are claimed until `expires`.
struct PlacePort<'a> {
    read: FlushRead<'a>,
    epoch: AppendAuthority,
    expires: u64,
    floor: FloorRule<'a>,
}

type PlaceTold = root_place::Told<Registered, (Stored<RootPublish>, bool), Anomaly>;

impl PlacePort<'_> {
    async fn place_step(&self, ask: root_place::Ask<Box<Unplaced>, Registered>) -> Result<PlaceTold> {
        use root_place::{Ask, Told};
        Ok(match ask {
            Ask::Floor => Told::Floored(self.put_floor().await?),
            Ask::Lease => Told::Outlasts(self.read.has_upload_lease_margin(self.expires).await?),
            Ask::Register(unplaced) => {
                self.read.require_settled_root(self.epoch)?;
                let Unplaced { root, pages } = *unplaced;
                let (staged, retires) = self.read.register_pending(self.epoch, &root.root().root_publish, pages.retirement).await?;
                Told::Registered(Registered { staged, root, retires })
            }
            Ask::Put(Registered { staged, root, retires }) =>
                Told::Stored((put_root(&self.read.database.store, &staged, &root, self.expires).await?, retires)),
        })
    }

    async fn put_floor(&self) -> Result<bool> {
        match self.floor {
            FloorRule::Prepared(policy) => self.read.commit_retention(self.epoch, policy).await,
            FloorRule::Window { through, window } => {
                self.read.require_settled_root(self.epoch)?;
                self.read.advance_restorable_floor(self.epoch, through, window).await.map(|_| true)
            }
        }
    }

    /// Writes the object of `root`, whose pages are `pages`, in the order of [`root_place`]. Answers with it whether files
    /// retire with the root.
    async fn place(self, root: CertifiedRoot, pages: PreparedRoot) -> Result<Placed<Box<Unplaced>, (Stored<RootPublish>, bool)>> {
        let first = root_place::begin(Box::new(Unplaced { root, pages }));
        let Ok((end, _)) = drive(lent(first, self), |(ask, port)| async move {
            let told = port.place_step(ask).await.unwrap_or_else(root_place::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end.map_err(|refusal| match refusal {
            root_place::Refusal::Failed(error) => error,
            root_place::Refusal::Stray => Anomaly::from_code(crate::errors::FLUSH, "A step of the root's placing answered another one"),
        })
    }
}

pub(super) enum CutWork {
    Image(RootCut),
    Retention(Box<PreparedRoot>),
    Segments(Box<SegmentScan>),
}

/// A pass belongs to one opening. Retain only identities and immutable
/// envelope bounds across pages. A restart reconstructs these from the head.
pub(super) struct ResidualSweep {
    auth: rtdb_log::PreBarrierAuthorization,
    basis: rtdb_log::TrimBasis,
    epoch: rtdb_value::coord::WriterEpoch,
    register: Option<rtdb_reclaim_ledger::collection::RootRegister>,
}

/// Register before polling the arm. A failed or cancelled arm leaves a
/// discoverable hold and never returns permission to the deletion callback.
pub async fn register_segment_for_collection<T, F: std::future::Future<Output = Result<T>>>(
    records: &CollectionRecords<'_>, db: uuid::Uuid, id: logkeeper_contract::SegmentId,
    barrier: Lsn, limit: Lsn, arm: impl FnOnce(rtdb_reclaim_ledger::collection::RegisteredSegment) -> F,
) -> Result<T> {
    let registration = records.register_segment_lease(db, id, barrier, limit).await?;
    arm(registration).await
}

impl ResidualSweep {
    async fn advance(&mut self, database: &WriterCore) -> Result<bool> {
        use logkeeper_contract::SegmentId;
        use rtdb_reclaim_ledger::collection::{
            COLLECTION_FORMAT, KeySweepCursor, KeySweepScope, SweepStep, settles_before_barrier, sweep_step,
        };
        let records = CollectionRecords::new(database.store.as_ref());
        let seat = database.db_log.seat().ok_or_else(no_writer)?;
        let log = &seat.log;
        let db = log.database();
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        if !plan_step::sweep_seat_valid(seat.epoch == self.epoch, seat.segment().id == self.auth.head_segment(), seat.matches_observed(&observed))
        {
            seat.stand().mark_fenced();
            return Err(no_writer());
        }
        let drop_limit = self.basis.limit(database.drop_limit()?);
        let same_head_version = observed.head.version == self.auth.head_version();
        let same_drop_limit = self.auth.drop_limit() == drop_limit;
        let same_register = same_head_version && same_drop_limit && records.read_root_register(db).await? == self.register;
        // A changed scope ends this pass. An unreadable root in the same scope
        // is a failed observation and keeps its refusal.
        let checkpoint_verified = if same_register {
            self.basis.checkpoint().verify(log.verifier.as_ref(), database.options.parent_roots.as_ref())
                .await.map_err(|error| rtdb_log::log_error(error.into()))?;
            true
        } else {
            false
        };
        if !plan_step::sweep_scope_valid(same_head_version, same_drop_limit, same_register, checkpoint_verified) {
            return Ok(false);
        }
        let barrier = self.auth.barrier();
        let scope = KeySweepScope::LivePreBarrier {
            barrier: uuid::Uuid::from_u128(barrier.segment.0),
            head_segment: uuid::Uuid::from_u128(self.auth.head_segment().0),
            head_version: self.auth.head_version().0,
            writer_epoch: self.epoch.0,
            checkpoint_root: self.basis.checkpoint().root,
            checkpoint_through: self.basis.checkpoint().through.0,
            checkpoint_segment: uuid::Uuid::from_u128(self.basis.checkpoint().genesis().id().0),
            drop_limit: drop_limit.0,
            barrier_base: barrier.base.0,
            barrier_end: barrier.end.0,
        };
        let observed_cursor = records.key_sweep_cursor(db).await?;
        let tag = observed_cursor.as_ref().map(|(_, tag)| tag);
        let saved = observed_cursor.as_ref().map(|(entry, _)| entry).filter(|entry| entry.scope == scope);
        let after = saved.and_then(|entry| entry.after).map(|id| SegmentId(id.as_u128()));
        let mut attempted = after;
        let ledger = &records;
        let page = log.retire_pre_barrier_keys(
            &self.auth,
            |id| register_segment_for_collection(ledger, db, id, barrier.base, drop_limit, |registration| async move {
                let receipt = ledger.journal_listed(log, registration).await?;
                let reporter = database.options.due_reporter.as_ref().ok_or_else(|| {
                    Anomaly::from_code(crate::errors::FLUSH, "Segment retirement has no collection reporter")
                })?;
                reporter.arm_erase_collection(db).await?;
                Ok(receipt)
            }),
            &mut attempted, rtdb_log::MAX_KEY_DISCOVERY_PAGE, rtdb_log::MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS,
        ).await;
        let retired = match page {
            Err(error) if error.code == rtdb_log::errors::NO_WRITER => {
                seat.stand().mark_fenced();
                return Err(error);
            }
            Err(error) => return Err(records.failed_key_sweep(db, tag, scope, after, attempted, error).await),
            Ok(page) => page,
        };
        records.recover_segment_leases(log).await?;
        let step = sweep_step(
            saved.is_some_and(|entry| entry.saw_work), retired.reconciliation_complete, retired.next_after.is_some(),
            retired.more_remaining, attempted != after,
        );
        if let SweepStep::Save { saw_work, again } = step {
            records.save_key_sweep_cursor(db, tag, KeySweepCursor {
                format: COLLECTION_FORMAT, scope,
                after: retired.next_after.map(|id| uuid::Uuid::from_u128(id.0)),
                saw_work,
            }).await?;
            // Keep incremental reachability verification alive. At a dirty wrap give
            // journal recovery a turn before starting another discovery round.
            return Ok(again);
        }
        // Never reconstruct missing extents from key names. A subsequent
        // ordinary pass must establish the complete tile before dropping more.
        for (id, rec) in records.segment_retirements(db).await? {
            if settles_before_barrier(rec.state, rec.extent, barrier.base.0, drop_limit.0) {
                records.settle_pre_barrier_drop(log, SegmentId(id.as_u128()), rec.extent).await?;
            }
        }
        records.clear_key_sweep_cursor(db, tag).await?;
        Ok(false)
    }
}

/// Reconcile already journalled sends without authority to send any new drop.
pub(super) struct SegmentScan {
    continuing_sweep: bool,
    log: rtdb_log::DatabaseLog,
    store: Arc<UnitStore>,
    segment: logkeeper_contract::SegmentId,
    published: Option<(Lsn, ObjectRef)>,
    /// The newest root's `RootPublish`: the only root a drop rests on, once the register records it as published.
    covering: Option<RootPublish>,
}

pub(super) struct SegmentEvidence {
    segment: logkeeper_contract::SegmentId,
    published: Option<(Lsn, ObjectRef)>,
    coverage: Option<PublishedCheckpoint>,
    settled: Vec<logkeeper_contract::SegmentId>,
    resumed: Result<()>,
}

impl SegmentScan {
    /// A replay opening synthesizes a RootPublished at the cut itself.
    /// Only a journalled control applied above the cut can support an ordinary drop, and none over a batch time that no
    /// file holds: the segment is then the only place that time is.
    fn covering(state: &Committed) -> Option<RootPublish> {
        let newest = state.newest_root().filter(|newest| newest.releases_log())?;
        let publish = &newest.root_publish;
        (state.contains_root_publish(publish) && state.root_history.covers((publish.through.0, publish.root)))
            .then(|| publish.clone())
    }

    pub(super) async fn prepare(self) -> Result<SegmentEvidence> {
        // spec/reclamation.allium `DropRestsOnAPublishedRoot`.
        let coverage = match &self.covering {
            Some(publish) => PublishedCheckpoint::of(&self.store, self.log.database(), publish).await?,
            None => None,
        };
        let records = CollectionRecords::new(&self.store);
        let mut settled = Vec::new();
        let resumed = if self.continuing_sweep {
            Ok(())
        } else {
            records.settle_segment_drops(&self.log, |dropped| settled.extend_from_slice(dropped)).await
        };
        Ok(SegmentEvidence { segment: self.segment, published: self.published, coverage, settled, resumed })
    }
}

impl RetentionPlan {
    pub(super) async fn prepare(self) -> Result<PreparedCut> {
        let seat = self.log.seat().ok_or_else(no_writer)?;
        let Head::Hot { segment, .. } = &self.observed.value else { return Err(no_writer()) };
        let log = &seat.log;
        let head = self.snapshot.head();
        let basis = &self.pages.basis;
        let t_through = basis.meta.head().system_time;
        let window = basis.meta.readable_window();
        let in_force = RestorableFloor::from_head(&self.observed).map_err(rtdb_log::log_error)?;
        let index = self.objects.as_ref().map(|objects|
            rtdb_row_deadlines::RowDeadlineIndex::new(objects, &self.memory, log.db.cell.as_str(), Db(log.database()))
                .with_lineage(head.snapshot().lineage_keys()));
        let slots = log.retained_deadline_slots(&self.observed).await.map_err(rtdb_log::log_error)?;
        let after = self.held_after(index.as_ref(), slots).await?;
        let projecting = self.clock.now();
        let lane = self.snapshot.lane(self.snapshot.held_lane(after, t_through, window).await?).await?;
        let floor = self.snapshot.project(t_through, window, None, lane).await?;
        tracing::debug!(target: "rtdb::writer::commit",
            project_floor_us = self.clock.now().saturating_duration_since(projecting).as_micros() as u64);
        let mut history = head.catalog().fold().clone();
        history.fold_publish(t_through, window, None);
        // A pin admitted after the frozen cut cannot be read from its checkpoint image.
        let lane_time = lane.map(|(_, time)| time.unwrap_or(Timestamp::MIN));
        let reader = Timestamp(held_time(
            history.read_floor().0, lane_time.map(|time| time.0), self.pin.map(|pin| pin.0),
            head.meta.oldest_pin().map(|pin| pin.0),
        ));
        let publish = basis.publication(&self.pages.image, &self.pages.chain, reader, in_force.position)?;

        let trim = self.trimmed(index.as_ref(), log, &floor, &in_force).await?;
        let last_masking = Lsn(flush_step::masked_through(last_masking(&self.log).await?.0, basis.through.0));
        let root = RootRef { history: basis.history.clone(), root_publish: publish, through: basis.through, last_masking, depth: basis.meta.fork_depth(), owed: basis.owed.clone() };
        let root = certify_root(seat, Some(self.tip), self.consumed, root).await?;
        #[cfg(test)]
        if let Some(gate) = self.gate {
            gate.wait().await;
            gate.wait().await;
        }
        Ok(PreparedCut {
            pages: self.pages, tip: self.tip, root,
            policy: PreparedPolicy { snapshot: self.snapshot, pin: self.pin, segment: *segment, slots, in_force, floor, trim },
        })
    }

    /// The version after which the reactions of this database still hold its history.
    async fn held_after(
        &self, index: Option<&rtdb_row_deadlines::RowDeadlineIndex<'_>>, slots: Option<logkeeper_contract::Digest32>,
    ) -> Result<Option<Version>> {
        let head = self.snapshot.head();
        let searched = turn_step::reads_held_history(index.is_some(), slots.is_some(), head.meta.placed());
        let Some(index) = index.filter(|_| searched) else { return Ok(None) };
        let roots = RowDeadlineRoots { slots, fired: None };
        index.reaction_history_after(roots, head.cut().basis.version(), head.meta.floor_version()).await
    }

    /// The change that takes the reaction checkpoints below the retained cut out of the directory, if there are any.
    async fn trimmed(
        &self, index: Option<&rtdb_row_deadlines::RowDeadlineIndex<'_>>, log: &rtdb_log::DatabaseLog, floor: &RestorableFloor,
        in_force: &RestorableFloor,
    ) -> Result<Option<DeadlineTrim>> {
        let retained = Version(floor.position.max(in_force.position)).min(self.loss_start.unwrap_or(Version(0)));
        let Some(index) = index.filter(|_| plan_step::needs_deadline_trim(true, retained.0, false)) else { return Ok(None) };
        let annex = log.read_annex(&self.observed).await.map_err(rtdb_log::log_error)?;
        if !plan_step::needs_deadline_trim(true, retained.0, annex.has_pending_row_deadline_append()) { return Ok(None); }
        let from = annex.row_deadlines;
        let to = index.trim_reaction_cuts_below(from, retained).await?;
        Ok((from != to).then_some(DeadlineTrim { over: self.observed.version, to: to.slots }))
    }
}

impl Checkpoint {
    /// Writes immutable pages only. Retention and certification use the next observation.
    pub(super) async fn prepare(self) -> Result<PreparedRoot> {
        let basis = self.basis;
        let catalog = match &basis.existing {
            Some(_) => Arc::clone(&basis.catalog),
            None => Arc::new(self.catalogs.checkpoint(&basis.catalog, &basis.meta)?),
        };
        let since = self.since.unwrap_or_else(|| Arc::clone(
            rtdb_fold_persisted::catalog::roots::empty(self.database, &self.catalogs).catalog(),
        ));
        let chain = self.scan.read().await?;
        let image = match &basis.existing {
            Some(published) => RootImage::rewrite(&catalog, &since, published, &self.publication).await?,
            None => RootImage::write(&catalog, &since, basis.through, &self.publication, &self.size).await?,
        };
        #[cfg(test)]
        if let Some(gate) = self.gate {
            gate.wait().await;
            gate.wait().await;
        }
        let previous = basis.previous.map(|(_, root)| root);
        let retirement = image.retirement(&since, previous, basis.through.0, &self.store).await?.prepare(self.database)?;
        Ok(PreparedRoot { basis, image, chain, retirement, upload_expires: self.upload_expires })
    }
}

/// Passive: one publication's keyring, and the store that seals its objects under it, tagged with the writer's epoch.
pub struct Publication {
    pub keys: Arc<PublicationKeys>,
    pub store: Arc<UnitStore>,
}

/// Passive: where a writer's publications seal their objects: a new keyring of the database's fork family each.
#[derive(Clone)]
pub struct Publications {
    units: LineageStore,
    tag: UploadTag,
}

impl Publications {
    /// The publications of `units` sealed under `tag`.
    pub fn sealed(units: LineageStore, tag: UploadTag) -> Self { Self { units, tag } }

    /// The store the publications' objects lie in, which reads a published file through the seal its descriptor records.
    pub fn units(&self) -> &UnitStore { self.units.units() }

    /// A new publication, whose keyring is created at its first upload.
    pub fn publication(&self) -> Publication {
        let (keys, store) = self.units.publication(self.tag.clone());
        Publication { store, keys }
    }

    /// The terms this writer's uploads are claimed under, read from the tag that claims them.
    fn claim(&self) -> Result<Claim> {
        let rtdb_unit_store::publication::TagOrigin::Writer { epoch } = self.tag.origin() else { return Err(no_writer()) };
        Ok(Claim {
            database: rtdb_value::coord::DatabaseId::from_uuid(self.tag.database()),
            epoch, expires: self.tag.lease_expires(),
        })
    }

    /// A fresh tracked clone of this publication's upload tag, for scopes that hand off claims before returning.
    pub(crate) fn tracked_tag(&self) -> UploadTag {
        self.tag.fresh_tracked()
    }
}

/// Passive: the publications of one flush cut, one per table it publishes, kept so that each records its object names
/// before the cut's `Publish` records are appended.
struct CutPublications {
    publications: Publications,
    opened: std::sync::Mutex<Vec<Arc<PublicationKeys>>>,
}

impl PublicationStores for CutPublications {
    fn publication(&self, _table: &TableRef) -> Arc<UnitStore> {
        let Publication { keys, store } = self.publications.publication();
        self.opened.lock().unwrap_or_else(std::sync::PoisonError::into_inner).push(keys);
        store
    }
}

/// One flush cut's upload, taken from the head at its `FlushCut` and run off the writer: the frozen rows, the catalog
/// they publish against, the seed their meta blooms hash under, and the publications and memory the upload runs in.
pub(crate) struct CutUpload {
    /// The cut's tip: the version its root covers, the root's `frontier`.
    frontier: Version,
    /// Physical coverage required to discharge the tail claim.
    through: Lsn,
    /// The rows the cut froze; none for a boundary cut with no row to freeze.
    frozen: Option<FrozenLive>,
    catalog: Arc<BoundedCatalog>,
    allocations: Arc<rtdb_catalog::TableCatalog>,
    meta: Arc<DbHead>,
    erased: Arc<rtdb_fold_core::erasure::LineageErasures>,
    /// The ledgers that `erased` were read from. Each publication states them, for a writer that replays it.
    masked: rtdb_fold_core::erasure::LedgerMark,
    seed: StatsSeed,
    publications: Publications,
    memory: Arc<MemoryBudget>,
    /// Where the cut's objects are recorded unrooted, and the database they belong to.
    store: Arc<UnitStore>,
    database: uuid::Uuid,
    #[cfg(test)]
    gate: Option<Arc<tokio::sync::Semaphore>>,
}

/// The `Publish` records of the cut whose root covers the version `frontier`, each with the objects put for it, and the
/// keyrings those are sealed under.
pub(crate) struct UploadedCut {
    pub(super) frontier: u64,
    pub(super) publications: Vec<(PublishRecord, InStore)>,
    pub(super) keys: Vec<Arc<PublicationKeys>>,
    /// The terms the objects were put under.
    pub(super) claim: Claim,
}

impl CutUpload {
    pub(super) fn new(
        stream: FrameCoordinates, frontier: Version, frozen: Option<FrozenLive>, head: &HeadState, read: &rtdb_erase_ledger::erase_ledger::Reading,
        publications: Publications, memory: Arc<MemoryBudget>,
        store: Arc<UnitStore>, database: uuid::Uuid,
    ) -> Result<Self> {
        let through = stream.require_aligned()?.own_lsn(frontier)?;
        Ok(Self {
            frontier, through, frozen, catalog: Arc::clone(head.catalog()), seed: head.snapshot().stats_seed(),
            allocations: Arc::clone(head.snapshot().shared_table_catalog()),
            meta: Arc::clone(&head.meta), erased: Arc::clone(read.erasures()), masked: read.mark().clone(),
            publications, memory, store, database,
            #[cfg(test)]
            gate: None,
        })
    }

    /// Writes one L0 file per table with frozen rows, each sealed under a keyring of its own, and returns one `Publish`
    /// per table. Nothing is appended: the files are durable objects that only an applied `RootPublish` makes reachable.
    /// They are recorded unrooted at the cut, so that collection keeps them for a successor that publishes the cut.
    pub(crate) async fn upload(self) -> Result<UploadedCut> {
        #[cfg(test)]
        if let Some(gate) = &self.gate {
            gate.acquire().await.map_err(|_| Anomaly::from_code(crate::errors::FLUSH, "The test's upload gate closed"))?.forget();
        }
        let claim = self.publications.claim()?;
        let stores = CutPublications { publications: self.publications, opened: std::sync::Mutex::default() };
        let catalog = self.catalog.with_allocations_of(&self.allocations)?;
        let frozen = self.frozen.map(|rows| {
            rows.masking_erased(&self.meta.source_erasures(&self.erased), &self.memory)
        }).transpose()?;
        let publications = match frozen.filter(|frozen| !frozen.is_empty() || !frozen.batches().is_empty()) {
            None => Vec::new(),
            Some(frozen) => {
                let tx_through = frozen.hi().version()
                    .ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH, "A live batch precedes the log"))?;
                let records = flush_cut(self.database.into(), &frozen, tx_through, &catalog, &stores, &self.memory, self.seed).await?
                    .into_iter().map(|(record, objects)| Ok((record.planned_under(&self.masked.0)?, objects))).collect::<Result<Vec<_>>>()?;
                let keys = records.iter().map(|(record, _)| published_keys(record)).collect::<Result<Vec<_>>>()?.concat();
                CollectionRecords::new(self.store.as_ref()).claim_log_tail(self.database, self.through, &keys).await?;
                records
            }
        };
        Ok(UploadedCut {
            frontier: self.frontier.0,
            publications,
            keys: stores.opened.into_inner().unwrap_or_else(std::sync::PoisonError::into_inner),
            claim,
        })
    }
}

/// A replacement upload must use the masks captured after the writer saw these erases.
enum TableFiles {
    Original(UploadedCut),
    Remask { upload: Box<CutUpload>, absorbed: BTreeMap<u32, Version> },
}

struct TableBasis {
    cut: PendingCut,
    catalog: Arc<BoundedCatalog>,
    erase: rtdb_fold_core::erasure::LedgerMark,
}

pub(super) struct TablePlan {
    basis: TableBasis,
    files: TableFiles,
    #[cfg(test)]
    gate: Option<Arc<tokio::sync::Barrier>>,
}

pub(super) struct PreparedTables {
    basis: TableBasis,
    files: Stored<FileRecords>,
}

fn prepared_publication(entry: &rtdb_history::Entry) -> Result<CatalogEvent> {
    if entry.sections().len() == 1
        && let Some(section) = entry.decode_section::<rtdb_fold_persisted::sections::CatalogPublish>()?
    {
        return Ok(CatalogEvent::Publish(section.0));
    }
    Err(Anomaly::from_code(crate::errors::FLUSH, "A prepared table position must hold one publication"))
}

/// Each table can consume the last available page number. Fold the
/// actual sections on one private head, in physical order, before
/// reserving any positions. The final lease check follows these reads.
async fn preview_tables(state: &Committed, entries: &[rtdb_history::Entry]) -> Result<()> {
    let mut at = state.head;
    let mut candidate = state.transactions.head().clone();
    for entry in entries {
        at = next(at)?;
        let event = prepared_publication(entry)?;
        let resident = candidate.make_event_resident(&event).await?;
        candidate = resident.step_opening(state.stream.version(at)?, &event)?;
    }
    Ok(())
}

impl TablePlan {
    /// Finish immutable files and their keyrings in upload order. Only the actor can order the group.
    pub(super) async fn prepare(self) -> Result<PreparedTables> {
        let uploaded = match self.files {
            TableFiles::Original(uploaded) => uploaded,
            TableFiles::Remask { upload, absorbed } => {
                let reuploaded = upload.upload().await?;
                let publications = reuploaded.publications.into_iter()
                    .map(|(record, objects)| {
                        let record = match absorbed.get(&record.publication().table_oid) {
                            Some(&erase) => record.absorbing(erase)?,
                            None => record,
                        };
                        Ok((record, objects))
                    })
                    .collect::<Result<Vec<_>>>()?;
                UploadedCut { publications, ..reuploaded }
            }
        };
        #[cfg(test)]
        if let Some(gate) = self.gate {
            gate.wait().await;
            gate.wait().await;
        }
        for keys in uploaded.keys {
            keys.publish().await?;
        }
        let files = FileRecords::of(uploaded.publications)?.claimed(uploaded.claim);
        Ok(PreparedTables { basis: self.basis, files })
    }
}

pub(super) enum FlushStart {
    Resume,
    Fresh,
}

pub struct FlushWriter<'a> {
    database: &'a mut WriterCore,
}

impl WriterCore {
    /// Pages a boundary root that did not publish for `error`: the sealed segments below it, and their keys, stay until a
    /// later flush publishes it (retire-root Q5). The cut stays pending; nothing else changes.
    pub(super) fn boundary_root_pending(&self, error: &Anomaly) {
        // A failed apply withdraws the prefix before the flush reports its failure.
        let Some(cut) = self.seat.phase.prefix().and_then(|state| state.cut.as_ref()) else { return };
        if !matches!(cut.tip, CutTip::Boundary { .. }) {
            return;
        }
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::BOUNDARY_ROOT_PENDING_TOTAL, crate::errors::BOUNDARY_ROOT_PENDING.name,
            format!("A boundary root did not publish ({}); the flush loop retries it", error.code.name),
        ).with_database(self.options.database.to_string()));
        tracing::warn!(metric = crate::incidents::BOUNDARY_ROOT_PENDING_TOTAL, code = %error.code.name,
            database = %self.options.database, "A boundary root did not publish; the flush loop completes it");
    }

    /// Tells an operator, once for each root, that the last commit has a time that the keepers' time `now` can't explain. The
    /// history before that commit is kept for a window of the line that follows it, so a person has that long to cut there.
    fn tell_time_ahead(&self, now: rtdb_log::Witnessed) -> Result<()> {
        let cut = self.require_prefix()?.transactions.head().cut();
        if !now.is_far_behind(cut.system_time) { return Ok(()); }
        self.options.incidents.record(rtdb_observe::Incident::new(
            crate::incidents::COMMIT_TIME_AHEAD_TOTAL, crate::errors::COMMIT_TIME_AHEAD.name,
            format!("The commit at {} has the time {} us, and the keepers' time is at most {} us. Every later commit takes a later time still",
                cut.basis.position(), cut.system_time.0, now.upper().0),
        ).with_database(self.options.database.to_string()));
        tracing::warn!(metric = crate::incidents::COMMIT_TIME_AHEAD_TOTAL, database = %self.options.database,
            position = cut.basis.position(), commit_us = cut.system_time.0, keepers_us = now.upper().0,
            "The commit times of a database lie in the future; stop its writes and see the RTDB monitoring guide");
        Ok(())
    }

    /// Intake may use this as a hint only. The settled writer selects again before acting.
    pub(super) fn flush_start(&self, state: &Committed, trigger: Trigger) -> Option<FlushStart> {
        if state.cut.is_some() {
            return Some(FlushStart::Resume);
        }
        let now = Timestamp(self.options.wall.now().as_micros());
        self.flush_cut.due(state.transactions.head(), now, trigger).then_some(FlushStart::Fresh)
    }

    pub fn flush_writer(&mut self) -> FlushWriter<'_> {
        FlushWriter { database: self }
    }
}

pub struct FlushRead<'a> {
    database: &'a WriterCore,
}

impl WriterCore {
    pub fn flush_read(&self) -> FlushRead<'_> {
        FlushRead { database: self }
    }
}

const _: () = assert!(rtdb_fold_persisted::sections::BATCH_SEAL_BYTES == logkeeper_contract::BATCH_SEAL_BYTES);

/// A short-lived, immutable view of the committed prefix. No mutable writer state
/// is borrowed while the caller reads pages, verifies sections or encodes the entry.
pub(super) struct PublicationBasis {
    head: HeadState,
    epoch: AppendAuthority,
    through: Lsn,
    at: Version,
    horizon: Timestamp,
    owed: Option<u64>,
    ledger: rtdb_erase_ledger::erase_ledger::EraseLedger,
    store: Arc<UnitStore>,
    memory: Arc<MemoryBudget>,
}

impl FlushRead<'_> {
    pub(super) fn publication_basis(&self) -> Result<PublicationBasis> {
        let epoch = self.database.settled_prefix()?.authority;
        let state = self.database.require_prefix()?;
        Ok(PublicationBasis {
            head: state.transactions.head().clone(),
            epoch,
            through: state.head,
            at: state.stream.version(next(state.head)?)?,
            horizon: self.compaction_horizon()?,
            owed: state.transactions.owed_notice().map(|owed| owed.at().0),
            ledger: self.database.erase_ledger(),
            store: Arc::clone(&self.database.store),
            memory: Arc::clone(&self.database.options.memory),
        })
    }
}

/// A prepared verdict is valid only on the exact immutable inputs that produced it.
/// Weak identities leave the caller free to release the rest of the snapshot.
struct PublicationPredecessor {
    through: Lsn,
    at: Version,
    meta: std::sync::Weak<DbHead>,
    catalog: std::sync::Weak<BoundedCatalog>,
}

impl PublicationPredecessor {
    fn matches(&self, head: &HeadState, through: Lsn, at: Version) -> bool {
        self.through == through && self.at == at
            && self.meta.ptr_eq(&Arc::downgrade(&head.meta))
            && self.catalog.ptr_eq(&Arc::downgrade(head.catalog()))
    }
}

enum PublicationDependency {
    Catalog,
    OrderedSections,
}

impl PublicationDependency {
    fn of(record: &PublishRecord) -> Self {
        let ordered = plan_step::needs_ordered_sections(
            record.index_backfill().is_some(),
            record.retirements().iter().any(|retired| matches!(retired, rtdb_catalog::Retirement::File(_))),
            record.wire().outputs.iter().any(|file| file.index_objects().next().is_some()),
        );
        if ordered { Self::OrderedSections } else { Self::Catalog }
    }
}

/// The newest erase of a derived publication's table, and the position of the erase that was owed.
type EraseBasis = (Option<Version>, Option<u64>);

/// The submitter of a maintenance pass can prepare its own checkpoint after receiving the verdict.
#[derive(Clone, Copy)]
pub(super) enum CheckpointOwner {
    Writer,
    Submitter,
}

pub(super) struct PreparedPublication {
    checkpoint: CheckpointOwner,
    request: PublicationRequest,
    epoch: AppendAuthority,
    predecessor: PublicationPredecessor,
    dependency: PublicationDependency,
    horizon: Timestamp,
    decision: Result<Decision>,
    erase_basis: Option<EraseBasis>,
    pages: rtdb_fold_persisted::catalog::PublicationPages,
    rewrite: Option<rtdb_maintenance::CapRewrite>,
    keys: Vec<ObjectKey>,
    /// The record beside its objects, as this process found them. A refusal is the outcome only of a record that applies.
    files: Result<FileRecords>,
    planned: rtdb_fold_core::erasure::LedgerMark,
    upload_expires: u64,
}

impl PublicationBasis {
    pub(super) async fn prepare(
        self, request: PublicationRequest, buffers: &Arc<rtdb_unit_store::cache::BufferPool>,
    ) -> Result<PreparedPublication> {
        let erase_basis = self.erase_basis(request.record());
        let request = match erase_basis {
            Some((Some(erase), owed)) => {
                if let Some(position) = owed && !self.ledger.listed().await?.contains(&position) {
                    request
                } else {
                    request.witnessing_erase(erase)?
                }
            }
            _ => request,
        };
        let (record, planned) = request.clone().into_parts();
        let event = CatalogEvent::Publish(record.clone());
        let resident = self.head.make_event_resident(&event).await?;
        rtdb_tx::typed::derive::TypedProjections.check_section_publication(&resident, buffers, &record).await?;
        let dependency = PublicationDependency::of(&record);
        let predecessor = PublicationPredecessor {
            through: self.through, at: self.at,
            meta: Arc::downgrade(&self.head.meta), catalog: Arc::downgrade(self.head.catalog()),
        };
        let decision = rtdb_fold_persisted::read::read(&resident, None, resident.cut()).and_then(|read| {
            let head = read.into_head();
            rtdb_fold_persisted::catalog::PublicationView {
                catalog: head.catalog(),
                meta: &head.meta,
                compaction_horizon: self.horizon,
            }.decide(self.at, &request)
        });
        let rewrite = cap_rewrite_at(&resident, &record).await;
        let pages = resident.catalog().publication_pages(&record);
        let keys = published_keys(&record)?;
        let files = match InStore::find(self.store.as_ref(), &self.memory, &record).await {
            Ok(objects) => FileRecords::of(vec![(record, objects)]),
            Err(error) => Err(error),
        };
        Ok(PreparedPublication {
            checkpoint: CheckpointOwner::Writer,
            request, epoch: self.epoch, predecessor, dependency, horizon: self.horizon, decision,
            erase_basis, pages, rewrite, keys, files, planned, upload_expires: 0,
        })
    }

    /// The erases that a derived publication is prepared under.
    fn erase_basis(&self, record: &PublishRecord) -> Option<EraseBasis> {
        let catalog = self.head.catalog();
        record.is_derived().then(|| {
            let erase = catalog.published_table(record).ok().and_then(|table| catalog.last_erase(table));
            (erase, self.owed)
        })
    }
}

/// The rewrite of the cap that `record` makes at `head`. One that can't be classified waits as a compaction.
async fn cap_rewrite_at(head: &HeadState, record: &PublishRecord) -> Option<rtdb_maintenance::CapRewrite> {
    rtdb_maintenance::cap_rewrite(head.catalog(), &head.meta, record).await.unwrap_or_else(|error| {
        tracing::warn!(code = %error.code.name, "A derived publication's cap rewrite could not be classified; it waits as a compaction");
        None
    })
}

impl PreparedPublication {
    /// Preparing again may change the catalog basis, never the epoch protecting the uploaded objects.
    /// The job's end holds only for objects that have a claim to it, so each object that the record adds is asked for one.
    pub(super) async fn bind_job(
        &mut self, root: &JobRoot, checkpoint: CheckpointOwner, store: &UnitStore, database: uuid::Uuid,
    ) -> Result<()> {
        if self.epoch.epoch.0 != root.epoch { return Err(no_writer()); }
        if self.files.is_ok() && !claimed_to(store, database, root, &self.record().added_objects()?).await? {
            self.files = Err(late_job());
        }
        self.upload_expires = root.upload_expires;
        self.checkpoint = checkpoint;
        Ok(())
    }

    pub(super) fn record(&self) -> &PublishRecord { self.request.record() }

    pub(super) fn rewrite(&self) -> Option<rtdb_maintenance::CapRewrite> { self.rewrite }

    pub(super) fn hold_publication_page(&mut self, database: &WriterCore) {
        if let Some(state) = database.seat.phase.prefix() {
            self.pages.hold_replacement(state.transactions.head().catalog());
        }
    }

    fn resident(&self, database: &WriterCore, epoch: AppendAuthority, exact: bool) -> Result<HeadState> {
        let state = database.require_prefix()?;
        let head = state.transactions.head();
        let moved = || Anomaly::publication_moved(rtdb_value::error::PublicationMoveCause::Root,
            "The publication needs preparation at the new ordered prefix");
        if self.epoch.epoch != epoch.epoch { return Err(no_writer()); }
        if !exact && matches!(self.dependency, PublicationDependency::OrderedSections) {
            return Err(moved());
        }
        let catalog = head.catalog();
        self.require_same_erases(state, moved)?;
        let current = catalog.publication_resident(self.record(), &self.pages).ok_or_else(moved)?;
        Ok(head.clone().with_catalog(Arc::new(current)))
    }

    /// Refuses as `moved` when another erase of the table is the newest one, or another one is owed, than when the publication
    /// was prepared.
    fn require_same_erases(&self, state: &Committed, moved: impl Fn() -> Anomaly) -> Result<()> {
        let catalog = state.transactions.head().catalog();
        if let Some((erase, owed)) = self.erase_basis
            && (owed != state.transactions.owed_notice().map(|owed| owed.at().0)
                || erase != catalog.published_table(self.record()).ok().and_then(|table| catalog.last_erase(table)))
        {
            return Err(moved());
        }
        Ok(())
    }
}

/// A fork scan may wait on every table page. Only its exact catalog and lineage can use the result.
pub(super) struct ForkScan {
    epoch: AppendAuthority,
    head: HeadState,
}

pub(super) struct MaterializedFork {
    scan: ForkScan,
    entry: rtdb_history::Entry,
}

impl ForkScan {
    pub(super) async fn prepare(self) -> Result<Option<MaterializedFork>> {
        let Settlement::Settled(settled) = self.head.settlement().await? else { return Ok(None) };
        if self.head.meta.fork_edge().is_some() {
            // Replay will rename every inherited page at this marker.
            self.head.localize_fork_pages().await?;
        }
        Ok(Some(MaterializedFork { entry: settled.record()?, scan: self }))
    }
}

pub(super) struct JobCheckpoint {
    epoch: AppendAuthority,
    checkpoint: Checkpoint,
}

pub(super) struct JobRootImage {
    epoch: AppendAuthority,
    pages: PreparedRoot,
}

impl JobCheckpoint {
    pub(super) async fn prepare(self) -> Result<JobRootImage> {
        Ok(JobRootImage { epoch: self.epoch, pages: self.checkpoint.prepare().await? })
    }
}

impl FlushWriter<'_> {
    pub(super) fn fork_scan(&self) -> Result<Option<ForkScan>> {
        let epoch = self.database.settled_prefix()?.authority;
        let head = self.database.require_prefix()?.transactions.head();
        let settles = flush_step::settles_fork(head.meta.fork_caps().is_empty(), head.meta.fork_edge().is_some());
        Ok(settles.then(|| ForkScan { epoch, head: head.clone() }))
    }

    pub(super) async fn materialize_fork(&mut self, prepared: MaterializedFork) -> Result<()> {
        let MaterializedFork { scan, entry } = prepared;
        self.database.flush_read().require_settled_root(scan.epoch)?;
        let current = self.database.require_prefix()?.transactions.head();
        if turn_step::is_scanned_head(Arc::ptr_eq(&current.meta, &scan.head.meta), Arc::ptr_eq(current.catalog(), scan.head.catalog())) {
            self.database.writes().append_sections(scan.epoch, entry).await?;
        }
        Ok(())
    }

    pub(super) async fn job_checkpoint(&mut self) -> Result<Option<JobCheckpoint>> {
        let epoch = self.database.settled_prefix()?.authority;
        if !self.catalog_due(epoch)? { return Ok(None); }
        let checkpoint = self.prepare_cut(epoch, &RootCut::Head).await?;
        Ok(Some(JobCheckpoint { epoch, checkpoint }))
    }

    /// A concurrent group can make the image obsolete. Its next flush covers the publication.
    pub(super) async fn install_job_root(&mut self, image: JobRootImage) -> Result<Option<(AppendAuthority, SegmentScan)>> {
        let JobRootImage { epoch, pages } = image;
        self.database.flush_read().require_settled_root(epoch)?;
        let state = self.database.require_prefix()?;
        let basis = &pages.basis;
        if state.head != basis.through || !Arc::ptr_eq(&state.transactions.head().meta, &basis.meta)
            || !basis.matches(state)? || !self.catalog_due(epoch)?
            || !self.root_erasure_current(Some(&basis.erase)).await?
        {
            return Ok(None);
        }
        let mark = basis.erase.clone();
        let Some((stored, retires)) = self.stage_prepared_root(epoch, pages).await? else {
            return Ok(None);
        };
        if self.append_root(epoch, stored, retires, Some(&mark)).await?.is_some() {
            return Ok(Some((epoch, self.segment_scan()?)));
        }
        Ok(None)
    }
}

impl FlushWriter<'_> {
    /// Decides a worker's reply to `request` and appends it through the write pipeline when the catalog applies it.
    /// A stale job's decision (`AlreadyApplied`, `InputNotLive`) is its outcome; a job no longer offered has none, and
    /// neither has one planned before an entry some erase ledger of the lineage chain now holds, which is planned again.
    pub async fn accept_job(&mut self, request: &JobRequest, reply: JobReply) -> Result<Option<Decision>> {
        let Some(publication) = prepare_job(request, reply)? else { return Ok(None) };
        self.database.refresh().await?;
        let mut prepared = self.database.flush_read().publication_basis()?
            .prepare(publication, &self.database.buffers).await?;
        prepared.bind_job(&request.root, CheckpointOwner::Writer, &self.database.store, self.database.options.database).await?;
        let decision = match self.publish_derived(prepared).await {
            Err(error) if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::LedgerOvertaken)) => return Ok(None),
            decided => decided?,
        };
        // A compaction that rewrote a fork ancestor's last capped file drops its caps; a failure here
        // leaves that to the next job or reclaim pass, and does not undo the publication.
        if decision == Decision::Applied
            && let Err(error) = self.database.forks().settle_fork_caps().await
        {
            tracing::warn!(code = %error.code.name, "A fork's materialization could not be recorded");
        }
        Ok(Some(decision))
    }

    /// Runs one flush cut if policy calls for it, and reports the log position of its `RootPublish`.
    pub async fn flush(&mut self) -> Result<Option<Lsn>> {
        self.database.refresh().await?;
        let writer_epoch = self.database.settled_prefix()?.authority;
        if let Some(published) = self.finish_raised_floor(writer_epoch).await? {
            return Ok(Some(published));
        }
        let mut flushed = self.flush_as(writer_epoch, Trigger::Policy).await?;
        // With no write to flush, only a catalog root drops the footprint of a lapsed turn.
        if flushed.is_none() { self.database.ask_for_turn_time().await; }
        if flushed.is_none() && self.database.root_holds_lapsed_turn()? {
            if self.database.leaves_lapses() {
                self.database.report_lapse_left();
            } else {
                flushed = self.publish_catalog(writer_epoch).await?;
            }
        }
        self.cover_rolled(writer_epoch).await?;
        Ok(flushed)
    }

    /// Publishes a replayed floor raise that a previous writer did not finish.
    pub(super) async fn finish_raised_floor(&mut self, writer_epoch: AppendAuthority) -> Result<Option<Lsn>> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        let raised = self.database.floor_raise_pending().await?;
        if raised {
            self.database.flush_read().advance_history_floor(writer_epoch).await?;
            self.database.end_unreadable_answers().await?;
        }
        self.database.retire_staging_releases(writer_epoch).await?;
        self.database.discard_lapsed_parts().await;
        if raised { self.publish_raised_floor(writer_epoch).await.map(Some) } else { Ok(None) }
    }

    /// Once its log rolled (IDEAL §0.1, every `D_SEG`), the writer drops the rolled segments whose boundary roots are
    /// registered, and collects. The boundary cut of each segment's claim produces the root a drop needs; nothing here
    /// cuts, publishes or rolls. A parked database holds no segment open and needs none.
    pub(super) async fn cover_rolled(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let Some(stand) = self.database.db_log.seat().map(|seat| seat.stand()) else { return Ok(()) };
        if stand.tail.is_empty() {
            // A parked predecessor can still supply the covering checkpoint.
            // Reconstruct from this seat, never from a saved sweep's scope.
            let records = CollectionRecords::new(self.database.store.as_ref());
            if !records.retired_key_leases(self.database.options.database).await?.pending_segments.is_empty() {
                self.drop_covered_segments(writer_epoch).await?;
            }
            return Ok(());
        }
        self.database.flush_read().register_roots(writer_epoch, None).await?;
        self.drop_covered_segments(writer_epoch).await?;
        // An awake writer is never parked, so this is what retires its root objects, at most a roll late.
        if self.database.require_prefix()?.transactions.head().meta.raised_floor().is_some() {
            self.database.flush_read().arm_collect().await;
        }
        self.database.flush_read().collect_or_warn().await;
        Ok(())
    }

    /// One whole flush cut, its upload included, as the direct API, a park, a fork cut and a rotation run it.
    pub(super) async fn flush_as(&mut self, writer_epoch: AppendAuthority, trigger: Trigger) -> Result<Option<Lsn>> {
        Box::pin(async move {
            let Some(upload) = self.begin_cut(writer_epoch, trigger).await? else { return Ok(None) };
            let uploaded = upload.upload().await?;
            self.finish_cut(writer_epoch, uploaded).await
        }).await
    }

    /// Begins a flush cut if policy calls for one, or resumes the one a `FlushCut` left unpublished, and returns its
    /// upload. A new cut covers the committed tip `T`: it appends `FlushCut`, carrying the evidence that checkpoints `T`,
    /// as the record after `T` with nothing in flight, so the fold it freezes is the fold at `T`. It freezes the live
    /// index through the newest completed transaction: later writes apply to a new segment while the upload runs. Only
    /// an undecided timed write, or an append still in flight, holds a cut back.
    pub(super) async fn begin_cut(&mut self, writer_epoch: AppendAuthority, trigger: Trigger) -> Result<Option<CutUpload>> {
        if !self.database.flush_read().settled_for_flush(writer_epoch)? {
            return match trigger {
                Trigger::Policy => Ok(None),
                Trigger::Park => Err(Anomaly::from_code(crate::errors::FLUSH_UNSETTLED,
                    "A flush cut waits for the writes in flight to settle")),
            };
        }
        let Some(start) = self.database.flush_start(self.database.require_prefix()?, trigger) else { return Ok(None) };
        if let FlushStart::Fresh = start {
            self.database.record_lapsed_turns(writer_epoch).await?;
            self.resolve_flush_erasures().await?;
            let Some(cut) = self.seal_tip().await? else { return Ok(None) };
            let sections = rtdb_history::Entry::single(&cut)?;
            self.database.writes().append_section_group(writer_epoch, vec![sections]).await?;
        }
        self.cut_upload().await.map(Some)
    }

    /// The upload of the open cut's frozen rows, masked under the lineage chain's ledgers as they stand now.
    async fn cut_upload(&mut self) -> Result<CutUpload> {
        self.resolve_flush_erasures().await?;
        self.resolved_upload().await
    }

    /// The upload of the open cut's frozen rows, masked under the mark the caller's last resolution left.
    /// The masks are read before any await, so a mark the caller took after that resolution is the upload's own.
    /// A cut that found no unflushed row still writes the batch times an earlier group left in no file.
    async fn resolved_upload(&mut self) -> Result<CutUpload> {
        let read = self.database.erasure_reader.require_reading()?;
        self.database.erasure_work().masked_under(read.mark());
        let upload_expires = self.database.flush_read().upload_lease_expires().await?;
        let state = self.database.require_prefix()?;
        let cut = state.cut.as_ref().ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH, "The flush cut did not fold"))?;
        let head = state.transactions.head();
        let frozen = cut.hi.or_else(|| head.live().owed_times()).map(|hi| head.live().freeze(hi)).transpose()?;
        let upload = CutUpload::new(
            state.stream,
            Version(cut.through()),
            frozen,
            head,
            &read,
            self.database.flush_read().publications_leased(upload_expires)?,
            Arc::clone(&self.database.flush_cut.memory),
            Arc::clone(&self.database.store),
            self.database.options.database,
        )?;
        #[cfg(test)]
        let upload = CutUpload { gate: self.database.flush_cut.upload_gate.clone(), ..upload };
        Ok(upload)
    }

    async fn resolve_flush_erasures(&mut self) -> Result<()> {
        let mut erasure = self.database.erasure_work();
        erasure.finish_owed_erasure().await?;
        erasure.refresh_ledgers_now().await?;
        erasure.resolve_family_erasures().await?;
        erasure.require_family_resolved()
    }

    /// Re-freeze under the current ledgers when a table erase overtook the upload.
    /// One resolution supplies both the plan's erase mark and a re-freeze's masks, so the commit's mark check refuses
    /// only an entry that landed after the plan, never one read between the plan and its own re-freeze.
    pub(super) async fn plan_tables(&mut self, uploaded: UploadedCut) -> Result<Option<TablePlan>> {
        let Some(cut) = self.database.require_prefix()?.cut.clone().filter(|cut| cut.through() == uploaded.frontier) else { return Ok(None) };
        self.resolve_flush_erasures().await?;
        let state = self.database.require_prefix()?;
        let catalog = state.transactions.head().catalog();
        let at = state.stream.version(next(state.head)?)?;
        let absorbed: BTreeMap<u32, Version> = uploaded.publications.iter()
            .filter_map(|(record, _)| match catalog.decide(at, record) {
                BoundedCatalogDecision::Table(Decision::ErasedSincePlan(erase)) => Some((record.publication().table_oid, erase)),
                _ => None,
            })
            .collect();
        let basis = TableBasis { cut, catalog: Arc::clone(catalog), erase: self.database.erasure_reader.require_reading()?.mark().clone() };
        let files = if absorbed.is_empty() {
            TableFiles::Original(uploaded)
        } else {
            TableFiles::Remask { upload: Box::new(self.resolved_upload().await?), absorbed }
        };
        Ok(Some(TablePlan {
            basis, files,
            #[cfg(test)]
            gate: self.database.flush_cut.table_gate.take(),
        }))
    }

    /// Sample the transaction version and physical end from one post-erasure prefix.
    /// The seat supplies the seal. The section append rechecks authority after the await.
    async fn seal_tip(&self) -> Result<Option<rtdb_fold_persisted::sections::FlushCut>> {
        let state = self.database.require_prefix()?;
        let Some(hi) = state.transactions.head().live().latest_completed_tx() else { return Ok(None) };
        let through_tx = hi.version()
            .ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH, "A live batch precedes the log"))?;
        let head = state.head;
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let segment = SegmentStart::of(&seat.segment().genesis);
        let tip = segment.own_tip(rtdb_value::coord::Lsn(head.0), through_tx).map_err(|why| match why {
            BoundaryError::Exhausted => rtdb_log::segment_log::log_exhausted(),
            BoundaryError::Misplaced => Anomaly::from_code(crate::errors::FLUSH, "A writer's own cut lies below its segment's first record"),
        })?;
        let seal = seat.writer.committed_seal(head).await
            .map_err(|error| rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error)))?;
        let cut = tip.with_seal(&seal)
            .ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH, "The batch seal does not commit the sampled tip"))?;
        Ok(Some(cut))
    }

    /// Records each of an uploaded cut's publications in its keyring, then appends its `Publish` records, each of which
    /// takes its table's rows out of the live index, then its `RootPublish` through the tip the `FlushCut` follows. A keyring that fails to
    /// record its names fails the cut with nothing appended. An upload for a cut another path already published
    /// appends nothing; its files are collected unreachable, and their keyrings retired with them.
    pub(super) async fn finish_cut(&mut self, writer_epoch: AppendAuthority, uploaded: UploadedCut) -> Result<Option<Lsn>> {
        let Some(cut) = self.append_tables(writer_epoch, uploaded).await? else { return Ok(None) };
        let root_published = self.publish_root(writer_epoch, cut).await?;
        self.drop_covered_segments(writer_epoch).await?;
        Ok(Some(root_published))
    }

    pub(super) async fn append_tables(&mut self, writer_epoch: AppendAuthority, uploaded: UploadedCut) -> Result<Option<RootCut>> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        let Some(plan) = self.plan_tables(uploaded).await? else { return Ok(None) };
        self.commit_tables(writer_epoch, plan.prepare().await?).await
    }

    pub(super) async fn commit_tables(
        &mut self, writer_epoch: AppendAuthority, prepared: PreparedTables,
    ) -> Result<Option<RootCut>> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        let TableBasis { cut, catalog, erase } = prepared.basis;
        let state = self.database.require_prefix()?;
        let stands = state.cut.as_ref().is_some_and(|pending| {
            pending.at == cut.at && pending.tip == cut.tip && Arc::ptr_eq(&pending.meta, &cut.meta)
        });
        let unmoved = Arc::ptr_eq(state.transactions.head().catalog(), &catalog)
            && self.database.erasure_reader.reading().is_some_and(|read| *read.mark() == erase);
        match table_step(stands, unmoved, prepared.files.named().entries().is_empty()) {
            TableStep::Stale => return Ok(None),
            TableStep::Overtaken => return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN,
                "The catalog or erase ledgers changed while preparing the flush tables")),
            TableStep::Settled => {}
            TableStep::Append => {
                preview_tables(state, prepared.files.named().entries()).await?;
                let Some(files) = self.database.flush_read().publishable(prepared.files).await? else {
                    return Err(Anomaly::from_code(
                        crate::errors::ROOT_OVERTAKEN,
                        "The flush upload lease is too close to expiry to commit; the cut retries with a fresh upload",
                    ));
                };
                self.database.writes().append_files(writer_epoch, files).await?;
            }
        }
        Ok(Some(RootCut::Flush { through: Version(cut.through()), meta: cut.meta }))
    }

    /// Publishes the head's catalog as a root through what `cut` covers, with the fold metadata there.
    /// A root claims every row at or below `through`, so none may still be live.
    ///
    /// The catalog first drops the column sketches of every table an inherited erase names past its last drop, and of
    /// every table whose sketch page this writer cannot read, by a `SketchesDropped` every replica folds at the same
    /// position: no sketch page the root names was taken from an erased value, and every page it names is one this
    /// writer encoded. The ledgers are read once more after the root object is written, so that a root an entry
    /// overtook, whose sketch pages the job would only have to puncture, is cut again rather than published.
    pub(super) async fn publish_root(&mut self, writer_epoch: AppendAuthority, cut: RootCut) -> Result<Lsn> {
        self.run_root(writer_epoch, Some(&cut), None, root_run::begin(DROP_ATTEMPTS)).await?.ok_or_else(|| {
            Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "Erase ledger entries kept landing while the root was written; the root is cut again later")
        })
    }

    /// Carries out the steps of [`root_run`]. A root of `cut` is cut anew when an entry overtakes it. Without a cut the root
    /// was prepared elsewhere, and its preparer decides what follows.
    async fn run_root(
        &mut self, writer_epoch: AppendAuthority, cut: Option<&RootCut>, planned: Option<&rtdb_fold_core::erasure::LedgerMark>,
        first: Next<Ask<Stored<RootPublish>>, RootRun<Stored<RootPublish>>, std::result::Result<Option<u64>, Refusal<Anomaly>>>,
    ) -> Result<Option<Lsn>> {
        let Ok((end, _)) = drive(lent(first, self), |(ask, writer)| async move {
            let told = writer.answer_root(ask, writer_epoch, cut, planned).await;
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), writer))
        }).await;
        end.map(|at| at.map(Lsn)).map_err(|refusal| match refusal {
            Refusal::Failed(error) => error,
            Refusal::Stray => Anomaly::from_code(crate::errors::FLUSH, "A step of the root's publication answered another one"),
        })
    }

    async fn answer_root(
        &mut self, ask: Ask<Stored<RootPublish>>, writer_epoch: AppendAuthority, cut: Option<&RootCut>,
        planned: Option<&rtdb_fold_core::erasure::LedgerMark>,
    ) -> Result<Told<Stored<RootPublish>, Anomaly>> {
        let writer = self;
        match ask {
            Ask::Prepare => writer.prepare_root(writer_epoch).await.map(|()| Told::Done),
            Ask::Stage => writer.stage_cut(writer_epoch, cut).await.map(Told::Staged),
            Ask::Judge { .. } => writer.root_erasure_current(planned).await.map(Told::Judged),
            Ask::Append(stored) => writer.database.writes().append_root_record(writer_epoch, stored).await
                .map(|at| Told::Appended(at.map(|at| at.0))),
            Ask::Follow { root } => Ok(Told::Followed { owes: writer.follow_root(writer_epoch, root).await }),
            Ask::Cover { at, root } => writer.record_covered(writer_epoch, at, root).await.map(|()| Told::Done),
            Ask::Register { .. } => writer.database.flush_read().register_roots(writer_epoch, None).await.map(|_| Told::Done),
        }
    }

    /// Writes the object of a root of `cut`. Without a cut there is none to write.
    async fn stage_cut(&mut self, writer_epoch: AppendAuthority, cut: Option<&RootCut>) -> Result<Option<(Stored<RootPublish>, Named)>> {
        let Some(cut) = cut else { return Ok(None) };
        Ok(self.stage_root(writer_epoch, cut).await?.map(|(stored, retires)| named(stored, retires)))
    }

    async fn prepare_root(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        self.drop_inherited_sketches(writer_epoch).await?;
        self.forget_taken_files(writer_epoch).await
    }

    /// Arms the erase jobs that the files of an appended root owe, and answers whether one is still owed. Commits wait for this
    /// writer meanwhile, so it runs a job itself only where nobody can hold its due.
    async fn follow_root(&mut self, writer_epoch: AppendAuthority, root: Named) -> bool {
        if let Err(error) = self.database.erasure_work().cover_unrooted((root.through, root.root)).await {
            tracing::error!(code = %error.code, database = %self.database.options.database,
                "An erase newer than the versions a root holds has no job for it yet");
        }
        if let Err(error) = self.log_punctures(writer_epoch).await {
            tracing::warn!(code = %error.code, database = %self.database.options.database,
                "The punctures of the chain's erase jobs were not logged; the next root logs them");
        }
        if root.retires {
            self.database.flush_read().arm_collect().await;
        }
        owes_jobs(self.database.flush_cut.unrooted.is_some(), self.database.flush_cut.sketches_dropped)
    }

    async fn record_covered(&mut self, writer_epoch: AppendAuthority, at: u64, root: Named) -> Result<()> {
        let covered = rtdb_fold_persisted::sections::RootCovered { publication: at, through: root.through, root: root.root };
        let sections = rtdb_history::Entry::single(&covered)?;
        self.database.writes().append_section_group(writer_epoch, vec![sections]).await.map(drop)
    }

    /// The step before every root of a serving writer. It finishes an erase that still owes its masking mark, or fails with
    /// no root cut. Then it re-reads the lineage chain's ledgers and appends a `SketchesDropped` for each table they name
    /// past its last drop, and each whose sketch page this writer cannot read.
    /// The erase comes first: an entry that counts only after the drops were chosen would leave its sketches in the root.
    ///
    /// The next root names new sketch pages, which the chain's erase jobs have not reached, so it owes them. The debt begins
    /// before the append and not at the root: the cut can fail in between, and an append can land without an answer.
    /// [`ErasureWork::cover_unrooted`](super::erasure::ErasureWork) pays it. A successor owes the same, since the drop is in its log
    /// (`Committed::holds_unrooted_publication`).
    pub(super) async fn drop_inherited_sketches(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        self.database.erasure_work().finish_owed_erasure().await?;
        self.database.erasure_work().refresh_ledgers_now().await?;
        let tables = self.sketch_drops()?;
        if tables.is_empty() { return Ok(()) }
        let state = self.database.require_prefix()?;
        let at = state.stream.version(next(state.head)?)?;
        state.transactions.head().step(at, &CatalogEvent::DropSketches(tables.clone()))?;
        let sections = rtdb_history::Entry::single(&rtdb_fold_persisted::sections::SketchesDropped { tables })?;
        self.database.flush_cut.sketches_dropped = true;
        self.database.writes().append_section_group(writer_epoch, vec![sections]).await?;
        Ok(())
    }

    /// Appends a `Removed` for each of the fullest tables, naming files that a publication took at or below the newest
    /// published root. A start from that root or a later one reads none of those publications again, and one from an older
    /// root folds them and this record in the order of the log. Without it a table's page would keep one lifetime for every
    /// file that was ever written. It comes before a root, which then holds the smaller page, and a database without a new
    /// root appends none.
    pub(super) async fn forget_taken_files(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let state = self.database.require_prefix()?;
        let Some(covered) = state.newest_root().map(|root| root.root_publish.frontier) else { return Ok(()) };
        let mut head = state.transactions.head().clone();
        let mut at = state.head;
        let mut entries = Vec::new();
        let forgettable = head.catalog().forgettable(covered).await?;
        for (table_oid, names) in forgettable {
            let event = CatalogEvent::Removed { table_oid, names: names.clone() };
            at = next(at)?;
            head = head.make_event_resident(&event).await?.step(state.stream.version(at)?, &event)?;
            entries.push(rtdb_history::Entry::single(&rtdb_fold_persisted::sections::Removed { table_oid, names })?);
        }
        if entries.is_empty() { return Ok(()) }
        self.database.writes().append_section_group(writer_epoch, entries).await.map(drop)
    }

    fn sketch_drops(&self) -> Result<Vec<rtdb_format::catalog::entry::DroppedSketches>> {
        let head = self.database.require_prefix()?.transactions.head();
        Ok(head.catalog().sketch_drops(
            self.database.erasure_reader.require_reading()?.erasures(), head.meta.last_undo(), |table| head.meta.shown_now(table) > 0,
        ))
    }

    /// Appends a masking `Punctured` for each erase of the lineage chain whose job's keyring swap punctured and which this
    /// log does not yet carry, so that `last_masking` passes every puncture that may have taken a page a cut below read.
    /// One listing per ledger of the chain.
    ///
    /// The record of a logged puncture lies in the ledger of the issuer. Once the issuer has ended and nobody reads a patch of
    /// it, its disposal writes [`EndMark::Erases`] and takes the ledger away, with every puncture that is not logged yet. So
    /// under the mark nothing is owed. It is asked before the section goes to the log: one whose record is refused would be
    /// appended again with every root, and the head keeps each. It is asked before the markers are read as well: the disposal
    /// punctures the key of a marker before it deletes the marker, and one that does not open ends this for every later
    /// issuer. Lean
    /// `RTDB.Reclaim.Provider.Fork.a_relative_that_writes_under_the_name_is_not_refused`.
    pub(super) async fn log_punctures(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let descent = self.database.require_prefix()?.transactions.head().meta.descent();
        let chain = self.database.chain_of(descent).await?;
        let (store, domain, database) = (Arc::clone(&self.database.store), self.database.options.domain.clone(), self.database.options.database);
        let logging = rtdb_erase_ledger::erase_ledger::LoggingDatabase(database);
        for issuer in chain {
            if ending::is_closed(store.as_ref(), issuer, EndMark::Erases).await? { continue; }
            for erase in rtdb_erase_ledger::erase_ledger::unlogged_punctures(store.as_ref(), &domain, issuer, logging).await? {
                let section = rtdb_value::schema::Framed::encode(&rtdb_fold_persisted::sections::Punctured {
                    issuer: issuer.into(), erase: rtdb_value::coord::Version(erase),
                })?;
                self.database.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
                let publication = self.database.flush_read().publications()?.publication();
                rtdb_erase_ledger::erase_ledger::record_logged_puncture(publication.store.as_ref(), &domain, issuer, erase, logging).await?;
                publication.keys.publish().await?;
            }
        }
        Ok(())
    }

    async fn checkpoint(&mut self, writer_epoch: AppendAuthority, cut: &RootCut, upload_expires: u64) -> Result<Checkpoint> {
        if matches!(cut, RootCut::Head) { self.open_for_checkpoint(writer_epoch).await?; }
        self.database.flush_read().require_settled_root(writer_epoch)?;
        let state = self.database.require_prefix()?;
        let (through, meta) = match cut {
            RootCut::Flush { through, meta } => (*through, Arc::clone(meta)),
            RootCut::Head => (state.stream.version(state.head)?, Arc::clone(&state.transactions.head().meta)),
        };
        let head = state.transactions.head();
        let Cover::Complete(covered) = head.coverage(through)?.root else {
            return Err(Anomaly::from_code(crate::errors::ROOT_COVERS_UNFLUSHED, "A root would cover rows that no file it names holds"));
        };
        let told = self.database.erasure().told_through(through).await?;
        let basis = RootBasis {
            history: self.database.flush_read().root_checkpoint(state.stream.own_lsn(through)?)?,
            covered, told, through: state.stream.own_lsn(through)?, meta, catalog: Arc::clone(head.catalog()),
            previous: RootBasis::predecessor(state),
            existing: state.publication_at(state.stream.own_lsn(through)?).cloned(),
            erase: self.database.erasure_reader.require_reading()?.mark().clone(),
            owed: self.database.unresolved_birth_erases(through)?,
        };
        Ok(Checkpoint {
            basis, catalogs: self.database.catalogs().clone(), since: state.delta_base().cloned(),
            database: self.database.options.database, scan: self.database.flush_read().chain_scan(through)?,
            publication: self.database.flush_read().publications_leased(upload_expires)?.publication(),
            upload_expires,
            store: Arc::clone(&self.database.store),
            size: root_size::RootSize::of(self.database),
            #[cfg(test)]
            gate: self.database.flush_cut.checkpoint_gate.clone(),
        })
    }

    pub(super) async fn prepare_cut(&mut self, writer_epoch: AppendAuthority, cut: &RootCut) -> Result<Checkpoint> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        self.drop_inherited_sketches(writer_epoch).await?;
        self.forget_taken_files(writer_epoch).await?;
        let (now, upload_expires) = self.database.flush_read().upload_lease().await?;
        self.database.tell_time_ahead(now)?;
        self.checkpoint(writer_epoch, cut, upload_expires).await
    }

    pub(super) async fn prepare_retention(
        &mut self, epoch: AppendAuthority, image: PreparedRoot,
    ) -> Result<Option<RetentionPlan>> {
        let Some(tip) = image.basis.pending_tip(self.database.require_prefix()?) else { return Ok(None) };
        let Some(consumed) = self.database.require_prefix()?.cut.as_ref().map(|cut| cut.consumed) else { return Ok(None) };
        let observed = self.database.flush_read().policy_head(epoch).await?.into_head();
        let loss_start = self.database.loss_start().await?;
        Ok(Some(RetentionPlan {
            loss_start, pages: image, snapshot: self.database.fork_history().retention_snapshot()?,
            pin: self.database.pinned_floor_time(), log: self.database.db_log.clone(), observed, tip, consumed,
            objects: self.database.options.row_deadline_store.clone(),
            memory: Arc::clone(&self.database.options.memory), clock: self.database.monotonic(),
            #[cfg(test)]
            gate: self.database.flush_cut.retention_gate.take(),
        }))
    }

    /// The actor owns all admissions of new holds and all changes to the lane.
    /// A hold change needs fresh searches only. A changed image needs a new cut
    /// of the catalog, and a superseding boundary owns its own completion.
    pub(super) async fn commit_cut(
        &mut self, writer_epoch: AppendAuthority, prepared: PreparedCut,
    ) -> Result<Option<CutWork>> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        let basis = &prepared.pages.basis;
        let retry = RootCut::Flush { through: basis.frontier(), meta: Arc::clone(&basis.meta) };
        match self.cut_standing(basis, prepared.tip).await? {
            Standing::Stale => return Ok(None),
            Standing::Overtaken => return Ok(Some(CutWork::Image(retry))),
            Standing::Current => {}
        }
        let mark = basis.erase.clone();
        let PreparedCut { pages, policy, root, .. } = prepared;
        let port = PlacePort {
            read: self.database.flush_read(), epoch: writer_epoch, expires: pages.upload_expires, floor: FloorRule::Prepared(&policy),
        };
        let (stored, retires) = match port.place(root, pages).await? {
            Placed::Stored(stored) => stored,
            Placed::Moved(unplaced) => return Ok(Some(CutWork::Retention(Box::new(unplaced.pages)))),
            Placed::Late => return Ok(Some(CutWork::Image(retry))),
        };
        if self.append_root(writer_epoch, stored, retires, Some(&mark)).await?.is_none() {
            return Ok(Some(CutWork::Image(retry)));
        }
        Ok(Some(CutWork::Segments(Box::new(self.segment_scan()?))))
    }

    /// How a root that was prepared on `basis` for the cut at `tip` stands against the applied prefix and the erase ledgers.
    async fn cut_standing(&mut self, basis: &RootBasis, tip: CutTip) -> Result<Standing> {
        let state = self.database.require_prefix()?;
        let stands = basis.pending_tip(state) == Some(tip);
        let basis_matches = if stands { basis.matches(state)? } else { false };
        let erasure_current = if turn_step::reads_ledgers(stands, basis_matches) {
            self.root_erasure_current(Some(&basis.erase)).await?
        } else {
            false
        };
        Ok(standing(stands, plan_step::commit_cut_unmoved(stands, basis_matches, erasure_current)))
    }

    pub(super) async fn stage_root(&mut self, writer_epoch: AppendAuthority, cut: &RootCut) -> Result<Option<(Stored<RootPublish>, bool)>> {
        let upload_expires = self.database.flush_read().upload_lease_expires().await?;
        let pages = self.checkpoint(writer_epoch, cut, upload_expires).await?.prepare().await?;
        self.stage_prepared_root(writer_epoch, pages).await
    }

    async fn stage_prepared_root(&mut self, writer_epoch: AppendAuthority, pages: PreparedRoot) -> Result<Option<(Stored<RootPublish>, bool)>> {
        let held = Arc::clone(&pages.basis.meta);
        let meta = &held;
        let t_through = meta.head().system_time;
        let lane = self.database.history_lane(t_through, meta.readable_window()).await?;
        let reader_lease_floor = self.database.flush_read().reader_lease_floor(meta, lane).await?;
        let writer_history_floor = history_floor_in_force(&self.database.db_log.seat().ok_or_else(no_writer)?.log).await?;
        let root_publish = pages.basis.publication(&pages.image, &pages.chain, reader_lease_floor, writer_history_floor)?;
        let read = self.database.flush_read();
        let root = read.certified_root(root_publish, meta.fork_depth()).await?;
        let floor = FloorRule::Window { through: t_through, window: meta.readable_window() };
        let port = PlacePort { read, epoch: writer_epoch, expires: pages.upload_expires, floor };
        Ok(match port.place(root, pages).await? {
            Placed::Stored(stored) => Some(stored),
            Placed::Moved(_) | Placed::Late => None,
        })
    }

    async fn root_erasure_current(&mut self, planned: Option<&rtdb_fold_core::erasure::LedgerMark>) -> Result<bool> {
        self.database.erasure_work().refresh_ledgers_now().await?;
        let mark_matches = planned.is_none_or(|mark| self.database.erasure_reader.reading().is_some_and(|read| read.mark() == mark));
        let sketch_drops_empty = if mark_matches { self.sketch_drops()?.is_empty() } else { false };
        Ok(plan_step::root_erasure_is_current(mark_matches, sketch_drops_empty))
    }

    /// `stored` is the root's object, put under a claim. The append asks the claim last, and `None` says that it could end
    /// within the commit margin. Staging protects bytes before append. Coverage becomes durable only
    /// after every erase ran or was armed. A lost reply replays the same fold.
    async fn append_root(
        &mut self, writer_epoch: AppendAuthority, stored: Stored<RootPublish>, retires: bool,
        planned: Option<&rtdb_fold_core::erasure::LedgerMark>,
    ) -> Result<Option<Lsn>> {
        let (stored, root) = named(stored, retires);
        self.run_root(writer_epoch, None, planned, root_run::begin_stored(stored, root)).await
    }

    /// Flushes every live row and publishes a root at the head, whose `RootPublish` records the restorable floor a raise
    /// left in force as its `writer_history_floor`, then drops the segments it covers and collects: the half of a floor
    /// raise that lets the history below the floor go (spec/history.allium `RaiseFloor`).
    async fn publish_raised_floor(&mut self, writer_epoch: AppendAuthority) -> Result<Lsn> {
        self.run_drain(writer_epoch, drain_run::Why::Floor).await.map(|(at, _)| at)
    }

    pub(super) async fn publish_current_root(&mut self, writer_epoch: AppendAuthority) -> Result<Lsn> {
        self.publish_root(writer_epoch, RootCut::Head).await
    }

    /// A head checkpoint needs an applied record on the active segment, and holds no turn that lapsed.
    /// A boundary cut alone can certify the preceding end.
    pub(super) async fn open_for_checkpoint(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        if self.database.require_prefix()?.cut.is_some() { return Err(cut_in_progress()); }
        match self.database.segment_opening()? {
            SegmentOpening::Written => Ok(()),
            SegmentOpening::Boundary(_) => Err(cut_in_progress()),
            SegmentOpening::Beacon => self.database.writes()
                .append_control(writer_epoch, rtdb_format::log_record::ContinuingRecord::Beacon).await,
        }?;
        self.database.record_lapsed_turns(writer_epoch).await
    }

    /// Appends a claim's boundary cut as the first record of its segment, which continues the sealed segment ending at
    /// `end`: it supersedes any unpublished cut and freezes every row not yet in files, and its root, checkpointed by
    /// the sealed segment's fence, is the replay basis at `end` that retiring the sealed segments below requires
    /// (spec/history.allium). The writer is installed and has appended nothing on its segment.
    pub(super) async fn cut_boundary(&mut self, writer_epoch: AppendAuthority, end: Lsn) -> Result<()> {
        let segment = SegmentStart::of(&self.database.db_log.seat().ok_or_else(no_writer)?.segment().genesis);
        let state = self.database.require_prefix()?;
        let applied = rtdb_value::coord::Lsn(state.head.0);
        let promised = rtdb_value::coord::Lsn(end.0);
        let live = state.transactions.head().live();
        let cut = segment.boundary(applied, promised, live.boundary()).map_err(|why| match why {
            BoundaryError::Exhausted => rtdb_log::segment_log::log_exhausted(),
            BoundaryError::Misplaced => Anomaly::from_code(crate::errors::FLUSH, "A boundary cut is the first record after the boundary it names"),
        })?;
        self.database.writes().append_section_group(writer_epoch, vec![rtdb_history::Entry::single(&cut)?]).await?;
        Ok(())
    }

    /// Appends the boundary cut the seat's segment owes, when it continues a sealed segment and holds nothing yet, and
    /// publishes its root at once when it froze nothing: a roll in place, or an append's recovery that sealed the writer
    /// onward, opens the fresh segment so. With `uploading` it also uploads what the cut froze; otherwise the writer loop
    /// does that next. A cut that does not land withdraws the writer, since nothing else may open the segment.
    pub(super) async fn cut_owed_boundary(&mut self, uploading: bool) -> Result<()> {
        let SegmentOpening::Boundary(end) = self.database.segment_opening()? else { return Ok(()) };
        let cut = match self.database.authority() {
            Ok(writer_epoch) => self.cut_boundary(writer_epoch, Lsn(end.0)).await.map(|()| writer_epoch),
            Err(error) => Err(error),
        };
        match cut {
            Ok(writer_epoch) => {
                self.complete_boundary(writer_epoch, uploading).await;
                Ok(())
            }
            Err(error) => {
                self.database.writes().withdraw_writer();
                Err(error)
            }
        }
    }

    /// Publishes a pending boundary cut that froze no row, which needs no upload, and drops the segments its root
    /// covers. A failure leaves the cut pending, and the flush loop completes it: the writer still serves.
    pub(super) async fn complete_empty_boundary(&mut self, writer_epoch: AppendAuthority) {
        self.complete_boundary(writer_epoch, false).await;
    }

    /// Publishes a pending boundary cut, uploading what it froze when `uploading`, else only one that froze nothing. A
    /// roll uploads at once: an idle writer has no write burst to start the cut, and the next forced roll would
    /// supersede it before its root retires the segments below. A failure leaves the cut pending for the flush loop.
    async fn complete_boundary(&mut self, writer_epoch: AppendAuthority, uploading: bool) {
        let owed = self.database.seat.phase.prefix().and_then(|state| state.cut.as_ref())
            .is_some_and(|cut| completes_now(matches!(cut.tip, CutTip::Boundary { .. }), cut.hi.is_some(), uploading));
        if !owed {
            return;
        }
        if rtdb_effects::buggify!("writer.flush.delay_boundary_complete", 150_000) {
            return;
        }
        let completed = async {
            // A floor raise the boundary root would otherwise absorb unseen finishes first, its flush loop publishing the
            // boundary root, so its collection still runs.
            if self.finish_raised_floor(writer_epoch).await?.is_some() {
                return Ok(None);
            }
            let uploaded = self.cut_upload().await?.upload().await?;
            self.finish_cut(writer_epoch, uploaded).await
        }.await;
        if let Err(error) = completed {
            self.database.boundary_root_pending(&error);
        }
    }

    /// Appends a builder's derived publication as the next record and reports the catalog's decision on it.
    /// A maintenance pass prepares the catalog checkpoint on its own task after the decision.
    /// Only an `Applied` decision is appended: replay folds every `Publish` it reads, so a refused one would stop it.
    ///
    /// A job's output, `planned` against the lineage chain's erase ledgers, is refused `rtdb/publish-ledger-overtaken`
    /// when a ledger holds a newer entry, read last before the append, after every other await. No fence at the append
    /// is possible, since an ancestor's ledger is another database's: an entry that lands after this read is covered
    /// by this writer's next root, since an applied job's mark is kept unrooted, and each derived file it adds carries
    /// `planned`, by which that root's erase pass holds it whatever its file's content reads.
    ///
    /// Every pending family erase is resolved here first, as before a flush. A job built under the chain's masks redacts
    /// the rows a family erase closed, and a redacted row no longer carries its unit. A resolution after the file is live
    /// would find none of this database's own rows: it would refund no bound, and a feed resumed past it would never be
    /// told. The resolution is an erase of this database's own ledger, which the job was not planned against, so the job
    /// is refused as overtaken and planned again. Each family erase is resolved once, with every part of it before the job is
    /// asked again, so it costs a job at most one refusal. An erase of this database that left its rows to later records is
    /// resolved here for the same reason.
    pub(super) async fn publish_derived(&mut self, prepared: PreparedPublication) -> Result<Decision> {
        let checkpoint = prepared.checkpoint;
        let port = DerivedPort { writer: self, epoch: None, prepared: Some(prepared), judged: None, files: DerivedFiles::Unread };
        let Ok((end, port)) = drive(lent(derived_run::begin(), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(derived_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        let decision = end.map_err(|refusal| match refusal {
            derived_run::Refusal::Failed(error) => error,
            derived_run::Refusal::Overtaken => rtdb_erase_ledger::erase_ledger::overtaken_refusal(),
            derived_run::Refusal::SketchesMoved => Anomaly::publication_moved(rtdb_value::error::PublicationMoveCause::Root,
                "An erase rewrite needs its output sketches at the new ordered prefix"),
            derived_run::Refusal::NoWriter => no_writer(),
            derived_run::Refusal::RootMoved =>
                Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "Cold offload needs a fresh planning root"),
            derived_run::Refusal::ObjectGone =>
                Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "An object of the derived job is no longer stored. Replan at a fresh root"),
            derived_run::Refusal::Late => late_job(),
            derived_run::Refusal::Stray => misplaced_derived_step(),
        })?;
        let writer_epoch = port.epoch.ok_or_else(misplaced_derived_step)?;
        drop(port);
        if decision != Decision::Applied { return Ok(decision); }
        let writer_owned = matches!(checkpoint, CheckpointOwner::Writer);
        let skip_buggify = writer_owned && rtdb_effects::buggify!("writer.flush.skip_eager_catalog_publish", 100_000);
        if plan_step::should_eager_catalog_publish(true, writer_owned, skip_buggify)
            && let Err(error) = self.publish_catalog(writer_epoch).await
        {
            tracing::warn!(code = %error.code.name, "The catalog-only publish after a publication did not finish; key reclamation retries it");
        }
        Ok(decision)
    }

    /// Borrow the checked pages for this decision only. Restore the durable head even on refusal.
    fn redecide_publication(
        &mut self, request: PublicationRequest, resident: &HeadState, at: Version, compaction_horizon: Timestamp,
    ) -> Result<Decision> {
        let kernel = rtdb_tx::request::Request::Publication(request);
        let cut = resident.cut();
        let writer = self.database.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let previous = writer.pipeline.durable().head().clone();
        writer.pipeline.rebase_acknowledged(resident.clone())?;
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let context = rtdb_tx::decide::DecisionContext::for_kernel(
            rtdb_tx::transact::Frame::at(at),
            Timestamp::MIN,
            compaction_horizon,
            &claims,
        );
        let ordered = writer.pipeline.decide_kernel(
            &kernel, &rtdb_fold_persisted::persisted::ReadSet::empty(cut), context, None, rtdb_catalog::StagingRoom::UNBOUNDED,
        );
        writer.pipeline.rebase_acknowledged(previous)?;
        match ordered? {
            crate::speculation::SpeculationDecision::Publication(decision) => Ok(decision),
            _ => Err(super::writer::order_error("Publication dispatch produced a non-publication decision")),
        }
    }

    /// Flushes until `image_complete` holds, then publishes a root covering the first publication.
    /// Admission refuses new batches with `rtdb/parking` until this returns.
    pub async fn park(&mut self) -> Result<Parked> {
        let writer_epoch = self.database.prepare_park().await?;
        self.database.seat_lifecycle().begin_parking()?;
        let parked = self.park_as(writer_epoch).await;
        self.database.seat_lifecycle().end_parking(false);
        parked
    }

    async fn park_as(&mut self, writer_epoch: AppendAuthority) -> Result<Parked> {
        let (publish_at, root) = self.run_drain(writer_epoch, drain_run::Why::Park).await?;
        let (frontier, through, root) = root.ok_or_else(misplaced_drain_step)?;
        let (_, due) = self.database.erasure().due_report(false, Disposition::Parked).await?;
        Ok(Parked { frontier, through, root, publish_at, due })
    }

    /// Carries out the steps of [`drain_run`]. Answers where the root was published, and for a park its frontier, the record that
    /// it covers and its object.
    async fn run_drain(&mut self, writer_epoch: AppendAuthority, why: drain_run::Why) -> Result<(Lsn, Option<(Version, Lsn, ObjectRef)>)> {
        use drain_run::{Ask, Refusal, Told};
        let Ok((end, _)) = drive(lent(drain_run::begin(why), &mut *self), |(ask, writer)| async move {
            let told = match ask {
                Ask::Flush => writer.flush_as(writer_epoch, Trigger::Park).await.map(|at| Told::Flushed(at.is_some())),
                Ask::Look => writer.database.require_prefix().map(|state| Told::Rooted(state.root_publishes.is_some())),
                Ask::Found => writer.publish_current_root(writer_epoch).await.map(|_| Told::Done),
                Ask::Catch => writer.publish_catalog(writer_epoch).await.map(|_| Told::Done),
                Ask::Judge => writer.parked_head().map(Told::Judged),
                Ask::Publish => writer.publish_current_root(writer_epoch).await.map(|at| Told::Published(at.0)),
                Ask::Confirm { at } => writer.confirm_root(at),
                Ask::Arm { .. } => {
                    writer.database.flush_read().arm_collect().await;
                    Ok(Told::Done)
                }
                Ask::Drop { .. } => writer.drop_covered_segments(writer_epoch).await.map(|()| Told::Done),
                Ask::Collect { .. } => {
                    writer.database.flush_read().collect_or_warn().await;
                    Ok(Told::Done)
                }
            };
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), writer))
        }).await;
        let refused = |why: &'static str| Anomaly::from_code(crate::errors::PARKING, why);
        end.map(|(at, root)| (Lsn(at), root)).map_err(|refusal| match refusal {
            Refusal::Failed(error) => error,
            Refusal::Unflushed { left, spent } => self.unflushed(left, spent),
            Refusal::NoRoot => refused("The database has no published root to park on"),
            Refusal::Moved => refused("The catalog moved past its newest root"),
            Refusal::Unapplied => Anomaly::from_code(crate::errors::PARKED_ROOT_UNAPPLIED, "The parked root did not apply"),
            Refusal::Withheld => withheld_from_park(),
            Refusal::Stray => misplaced_drain_step(),
        })
    }

    /// Flushes until nothing waits, for a park or for a root through the head. Answers whether anything was flushed.
    pub(super) async fn flush_down(&mut self, writer_epoch: AppendAuthority) -> Result<bool> {
        let mut flushes = 0;
        while self.flush_as(writer_epoch, Trigger::Park).await?.is_some() {
            flushes += 1;
            if turn_step::flushes_spent(flushes, drain_run::FLUSHES) {
                let left = self.parked_head()?;
                if let ParkCheck::Unflushed = park_check(left) { return Err(self.unflushed(left, true)); }
                break;
            }
        }
        Ok(flushes > 0)
    }

    /// Tells whoever wants a root through the whole head what `left` of the head still waits, and in which tables.
    fn unflushed(&self, left: ParkedHead, spent: bool) -> Anomaly {
        let waits: Vec<&str> = [(left.rows_wait, "rows"), (left.times_wait, "commit times"), (left.cutting, "an unfinished cut")]
            .into_iter().filter_map(|(waits, what)| waits.then_some(what)).collect();
        let waits = waits.join(", ");
        let flushed = if spent {
            format!("The head did not get empty in {} flushes, so something in this writer goes on writing", drain_run::FLUSHES + 1)
        } else {
            "The last flush found nothing to flush, but the head is not empty".to_owned()
        };
        let tables: Vec<String> = self.database.require_prefix().map_or_else(|_| Vec::new(), |state| {
            state.transactions.head().live().last_writes().keys().take(8).map(ToString::to_string).collect()
        });
        Anomaly::from_code(crate::errors::PARKING, format!("No root can hold the whole head yet. {flushed}. In no file yet: {waits}"))
            .with_context("tables", tables.into())
    }

    fn parked_head(&self) -> Result<ParkedHead> {
        let state = self.database.require_prefix()?;
        let head = state.transactions.head();
        Ok(ParkedHead {
            rows_wait: !head.live().last_writes().is_empty(), times_wait: !head.live().batch_times().is_empty(), cutting: state.cut.is_some(),
            root: state.root_publishes.as_ref().map(|(_, newest)| NewestImage {
                complete: head.catalog().image_complete(newest.root_publish.frontier), current: state.names_newest_root(),
            }),
        })
    }

    fn confirm_root(&self, at: u64) -> Result<drain_run::Told<(Version, Lsn, ObjectRef), Anomaly>> {
        let newest = self.database.require_prefix()?.root_publishes.as_ref().map(|(_, newest)| newest);
        Ok(drain_run::Told::Confirmed {
            root: newest.filter(|newest| newest.at.0 == at)
                .map(|newest| (newest.root_publish.frontier, Lsn(newest.root_publish.through.0), newest.root)),
            withheld: self.database.withheld_root().is_some(),
        })
    }

    /// Before a park cuts the root its Cold head publishes: where erase jobs are still owed, publishes a root whose
    /// append arms them. No commit waits for a park, so a job that is not armed for certain runs here, and one more root names
    /// what it left. The park is refused while a job neither ran nor is armed, since the Cold head would publish the files it
    /// owes and the mark would go with this writer.
    pub(super) async fn cover_before_park(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let cut = &self.database.flush_cut;
        if parks_as_it_is(cut.unrooted.is_some(), cut.sketches_dropped, self.database.withheld_root().is_some()) { return Ok(()); }
        self.publish_current_root(writer_epoch).await?;
        if let Some(root) = self.database.withheld_root() {
            match self.database.erasure_work().cover_while_nobody_waits(root).await {
                Ok(()) => { self.publish_current_root(writer_epoch).await?; }
                Err(error) => tracing::error!(code = %error.code, database = %self.database.options.database,
                    "An erase job that the newest root owes failed before the park"),
            }
        }
        self.require_covered_root()
    }

    fn require_covered_root(&self) -> Result<()> {
        if self.database.withheld_root().is_none() { return Ok(()); }
        Err(withheld_from_park())
    }

    /// Publishes the head's catalog as a new root through the head, when no rows wait to flush and the catalog has moved
    /// past the newest root, or that root is withheld or its object was found damaged. With no write to flush, an idle
    /// database names a published rewrite, or replaces such a root, only so.
    pub(super) async fn publish_catalog(&mut self, writer_epoch: AppendAuthority) -> Result<Option<Lsn>> {
        if !self.catalog_due(writer_epoch)? { return Ok(None); }
        let at = self.publish_current_root(writer_epoch).await?;
        self.drop_covered_segments(writer_epoch).await?;
        Ok(Some(at))
    }

    fn catalog_due(&self, writer_epoch: AppendAuthority) -> Result<bool> {
        let state = self.database.require_prefix()?;
        let head = state.transactions.head();
        let settled = self.database.flush_read().settled_for_flush(writer_epoch)?;
        let (rows_wait, times_wait) = (!head.live().last_writes().is_empty(), !head.live().batch_times().is_empty());
        if !may_cut_catalog(settled, state.cut.is_some(), rows_wait, times_wait) { return Ok(false); }
        let Some((_, newest)) = &state.root_publishes else {
            return Ok(first_root_due(
                state.forked.is_some(), self.database.withheld_root().is_some(), state.head.0, state.floor.0,
            ));
        };
        self.root_falls_behind(state, newest)
    }

    /// Whether the catalog at the head needs another root than `newest`.
    fn root_falls_behind(&self, state: &Committed, newest: &RootPublished) -> Result<bool> {
        let head = state.transactions.head();
        // When a sealed predecessor segment ends past the newest root (e.g. its tail holds
        // the prior RootPublish/CoverRoot records), publishing a covering catalog root at
        // the predecessor's end allows `drop_covered_segments` to drop that segment and
        // prune its obsolete base from `RootRegister`, unblocking reclamation on idle DBs.
        let drop_limit = self.database.drop_limit()?;
        let uncovered_tail = self.database.db_log.seat().is_some_and(|seat| {
            let stand = seat.stand();
            let end = stand.segment.genesis.predecessor_end();
            leaves_tail(!stand.tail.is_empty(), end.0, newest.root_publish.through.0, drop_limit.0, state.head.0)
        });
        let judged = idle_root(NewestRoot {
            complete: head.catalog().image_complete(newest.root_publish.frontier),
            withheld: self.database.withheld_root().is_some(),
            current: state.names_newest_root(),
                    leaves_tail: uncovered_tail,
                    lapsed_turn: !self.database.leaves_lapses() && self.database.holds_lapsed_turn()?,
                    unusable: self.database.unnamed_root == Some(newest.at)
                        || self.database.damaged_root == Some(registered(&newest.root_publish)),
        });
        match judged {
            IdleRoot::Behind => return Ok(false),
            IdleRoot::Stands => return Ok(rtdb_effects::buggify!("writer.flush.force_catalog_due", 50_000)),
            IdleRoot::Replace => {}
        }
        Ok(true)
    }

    /// Drops each rolled segment the newest root's checkpoint covers: nothing reads the log below the newest root, since
    /// a Store watch reads its changes from the roots and the fold. Log retention alone: collection protects only the
    /// newest root's files (IDEAL §1).
    pub async fn drop_covered_segments(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        self.drop_seated_segments(writer_epoch).await
    }

    fn segment_scan(&self) -> Result<SegmentScan> {
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        Ok(SegmentScan {
            continuing_sweep: self.database.residual_sweep.is_some(),
            log: seat.log.clone(), store: Arc::clone(&self.database.store), segment: seat.segment().id,
            published: self.database.require_prefix()?.newest_root().map(|root| (root.at, root.root)),
            covering: SegmentScan::covering(self.database.require_prefix()?),
        })
    }

    pub(super) async fn drop_seated_segments(&mut self, writer_epoch: AppendAuthority) -> Result<()> {
        let evidence = self.segment_scan()?.prepare().await?;
        self.drop_prepared_segments(writer_epoch, evidence).await
    }

    pub(super) async fn drop_prepared_segments(
        &mut self, writer_epoch: AppendAuthority, evidence: SegmentEvidence,
    ) -> Result<()> {
        // The journal can fail independently of the fresh sweep. Let the sweep
        // process writer authority. Only a permanent refusal takes precedence
        // over a fresh routing or fencing error.
        let permanent = evidence.resumed.as_ref().err()
            .filter(|error| error.retry() == rtdb_value::error::Retry::Never).cloned();
        self.sweep_prepared_segments(writer_epoch, evidence).await.map_err(|error| permanent.unwrap_or(error))
    }

    async fn sweep_prepared_segments(
        &mut self, writer_epoch: AppendAuthority, evidence: SegmentEvidence,
    ) -> Result<()> {
        self.database.flush_read().require_settled_root(writer_epoch)?;
        self.database.seat_lifecycle().release_read_segments().await?;
        let continuing = self.database.residual_sweep.take();
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let SegmentEvidence { segment, published, coverage, settled, resumed } = evidence;
        if seat.segment().id != segment || self.database.require_prefix()?.newest_root().map(|root| (root.at, root.root)) != published {
            return resumed;
        }
        CollectionRecords::new(self.database.store.as_ref()).recover_segment_leases(&seat.log).await?;
        if let Some(mut sweep) = continuing {
            let stand = seat.stand();
            let current = match coverage.as_ref() {
                Some(current) => Some(current.checkpoint()),
                None => match &stand.tail.first().unwrap_or(&stand.segment).genesis.predecessor {
                    logkeeper_contract::Predecessor::Checkpoint(cp) => Some(cp.as_ref()),
                    _ => None,
                },
            };
            let same_root = current == Some(sweep.basis.checkpoint());
            if goes_on(sweep.epoch == writer_epoch.epoch, sweep.auth.head_segment() == segment, same_root)
                && sweep.advance(self.database).await?
            {
                self.database.residual_sweep = Some(sweep);
            }
            return resumed;
        }
        seat.writer.forget(&settled);
        use rtdb_log::segment_log::DropCoveredError;
        let stand = seat.stand();
        let floor_before = stand.floor();
        // A deferred park uses the same predecessor probe and oldest-first
        // sweep as every other covered segment. Its checkpoint remains usable
        // before the woken writer publishes its first root.
        let seat_db = self.database.db_log.seat().ok_or_else(no_writer)?.log.db.clone();
        let parked_fallback_checkpoint = match &stand.tail.first().unwrap_or(&stand.segment).genesis.predecessor {
            logkeeper_contract::Predecessor::Checkpoint(cp) if cp.db.same_database(&seat_db) => Some(cp.as_ref()),
            _ => None,
        };
        let records = CollectionRecords::new(self.database.store.as_ref());
        let root_register = records.read_root_register(self.database.options.database).await?;
        let carried = coverage;
        let published_reference = match (carried.as_ref(), root_register.as_ref()) {
            (Some(published), Some(register)) => published.published_reference(register),
            _ => None,
        };
        let sealed = parked_fallback_checkpoint
            .map(|seal| root_register.as_ref().is_some_and(|register| register.selects_seal(seal)));
        let coverage = match rests_on(carried.as_ref().map(|_| published_reference.is_some()), sealed) {
            Rest::Root => carried.as_ref().map(PublishedCheckpoint::checkpoint),
            Rest::Seal => parked_fallback_checkpoint,
            Rest::Nothing => None,
        };
        let Some(coverage) = coverage else { return resumed };
        let protected_bases: BTreeSet<_> = root_register.iter()
            .flat_map(|register| register.root_published())
            .map(|(through, _)| Lsn(through))
            .collect();
        let boundaries: Vec<_> = stand.tail.iter().skip(1).chain(std::iter::once(&stand.segment))
            .take(stand.tail.len())
            .map(|segment| segment.genesis.predecessor_end())
            .map(|end| Boundary { end: end.0, protected: protected_bases.contains(&end) })
            .collect();
        let drop_limit = Lsn(drop_end(coverage.through.0, self.database.drop_limit()?.0));
        // The new floor needs a protected basis at its own predecessor only, whatever the earlier boundaries hold.
        let through = drop_through(published_reference.is_some(), &boundaries, drop_limit.0).map(Lsn);
        let tail_ids: BTreeSet<_> = stand.tail.iter().map(|segment| segment.id).collect();
        let retirements = records.segment_retirements(self.database.options.database).await?;
        let has_extra_outstanding = retirements.iter().any(|(segment, record)| {
            let in_tail = tail_ids.contains(&logkeeper_contract::SegmentId(segment.as_u128()));
            owed_outside(record.state.deadline().is_some(), in_tail, record.extent.end, drop_limit.0)
        });
        let immediate_pred = immediate_covered_predecessor(&stand, &seat_db);
        let check_purged_barrier = immediate_pred.is_some_and(|(pred_id, pred_base, pred_end)| {
            flush_step::owes_barrier(pred_end, drop_limit.0, rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                &retirements, uuid::Uuid::from_u128(pred_id.0), pred_base, pred_end,
            ))
        });
        if !plan_step::drop_pass_needed(through.is_some(), has_extra_outstanding, check_purged_barrier) {
            return resumed;
        }
        if seat.log.scoped_heads().is_some() {
            let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
            self.database.require_settled_restore(&observed)?;
        }
        let trimmed = match carried.as_ref() {
            Some(published) => published.trim_evidence(),
            None => TrimEvidence::Parked(coverage.clone()),
        };
        let descriptions = super::cut_evidence::segment_descriptions(self.database.store.as_ref(), &self.database.options);
        let unheld = descriptions.source(&seat.log);
        let decided = self.database.write_view().trim_decision(&seat.log, trimmed, &unheld).await?;
        let basis = &match decided {
            Ok(basis) => basis,
            // The records stay under this root for good. A root cut now lies in the head's own segment, which names it.
            Err(TrimRefusal::Unnamed) if carried.is_some() => {
                self.database.unnamed_root = published.map(|(at, _)| at);
                return resumed;
            }
            Err(refusal) => return Err(super::cut_evidence::records_kept(refusal)),
        };
        let drop_limit = basis.limit(drop_limit);
        // An unreachable log fails only the drop, which the next flush retries: it fences nothing, so the writer stays.
        let result: std::result::Result<(Pass, Option<ResidualSweep>), DropCoveredError> = {
            let database = &*self.database;
            let port = SweepPort {
                database, writer_epoch, records: &records, stand: &stand, basis, coverage, drop_limit, through,
                published_reference: published_reference.as_ref(), register: root_register.as_ref(), parked: parked_fallback_checkpoint,
                log: &database.db_log.seat().ok_or_else(no_writer)?.log,
                descriptions, unheld: &unheld,
                walk: DownwardWalk::below(&stand), extents: BTreeMap::new(), described: None, clearing: None,
            };
            let Ok((end, port)) = drive(
                lent(segment_sweep::begin(drop_limit.0, check_purged_barrier, through.is_some()), port),
                |(ask, mut port)| async move {
                    let told = port.answer(ask).await.unwrap_or_else(segment_sweep::Told::Failed);
                    Ok::<_, Infallible>((told, port))
                },
            ).await;
            end.map(|pass| (pass, port.clearing)).map_err(|refusal| match refusal {
                segment_sweep::Refusal::Failed(error) => error,
                segment_sweep::Refusal::Disordered => DropCoveredError::Evidence(Anomaly::from_code(crate::errors::FLUSH,
                    "The journal of the segment drops was not read oldest first")),
                segment_sweep::Refusal::Stray => DropCoveredError::Evidence(Anomaly::from_code(crate::errors::FLUSH,
                    "A step of the segment drops answered another one")),
            })
        };
        drop(unheld);
        match result {
            Ok((Pass::Clearing, clearing)) => {
                self.database.residual_sweep = clearing;
                return resumed;
            }
            Ok((Pass::Over { .. }, _)) => {}
            Err(DropCoveredError::Evidence(error)) => return Err(error),
            Err(DropCoveredError::Log(rtdb_log::SegmentLogError::Unavailable)) => {
                return Err(rtdb_log::segment_log::segment_log_error(rtdb_log::SegmentLogError::Unavailable));
            }
            Err(DropCoveredError::Log(error)) => return Err(self.database.writes().drop_refused(error)),
        }
        resumed?;
        self.database.refresh().await?;
        if flush_step::floor_rose(floor_before.0, self.database.db_log.seat().map(|seat| seat.stand().floor().0)) {
            self.database.flush_read().register_roots(writer_epoch, None).await?;
        }
        Ok(())
    }
}

/// How far a pass went down below the writer's tail, and what it found on the way.
struct DownwardWalk {
    /// The oldest segment that the walk reached.
    oldest: logkeeper_contract::SegmentRef,
    live: Vec<logkeeper_contract::SegmentRef>,
    tombstoned: Vec<logkeeper_contract::SegmentRef>,
    /// Each segment that the walk opened and whose key was not destroyed, by its id.
    opened: BTreeMap<u128, (logkeeper_contract::SegmentRef, rtdb_log::SegmentKeyState)>,
    /// What the last look found, until the walk goes down to it.
    found: Option<(rtdb_reclaim_ledger::collection::SegmentExtent, rtdb_log::SegmentRetirementProbe)>,
}

impl DownwardWalk {
    fn below(stand: &rtdb_log::seat::Stand) -> Self {
        let mut live = stand.tail.clone();
        live.push(stand.segment.clone());
        Self {
            oldest: stand.tail.first().unwrap_or(&stand.segment).clone(), live,
            tombstoned: Vec::new(), opened: BTreeMap::new(), found: None,
        }
    }

    fn found(&self) -> std::result::Result<rtdb_reclaim_ledger::collection::SegmentExtent, rtdb_log::segment_log::DropCoveredError> {
        self.found.as_ref().map(|(extent, _)| *extent).ok_or_else(misplaced_step)
    }

    fn descend(&mut self) {
        use rtdb_log::SegmentRetirementProbe;
        match self.found.take() {
            Some((_, SegmentRetirementProbe::Tombstoned { opened: Some(older) })) => {
                self.tombstoned.push(older.clone());
                self.oldest = older;
            }
            Some((_, SegmentRetirementProbe::Undropped { segment: older, key })) => {
                self.live.push(older.clone());
                self.opened.insert(older.id.0, (older.clone(), key));
                self.oldest = older;
            }
            _ => {}
        }
    }
}

fn misplaced_step() -> rtdb_log::segment_log::DropCoveredError {
    rtdb_log::segment_log::DropCoveredError::Evidence(
        Anomaly::from_code(crate::errors::FLUSH, "A step of the segment drops names a segment that nobody read"))
}

fn misplaced_drain_step() -> Anomaly {
    Anomaly::from_code(crate::errors::FLUSH, "A step of writing the head down answered another one")
}

fn withheld_from_park() -> Anomaly {
    Anomaly::from_code(crate::errors::PARKING, "The erase jobs of the newest root neither ran nor could be armed; park again once they do")
}

/// A step of a derived publication was asked before the one that it stands on.
fn misplaced_derived_step() -> Anomaly {
    Anomaly::from_code(crate::errors::FLUSH, "A step of the derived publication came before the one that it needs")
}

/// A job as the catalog judged it, on the head that its append starts from.
struct JudgedJob {
    resident: HeadState,
    cold: Option<rtdb_catalog::ColdReplacement>,
    sectioned: Option<rtdb_catalog::ColdSuccessor>,
    keys: Vec<ObjectKey>,
    planned: rtdb_fold_core::erasure::LedgerMark,
    upload_expires: u64,
}

/// The files of a derived job on their way to the log.
enum DerivedFiles {
    Unread,
    Prepared(Result<FileRecords>),
    Stored(Stored<FileRecords>),
    Leased(PublishableNow<FileRecords>),
}

/// Carries out the steps of [`derived_run`], which decides every one of them.
struct DerivedPort<'a, 'w> {
    writer: &'a mut FlushWriter<'w>,
    epoch: Option<AppendAuthority>,
    prepared: Option<PreparedPublication>,
    judged: Option<JudgedJob>,
    files: DerivedFiles,
}

impl DerivedPort<'_, '_> {
    async fn answer(&mut self, ask: derived_run::Ask) -> Result<derived_run::Told<Decision, Anomaly>> {
        use derived_run::{Ask, Told};
        Ok(match ask {
            Ask::Place => {
                self.writer.database.refresh().await?;
                let (writer_epoch, successor) = self.writer.database.flush_read().publication_order()?;
                self.epoch = Some(writer_epoch);
                Told::Placed(successor.0)
            }
            Ask::Resolve { .. } => {
                // A job applies its own database's ledger whole, so the mark has to reach the newest erase before its files do.
                self.writer.database.erasure_work().finish_owed_erasure().await?;
                self.writer.database.erasure_work().hold_family_closure().await?;
                self.writer.database.erasure_work().require_family_resolved()?;
                Told::Done
            }
            Ask::Confirm { .. } => Told::Placed(self.writer.database.flush_read().publication_order()?.1.0),
            Ask::Judge { at } => self.judge(at)?,
            Ask::Check { at } => Told::Stored(self.check(at)?),
            Ask::Lateness => {
                let expires = self.judged()?.upload_expires;
                Told::Outlasts(self.writer.database.flush_read().has_upload_lease_margin(expires).await?)
            }
            // Once the tail has the claim it protects the objects, even if the final ledger read stalls.
            Ask::Claim { at } => {
                let database = &*self.writer.database;
                CollectionRecords::new(database.store.as_ref())
                    .claim_log_tail(database.options.database, Lsn(at), &self.judged()?.keys).await?;
                Told::Done
            }
            Ask::Lease { .. } => Told::Outlasts(self.lease().await?),
            Ask::Ledgers { .. } => {
                let descent = self.writer.database.require_prefix()?.transactions.head().meta.descent();
                Told::Overtaken(self.writer.database.ledger_overtaken(descent, &self.judged()?.planned).await?)
            }
            Ask::Append { .. } => {
                self.append().await?;
                Told::Done
            }
        })
    }

    fn epoch(&self) -> Result<AppendAuthority> { self.epoch.ok_or_else(misplaced_derived_step) }

    fn judged(&self) -> Result<&JudgedJob> { self.judged.as_ref().ok_or_else(misplaced_derived_step) }

    fn judge(&mut self, at: u64) -> Result<derived_run::Told<Decision, Anomaly>> {
        let writer_epoch = self.epoch()?;
        let prepared = self.prepared.take().ok_or_else(misplaced_derived_step)?;
        let database = &*self.writer.database;
        let state = database.require_prefix()?;
        let at = state.stream.version(Lsn(at))?;
        let compaction_horizon = database.flush_read().compaction_horizon()?;
        let exact = prepared.predecessor.matches(state.transactions.head(), state.head, at);
        let resident = prepared.resident(database, writer_epoch, exact)?;
        let PreparedPublication { request, keys, files, planned, horizon, decision, upload_expires, .. } = prepared;
        let cold = request.record().cold_replacement().cloned();
        let sectioned = request.record().cold_successor().cloned();
        let lacks_sketches = plan_step::lacks_absorbed_sketches(
            request.record().absorbs_erase_rewrite(),
            resident.catalog().absorbed_sketches(request.record()).is_some(),
        );
        let decision = if keeps_judgement(exact, horizon.0, compaction_horizon.0)
            && !rtdb_effects::buggify!("writer.flush.force_redecide_publication", 150_000)
        {
            decision?
        } else {
            self.writer.redecide_publication(request.clone(), &resident, at, compaction_horizon)?
        };
        // The builder read the files under rows or reasons this catalog does not hold, so none of its files is published.
        if let Decision::Unaccounted { name, recorded, read } = decision {
            return Err(rtdb_maintenance::UnaccountedFile::refuse_record(resident.catalog(), request.record(), name, recorded, read));
        }
        let root = self.planning_root(cold.as_ref());
        self.judged = Some(JudgedJob { resident, cold, sectioned, keys, planned, upload_expires });
        self.files = DerivedFiles::Prepared(files);
        Ok(derived_run::Told::Judged { applied: decision == Decision::Applied, answer: decision, lacks_sketches, root })
    }

    /// The root that an offload was planned at, against the one that a job is planned at now.
    fn planning_root(&self, cold: Option<&rtdb_catalog::ColdReplacement>) -> PlanningRoot {
        let Some(cold) = cold else { return PlanningRoot::Unbound };
        match self.writer.database.flush_read().job_root() {
            None => PlanningRoot::Unknown,
            Some(root) if root.planned() == cold.root => PlanningRoot::Same,
            Some(_) => PlanningRoot::Moved,
        }
    }

    /// Checks the archive of an offload against the head that its append starts from.
    fn check_offload(&self) -> Result<()> {
        let JudgedJob { resident, cold, .. } = self.judged()?;
        let Some(cold) = cold else { return Ok(()) };
        resident.check_cold_archive(cold)?;
        // A raise ordered after the plan can reach the versions of these runs, and no rewrite takes them out of the archive.
        if resident.meta.raised_floor().is_some_and(|raised| !cold.summary.holds_none_below(raised.time)) {
            return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN,
                "The history floor was raised past a run of this cold offload. Replan at a fresh root"));
        }
        Ok(())
    }

    /// Answers whether each object of the record is stored. The checks before that read the head and the record alone.
    fn check(&mut self, at: u64) -> Result<bool> {
        let writer_epoch = self.epoch()?;
        let at = self.writer.database.require_prefix()?.stream.version(Lsn(at))?;
        let database = self.writer.database.db_log.database_id();
        let DerivedFiles::Prepared(files) = std::mem::replace(&mut self.files, DerivedFiles::Unread) else {
            return Err(misplaced_derived_step());
        };
        self.check_offload()?;
        let JudgedJob { resident, sectioned, upload_expires, .. } = self.judged()?;
        // Unlike an offload, a cold manifest's successor reads nothing at its planning root that the ordered head does
        // not check again here: the exact predecessor summary and a restore after the root's frontier. Its sections
        // were derived under the planning ledger, which the last read of the ledgers checks. It stays valid across roots.
        if let Some(cold) = sectioned {
            resident.check_cold_successor(cold)?;
        }
        // A worker's object can be collected once its lease lapsed. Its record is then planned again, not appended.
        let files = match files {
            Ok(files) => files,
            Err(error) if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)) => return Ok(false),
            Err(error) => return Err(error),
        }.claimed(Claim { database, epoch: writer_epoch.epoch, expires: *upload_expires });
        // The prepared pages are pinned on this resident head, and the append takes this very encoding.
        for sections in files.named().entries() {
            resident.step_opening(at, &prepared_publication(sections)?)?;
        }
        self.files = DerivedFiles::Stored(files);
        Ok(true)
    }

    /// Whether the claim on the uploads still outlasts an append, and covered every write of the tail's claim.
    async fn lease(&mut self) -> Result<bool> {
        let expires = self.judged()?.upload_expires;
        let DerivedFiles::Stored(files) = std::mem::replace(&mut self.files, DerivedFiles::Unread) else {
            return Err(misplaced_derived_step());
        };
        let Some(files) = self.writer.database.flush_read().publishable(files).await?
            .filter(|_| !(expires > 0 && rtdb_effects::buggify!("writer.flush.short_upload_lease_margin", 40_000)))
        else {
            return Ok(false);
        };
        self.files = DerivedFiles::Leased(files);
        Ok(true)
    }

    async fn append(&mut self) -> Result<()> {
        let writer_epoch = self.epoch()?;
        let JudgedJob { resident, planned, .. } = self.judged.take().ok_or_else(misplaced_derived_step)?;
        let DerivedFiles::Leased(files) = std::mem::replace(&mut self.files, DerivedFiles::Unread) else {
            return Err(misplaced_derived_step());
        };
        let database = &mut *self.writer.database;
        database.seat.phase.ready_mut().ok_or_else(no_writer)?.transactions.rebase(resident)?;
        database.writes().append_files(writer_epoch, files).await?;
        database.erasure_work().masked_under(&planned);
        Ok(())
    }
}

/// Carries out the steps of [`segment_sweep`], which decides every one of them.
struct SweepPort<'a> {
    database: &'a WriterCore,
    writer_epoch: AppendAuthority,
    log: &'a rtdb_log::DatabaseLog,
    records: &'a CollectionRecords<'a>,
    descriptions: rtdb_reclaim_ledger::segment_description::SegmentDescriptions<'a>,
    unheld: &'a dyn logkeeper_contract::UnheldSource,
    stand: &'a rtdb_log::seat::Stand,
    basis: &'a rtdb_log::TrimBasis,
    coverage: &'a logkeeper_contract::Checkpoint,
    published_reference: Option<&'a logkeeper_contract::RootReference>,
    register: Option<&'a rtdb_reclaim_ledger::collection::RootRegister>,
    /// The checkpoint of the park that this writer woke from.
    parked: Option<&'a logkeeper_contract::Checkpoint>,
    drop_limit: Lsn,
    through: Option<Lsn>,
    walk: DownwardWalk,
    /// The extent of each row that the journal showed.
    extents: BTreeMap<u128, rtdb_reclaim_ledger::collection::SegmentExtent>,
    /// The segment of the row whose turn it is, as it was described.
    described: Option<logkeeper_contract::SegmentRef>,
    clearing: Option<ResidualSweep>,
}

type SweepAnswer = std::result::Result<
    segment_sweep::Told<rtdb_log::segment_log::DropCoveredError>, rtdb_log::segment_log::DropCoveredError,
>;

impl SweepPort<'_> {
    async fn answer(&mut self, ask: segment_sweep::Ask) -> SweepAnswer {
        use rtdb_log::segment_log::{DropCoveredError, DropDisposition};
        use logkeeper_contract::Refusal;
        use segment_sweep::{Ask, Description, Told};
        let (database, log, records) = (self.database, self.log, self.records);
        let uuid = |segment: u128| uuid::Uuid::from_u128(segment);
        Ok(match ask {
            Ask::Look => Told::Below(self.look().await.map_err(DropCoveredError::Evidence)?),
            Ask::Journal(span) => {
                records.record_outstanding_segment_drop(log.database(), uuid(span.segment), self.walk.found()?)
                    .await.map_err(DropCoveredError::Evidence)?;
                Told::Done
            }
            Ask::Settle(span) => {
                // A home that doesn't confirm the tombstone yet leaves the row to a later pass.
                records.settle_observed_tombstone(log, logkeeper_contract::SegmentId(span.segment), self.walk.found()?)
                    .await.map_err(DropCoveredError::Evidence)?;
                Told::Done
            }
            Ask::Descend(_) => {
                self.walk.descend();
                Told::Done
            }
            Ask::Tiled(span) => {
                let retirements = records.segment_retirements(log.database()).await.map_err(DropCoveredError::Evidence)?;
                Told::Tiled(rtdb_reclaim_ledger::collection::journal_tiles_predecessor_prefix(
                    &retirements, uuid(span.segment), span.base, span.end,
                ))
            }
            Ask::Clear(span) => Told::Cleared(self.clear(span).await.map_err(DropCoveredError::Evidence)?),
            Ask::List => {
                let outstanding = records.outstanding_segment_drops(log.database()).await.map_err(DropCoveredError::Evidence)?;
                self.extents = outstanding.iter().map(|(segment, record)| (segment.as_u128(), record.extent)).collect();
                Told::Rows(outstanding.iter().map(|(segment, record)| Row {
                    span: Span { segment: segment.as_u128(), base: record.extent.base, end: record.extent.end },
                    settled: record.state.deadline().is_some(),
                    in_tail: self.stand.tail.iter().any(|held| held.id.0 == segment.as_u128()),
                }).collect())
            }
            Ask::Key(span) => self.key(span).await?,
            Ask::Describe(span, how) => {
                let id = logkeeper_contract::SegmentId(span.segment);
                let described = match how {
                    JournalledDrop::Checkpoint =>
                        self.descriptions.checkpoint(log, self.coverage, self.unheld).await,
                    JournalledDrop::Recorded => self.descriptions.recorded(log, id, Lsn(span.base), Lsn(span.end), self.unheld).await,
                    JournalledDrop::Walked | JournalledDrop::Follow | JournalledDrop::Stop => Ok(self.described.take()),
                };
                // Only an answer says that nobody describes the segment. Its key may be destroyed since, and the run follows it.
                self.described = match described {
                    Ok(described) => described,
                    Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed) => None,
                    Err(error @ (Refusal::Unreachable | Refusal::Busy | Refusal::KeyUnavailable)) => {
                        tracing::warn!(database = %log.database(), segment = %span.segment, code = %rtdb_log::log_error(error).code.name,
                            "The segment description is unavailable. A later pass will retry it");
                        return Ok(Told::Described(Description::Unread));
                    }
                    Err(error) => return Err(DropCoveredError::Evidence(rtdb_log::log_error(error))),
                };
                let own = self.described.as_ref().is_some_and(|described| {
                    describes(span, described.id.0, described.db().same_database(&log.db), described.genesis.base.0)
                });
                Told::Described(if own { Description::Own } else { Description::Absent })
            }
            Ask::Send(span) => Told::Went(self.send(span).await? == DropDisposition::Dropped),
            Ask::Follow(span) => {
                let extent = self.extents.get(&span.segment).copied().ok_or_else(misplaced_step)?;
                let followed = records.reconcile_segment_drop_if_tombstoned(log, logkeeper_contract::SegmentId(span.segment), extent)
                    .await.map_err(DropCoveredError::Evidence)?;
                Told::Went(followed == DropDisposition::Dropped)
            }
            Ask::Tail => {
                let (coverage, basis, writer_epoch, ledger) = (self.coverage, self.basis, self.writer_epoch, records);
                let unheld = self.unheld;
                let roots: &dyn logkeeper_contract::RootFetch = database.options.parent_roots.as_ref();
                let dropped = match self.through {
                    Some(through) => database.db_log.drop_covered(coverage, through, |segment, end| async move {
                        ledger.drop_journalled_segment(log, &segment, end, basis, roots, unheld, || async {
                            let writes = database.write_view();
                            writes.keep_segment_evidence(writer_epoch, log, &segment, end).await?;
                            writes.puncture_segment_records(log, &segment, end, basis, unheld).await
                        }).await
                    }).await,
                    None => Ok(()),
                };
                dropped?;
                Told::Done
            }
        })
    }

    async fn look(&mut self) -> Result<Below> {
        use rtdb_log::SegmentRetirementProbe;
        use rtdb_reclaim_ledger::collection::SegmentExtent;
        let Some((id, base, end)) = immediate_local_predecessor(&self.walk.oldest, &self.log.db) else { return Ok(Below::Nothing) };
        let probed = match &self.walk.oldest.genesis.predecessor {
            logkeeper_contract::Predecessor::Checkpoint(parked) => self.descriptions.probe_parked(
                self.log, parked, self.database.options.parent_roots.as_ref(), self.unheld,
            ).await,
            _ => self.descriptions.probe_predecessor(self.log, &self.walk.oldest, self.unheld).await,
        }.map_err(rtdb_log::log_error)?;
        let Some(probe) = probed else { return Ok(Below::Nothing) };
        let (segment, extent) = match &probe {
            SegmentRetirementProbe::Tombstoned { opened: Some(older) } | SegmentRetirementProbe::Undropped { segment: older, .. } =>
                (older.id, SegmentExtent::fenced(&older.genesis, Lsn(end))),
            SegmentRetirementProbe::Tombstoned { opened: None } | SegmentRetirementProbe::Unresolved { .. } =>
                (id, SegmentExtent { base, end, begins_log: false, predecessor: None }),
        };
        let span = Span { segment: segment.0, base: extent.base, end: extent.end };
        let below = match &probe {
            SegmentRetirementProbe::Tombstoned { opened } => Below::Gone { span, opened: opened.is_some() },
            SegmentRetirementProbe::Undropped { .. } => Below::Kept(span),
            SegmentRetirementProbe::Unresolved { .. } => Below::Unresolved(span),
        };
        self.walk.found = Some((extent, probe));
        Ok(below)
    }

    /// Begins the bounded deletion of the keys that are older than a purged segment. The log authorizes it: a verified
    /// checkpoint must cover the limit, the head must be this writer's now, and the birth, the restores and every segment
    /// that is still needed are held back. Nothing here says that the log begins at the purged segment.
    async fn clear(&mut self, purged: Span) -> Result<bool> {
        let (database, log) = (self.database, self.log);
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let seat = database.db_log.seat().ok_or_else(no_writer)?;
        if !plan_step::sweep_seat_valid(
            seat.epoch == self.writer_epoch.epoch, seat.segment().id == self.stand.segment.id, seat.matches_observed(&observed),
        ) {
            seat.stand().mark_fenced();
            return Err(no_writer());
        }
        let options = &database.options;
        let held_segments: Vec<_> = self.records.segment_retirements(options.database).await?.iter()
            .filter(|(_, record)| withheld(record.extent.base, record.extent.end, self.drop_limit.0, purged.base))
            .map(|(segment, _)| logkeeper_contract::SegmentId(segment.as_u128()))
            .collect();
        let accounted = rtdb_reclaim_ledger::seal_archive::Archive::new(
            database.store.as_ref(), &options.domain, options.database, log.verifier.now().replication(),
        ).accounted_below(Lsn(purged.end)).await?;
        let Some(accounted) = accounted else {
            tracing::error!(database = %options.database, barrier = purged.end,
                code = %crate::errors::PARK_TAIL_RETAINED.name,
                "The archive misses a record below a purged segment, so no older key goes");
            return Ok(false);
        };
        let authorized = log.authorize_pre_barrier_retirement(
            observed, self.basis, &accounted, self.published_reference, self.drop_limit,
            &self.walk.live, &self.walk.tombstoned, &self.walk.oldest, held_segments, self.unheld,
        ).await?;
        let Some(auth) = authorized else { return Ok(false) };
        let mut sweep = ResidualSweep {
            auth, basis: self.basis.clone(), epoch: self.writer_epoch.epoch, register: self.register.cloned(),
        };
        self.clearing = sweep.advance(database).await?.then_some(sweep);
        Ok(true)
    }

    /// The seal of the park, where it ended exactly this segment.
    fn parked_at(&self, span: Span) -> Option<&logkeeper_contract::Checkpoint> {
        self.parked.filter(|seal| flush_step::seals_segment(seal.genesis().id().0, seal.through.0, span.segment, span.end))
    }

    async fn key(&mut self, span: Span) -> SweepAnswer {
        use rtdb_log::SegmentKeyState;
        let id = logkeeper_contract::SegmentId(span.segment);
        let (opened, state) = match self.walk.opened.remove(&span.segment) {
            Some((opened, state)) => (Some(opened), state),
            None => (None, self.log.segment_key_state(&self.log.db, id).await),
        };
        let key = match state {
            SegmentKeyState::Inaccessible(error) =>
                return Err(rtdb_log::segment_log::DropCoveredError::Evidence(rtdb_log::log_error(error))),
            SegmentKeyState::Missing => JournalledKey::Missing,
            SegmentKeyState::Unsettled | SegmentKeyState::Tombstoned => JournalledKey::Destroyed,
            SegmentKeyState::Live => JournalledKey::Live,
        };
        let told = segment_sweep::Told::Key {
            key, walked: opened.is_some(), parked: self.parked_at(span).is_some(), in_checkpoint: self.coverage.genesis().id() == id,
        };
        self.described = opened;
        Ok(told)
    }

    async fn send(&mut self, span: Span) -> std::result::Result<rtdb_log::segment_log::DropDisposition, rtdb_log::segment_log::DropCoveredError> {
        use rtdb_log::segment_log::DropCoveredError;
        let described = self.described.take().ok_or_else(misplaced_step)?;
        let (database, log, writer_epoch, end) = (self.database, self.log, self.writer_epoch, Lsn(span.end));
        let parked = self.parked_at(span);
        // The register may have moved past the park's own seal. The segment then goes under the current root.
        let seal = match parked.filter(|seal| self.register.is_some_and(|register| register.selects_seal(seal))) {
            Some(seal) => Some(database.write_view().trim_basis(log, TrimEvidence::Parked(seal.clone()), self.unheld)
                .await.map_err(DropCoveredError::Evidence)?),
            None => None,
        };
        let basis = seal.as_ref().unwrap_or(self.basis);
        self.records.drop_journalled_segment(log, &described, end, basis, database.options.parent_roots.as_ref(), self.unheld, || async {
            let writes = database.write_view();
            if parked.is_none() { writes.keep_segment_evidence(writer_epoch, log, &described, end).await?; }
            writes.puncture_segment_records(log, &described, end, basis, self.unheld).await
        }).await
    }
}

pub(super) fn immediate_covered_predecessor(
    stand: &rtdb_log::seat::Stand,
    db: &logkeeper_contract::DbRef,
) -> Option<(logkeeper_contract::SegmentId, u64, u64)> {
    immediate_local_predecessor(stand.tail.first().unwrap_or(&stand.segment), db)
}

async fn last_masking(log: &rtdb_log::segment_log::SegmentLog) -> Result<Lsn> {
    match log.fresh_head().await.and_then(rtdb_log::segment_log::FreshHead::committed).map_err(rtdb_log::segment_log::segment_log_error)? {
        rtdb_log::segment_log::FreshHead::Held { last_masking, .. } => Ok(last_masking),
        rtdb_log::segment_log::FreshHead::Fenced | rtdb_log::segment_log::FreshHead::Uncommitted => Err(rtdb_log::no_writer()),
    }
}

pub(super) fn registered(publish: &RootPublish) -> RegisteredRoot { (publish.through.0, publish.root) }

fn boundary_end(tip: CutTip) -> Option<Lsn> {
    match tip {
        CutTip::Boundary { end } => Some(end),
        CutTip::Own(_) => None,
    }
}

/// Certifies `root` at its cut. The writer looks the checkpoint's keeper chain up by position. The root's image is a fold
/// of records, so the chain must also be the one the cut's record names over them and the one the fold consumed.
async fn certify_root(
    seat: &rtdb_log::segment_log::SeatedLog, tip: Option<CutTip>, consumed: rtdb_log::segment_log::ImageEnd,
    root: RootRef,
) -> Result<CertifiedRoot> {
    let (through, last_masking) = (root.through, root.last_masking);
    let digest = logkeeper_contract::root_digest(&rtdb_fold_persisted::durable_roots::ColdRoot::Root(root.clone()).encode()?);
    let refused = |error| rtdb_log::segment_log::segment_log_error(rtdb_log::segment_log::log_error(error));
    let checkpoint = match certificate(tip.and_then(boundary_end).map(|end| end.0), through.0) {
        Certificate::Sealed => boundary_checkpoint(seat, through, digest, last_masking).await?,
        Certificate::Elsewhere => return Err(Anomaly::from_code(crate::errors::FLUSH, "A boundary root covers another position than its boundary")),
        Certificate::Open => match (seat.writer.checkpoint(through, digest, last_masking).await, tip) {
            (Ok(checkpoint), _) => checkpoint,
            (Err(logkeeper_contract::Refusal::NotFound), Some(CutTip::Own(seal))) =>
                overtaken_checkpoint(&cut_segment(seat, through)?, seat.log.verifier.as_ref(), seal, through, digest, last_masking)?,
            (Err(error), _) => return Err(refused(error)),
        },
    };
    let own = match tip {
        Some(CutTip::Own(seal)) => Some(SealedTip { same_position: seal.last == checkpoint.through, same_chain: seal.chain == checkpoint.chain }),
        Some(CutTip::Boundary { .. }) | None => None,
    };
    let another = || Anomaly::from_code(crate::errors::FLUSH, "A root's checkpoint names another history than its image holds");
    if !certifies_cut(own) { return Err(another()); }
    CertifiedRoot::of(root, checkpoint, consumed)?.ok_or_else(another)
}

/// The checkpoint of a boundary root at `end`: the sealed segment the seat's segment continues there, named by its
/// header from the seat's tail and certified by the quorum fence the continuing segment's genesis carries, over
/// Logkeeper's chain at `end` (Logkeeper `Checkpoint::boundary`, the one builder a writerless boundary root also
/// uses). It never rests on the predecessor writer's seal, whose commit can lie below `end`. A claim that opened from a root
/// at the boundary has no tail there, so the log is asked for the sealed segment, and the fence decides over the answer.
async fn boundary_checkpoint(
    seat: &rtdb_log::segment_log::SeatedLog, end: Lsn, root: logkeeper_contract::Digest32, last_masking: Lsn,
) -> Result<logkeeper_contract::Checkpoint> {
    let stand = seat.stand();
    let first = next(end)?;
    let missing = || Anomaly::from_code(crate::errors::FLUSH, "A boundary root names no sealed segment of the seat that ends there");
    let (continuing, _) = stand.segment_holding(first).ok_or_else(missing)?;
    let id = match &continuing.genesis.predecessor {
        logkeeper_contract::Predecessor::Segment { id, end: sealed, .. }
            if continuing.genesis.base == first && *sealed == end => *id,
        _ => return Err(missing()),
    };
    let sealed = match stand.tail.iter().find(|segment| segment.id == id) {
        Some(sealed) => sealed.clone(),
        None => seat.log.segments().predecessor(continuing).await.map_err(rtdb_log::log_error)?.ok_or_else(missing)?,
    };
    logkeeper_contract::Checkpoint::boundary(&continuing.genesis, &sealed, root, last_masking, seat.log.verifier.as_ref())
        .map_err(|refused| Anomaly::from_code(crate::errors::FLUSH, format!("A boundary root's sealed evidence does not certify its boundary: {refused}")))
}

/// The segment of the seat, open or sealed, that holds `through`.
fn cut_segment(seat: &rtdb_log::segment_log::SeatedLog, through: Lsn) -> Result<logkeeper_contract::SegmentRef> {
    let stand = seat.stand();
    stand.segment_holding(through).map(|(segment, _)| segment.clone())
        .ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH, "No segment of the seat holds the cut of this root"))
}

/// The checkpoint of an own cut that a roll or a takeover overtook. A writer signs nothing below the base of its segment,
/// so this rests on `seal`, which the cut's record has held since the writer of that segment signed it.
pub(super) fn overtaken_checkpoint(
    segment: &logkeeper_contract::SegmentRef, verifier: &dyn logkeeper_contract::EvidenceVerifier,
    seal: logkeeper_contract::BatchSeal, through: Lsn, root: logkeeper_contract::Digest32, last_masking: Lsn,
) -> Result<logkeeper_contract::Checkpoint> {
    let checkpoint = logkeeper_contract::Checkpoint::committed_from(
        segment.genesis.header(), through, seal.chain, root, last_masking, seal,
    );
    checkpoint.verify_evidence(verifier)
        .map_err(|refused| Anomaly::from_code(crate::errors::FLUSH, format!("The seal of an overtaken cut does not certify its root: {refused}")))?;
    Ok(checkpoint)
}

/// The restorable floor in force on `log`'s head, which a root published now records as its `writer_history_floor`:
/// no restore can reinstate a cut below it, so each retained root names the history it still answers for.
pub async fn history_floor_in_force(log: &rtdb_log::DatabaseLog) -> Result<u64> {
    let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
    Ok(rtdb_log::restorable_floor::RestorableFloor::from_head(&observed.head).map_err(rtdb_log::log_error)?.position)
}

impl FlushRead<'_> {
    pub(in crate::pipeline) async fn policy_head(&self, epoch: AppendAuthority) -> Result<rtdb_log::scoped_head::HeadObservation> {
        self.require_settled_root(epoch)?;
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let observed = seat.log.observe_head().await.map_err(rtdb_log::log_error)?;
        if !seat.matches_observed(&observed) {
            seat.stand().mark_fenced();
            return Err(no_writer());
        }
        self.database.require_live_seat()?;
        Ok(observed)
    }

    async fn commit_retention(&self, epoch: AppendAuthority, prepared: &PreparedPolicy) -> Result<bool> {
        let observed = self.policy_head(epoch).await?;
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let log = &seat.log;
        if seat.segment().id != prepared.segment { return Err(no_writer()); }
        let now = Policy {
            same_holds: prepared.snapshot.still_applies(self.database),
            same_floor: RestorableFloor::from_head(&observed.head).map_err(rtdb_log::log_error)? == prepared.in_force,
            same_slots: log.retained_deadline_slots(&observed.head).await.map_err(rtdb_log::log_error)? == prepared.slots,
            same_pin: self.database.pinned_floor_time() == prepared.pin,
        };
        if !stays_in_force(now) { return Ok(false); }
        let at = self.database.require_prefix()?.floor_lsn(Version(prepared.floor.position))?;
        let head = match log.compare_hot_retention(observed, prepared.floor, at, prepared.trim.as_ref()).await {
            Ok(head) => head,
            Err(logkeeper_contract::WriteError::Definite(logkeeper_contract::Refusal::HeadMoved { .. })) => return Ok(false),
            Err(error) => return Err(rtdb_log::write_error(error)),
        };
        self.database.raised_restorable_floor(&head);
        Ok(true)
    }

    /// Raises the restorable floor to what the window, the pins and the forks leave, and ends the held answers it passed.
    pub(super) async fn advance_history_floor(&self, writer_epoch: AppendAuthority) -> Result<Versioned<Head>> {
        let head = self.database.require_prefix()?.transactions.head();
        let raised = self.advance_restorable_floor(writer_epoch, head.cut().system_time, head.meta.readable_window()).await?;
        let floor = RestorableFloor::from_head(&raised).map_err(rtdb_log::log_error)?;
        self.database.end_passed_answers(floor.position).await?;
        Ok(raised)
    }

    /// Reserve the floor before a publication can make an old cut
    /// unrestorable. An interrupted advance leaves excess history for GC to reap.
    pub(super) async fn advance_restorable_floor(
        &self, writer_epoch: AppendAuthority, through: Timestamp, window: Duration,
    ) -> Result<Versioned<Head>> {
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let log = &seat.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        if seat.epoch != writer_epoch.epoch || !seat.matches_observed(&observed) {
            return Err(no_writer());
        }
        let clock = self.database.monotonic();
        let projecting = clock.now();
        let floor = self.database.fork_history().project_floor(through, window, None).await?;
        tracing::debug!(target: "rtdb::writer::commit",
            project_floor_us = clock.now().saturating_duration_since(projecting).as_micros() as u64);
        let at = self.database.require_prefix()?.floor_lsn(rtdb_value::coord::Version(floor.position))?;
        let head = log.raise_restorable_floor(observed, floor, at).await.map_err(rtdb_log::write_error)?;
        self.database.raised_restorable_floor(&head);
        self.database.trim_row_deadline_history(log, head).await
    }

    /// Collects this database (`Collection::collect`): the files and root objects its roots retired that nothing
    /// current in its lineage still reaches.
    pub(super) async fn collect(&self) -> Result<()> {
        let Some(seat) = self.database.db_log.seat() else { return Ok(()) };
        let head = self.advance_history_floor(self.database.authority()?).await?;
        if let Err(error) = self.database.end_lapsed_answers().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code.name, "The answers that have lapsed stay until the next pass");
        }
        let reclaim = &self.database.options.reclaim;
        // The retired owners of a lost home this database succeeds are driven to their disposal receipts (SHARD-v2 R60 §2 H5, R1) before
        // the pass that certifies this database's history floor, which waits on them.
        // N > 1: each shard's own database is collected first, then every shard's collected prefix on home's line joins
        // home's own bound (SHARD-v2 R1, A21). N = 1 passes no evidence, and collects as before.
        reclaim.collect(&seat.log, &head).await
    }

    pub(super) async fn collect_or_warn(&self) {
        if let Err(error) = self.collect().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code.name, "Could not collect the database");
        }
    }

    /// The newest masking position the log holds, which bounds the last masking position at or below any root.
    pub(super) async fn last_masking(&self) -> Result<Lsn> {
        last_masking(&self.database.db_log).await
    }

    pub(super) fn compaction_horizon(&self) -> Result<Timestamp> {
        let horizon = self.database.require_prefix()?.compaction_horizon();
        let pin = self.database.pinned_floor_time().map(|pin| pin.0);
        // The prefix counts the recorded pins into its horizon.
        Ok(Timestamp(held_time(horizon.0, None, pin, None)))
    }

    async fn reader_lease_floor(&self, meta: &DbHead, lane: Option<rtdb_value::coord::Version>) -> Result<Timestamp> {
        let head = self.database.require_prefix()?.transactions.head();
        let mut history = head.catalog().fold().clone();
        history.fold_publish(meta.head().system_time, meta.readable_window(), None);
        // A pinned read holds the floor at the time it reads at (SHARD-v2 ix-interface 2). Lower than the unpinned floor is
        // what replay accepts, and what the root retirement and the compaction horizon then keep.
        let lane_time = match lane {
            Some(after) => Some(self.database.fork_history().restore_cap_time(after).await?.unwrap_or(Timestamp::MIN)),
            None => None,
        };
        let pin = self.database.pinned_floor_time().map(|pin| pin.0);
        // The fold of the root counts the recorded pins itself (`rtdb_tx::replay` `root_reader_pin`).
        Ok(Timestamp(held_time(history.read_floor().0, lane_time.map(|time| time.0), pin, None)))
    }


    /// When the claim of an upload begun now ends (`WRITER_UPLOAD_LEASE`), by keeper time.
    /// Without a keeper's answer the upload is refused. A claim with no end would hold an upload that nothing names, and
    /// every erase it could cover, for as long as this writer lives.
    pub(crate) async fn upload_lease_expires(&self) -> Result<u64> { Ok(self.upload_lease().await?.1) }

    /// [`Self::upload_lease_expires`], with the answer of the keepers that it counts from.
    async fn upload_lease(&self) -> Result<(rtdb_log::Witnessed, u64)> {
        let now = self.upload_time()?.witness_scope().await?;
        let deadline = rtdb_log::WitnessedDeadline::after(now, WRITER_UPLOAD_LEASE)?.as_micros();
        let expires = u64::try_from(deadline).ok().filter(|expires| *expires > 0).ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH,
            "Keeper time gives an upload no positive deadline"))?;
        Ok((now, expires))
    }

    /// Keeper time for an upload's claim. A restore or a boundary root is written with no writer seated, and asks the
    /// head register the database was opened at.
    fn upload_time(&self) -> Result<rtdb_log::KeeperTime> {
        self.database.keeper_time_source()
            .or_else(|| self.database.seat.register.as_ref().map(rtdb_log::KeeperTime::new))
            .ok_or_else(no_writer)
    }

    /// Pre-append lease fence: answers whether `expires` still retains at least `UPLOAD_COMMIT_MARGIN`
    /// past a fresh keeper witness so a late-completing upload cannot be committed after collection may reclaim it.
    pub(crate) async fn has_upload_lease_margin(&self, expires: u64) -> Result<bool> {
        Ok(claim_outlasts(expires, self.commit_margin(expires).await?))
    }

    /// `stored` as an append may publish it, `None` where its claim could end within the commit margin.
    pub(super) async fn publishable<T>(&self, stored: Stored<T>) -> Result<Option<PublishableNow<T>>> {
        let needed = self.commit_margin(stored.expires()).await?;
        Ok(stored.outlasting(needed))
    }

    /// `UPLOAD_COMMIT_MARGIN` past a fresh keeper ceiling. A claim without a deadline needs no keeper.
    async fn commit_margin(&self, expires: u64) -> Result<i64> {
        if expires == 0 { return Ok(0); }
        let now = self.upload_time()?.witness_scope().await?;
        Ok(rtdb_log::WitnessedDeadline::after(now, UPLOAD_COMMIT_MARGIN)?.as_micros())
    }

    /// The single log's retirement owner, including an unavailable Home before it has a seated job root.
    pub fn retirement_owners(&self) -> Vec<RetirementOwner> {

        vec![self.job_root().map_or(RetirementOwner::Unavailable(HOME_OWNER), RetirementOwner::Local)]
    }

    /// Async variant of [`Self::retirement_owners`] attaching a keeper-witnessed upload lease to the job root.
    pub(super) async fn retirement_owners_leased(&self) -> Result<Vec<RetirementOwner>> {
        Ok(vec![self.job_root_leased().await?.map_or(RetirementOwner::Unavailable(HOME_OWNER), RetirementOwner::Local)])
    }

    /// The root a writer plans jobs at: its newest published one.
    pub fn job_root(&self) -> Option<JobRoot> {
        let writer_epoch = self.settled_authority().ok()??;
        let state = self.database.require_prefix().ok()?;
        let horizon = self.compaction_horizon().ok()?;
        state.newest_root()
            .filter(|root| state.root_history.covers((root.root_publish.through.0, root.root_publish.root)))
            .map(|root| JobRoot::covering(
                root.root_publish.frontier.0, root.root_publish.through.0, root.root_publish.root,
                horizon, writer_epoch.epoch.0,
            ))
    }

    /// Async variant of [`Self::job_root`] attaching a keeper-witnessed upload lease for worker uploads.
    pub(super) async fn job_root_leased(&self) -> Result<Option<JobRoot>> {
        let Some(root) = self.job_root() else { return Ok(None) };
        let expires = self.upload_lease_expires().await?;
        Ok(self.database.require_live_seat().ok().map(|_| root.with_upload_expires(expires)))
    }

    /// A later end for the claims of a running job's uploads. An end whose margin is gone is not revived. Once an erase was
    /// committed after the job was `planned` the job is not published, so its claims would only hold up the purge.
    pub(super) async fn renew_job_uploads(&self, root: &JobRoot, planned: &rtdb_fold_core::erasure::LedgerMark) -> Result<u64> {
        if self.database.authority()?.epoch.0 != root.epoch { return Err(no_writer()); }
        if !self.has_upload_lease_margin(root.upload_expires).await? { return Err(late_job()); }
        let descent = self.database.require_prefix()?.transactions.head().meta.descent();
        if self.database.ledger_overtaken(descent, planned).await? {
            return Err(rtdb_erase_ledger::erase_ledger::overtaken_refusal());
        }
        self.upload_lease_expires().await
    }

    /// Reports this database's `Collect` due item through Pass C's [`crate::due::DueReporter`] via
    /// [`rtdb_reclaim::due_items`], so a pass deletes what the root just published retired whether
    /// or not the writer is still running then.
    pub(super) async fn arm_collect(&self) {
        if let Err(error) = self.report_collection().await {
            tracing::warn!(database = %self.database.options.database, code = %error.code.name, "Could not report the collection due item");
        }
    }

    pub async fn report_collection(&self) -> Result<()> {
        let Some(reporter) = self.database.options.due_reporter.clone() else { return Ok(()) };
        let authority = self.database.authority()?;
        if self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen()) {
            return Err(no_writer());
        }
        let (position, set) = self.database.erasure().due_report(true, Disposition::Serving).await?;
        if !plan_step::collection_report_still_current(
            self.database.authority()?.epoch == authority.epoch,
            position.head_version == authority.epoch.0,
            self.database.db_log.seat().is_some_and(|seat| seat.stand().fence_seen()),
        ) {
            return Err(no_writer());
        }
        reporter.report(self.database.options.database, position, &set).await
    }

    /// All checkpoint paths record retirement before protecting the pending root. Answers that the register holds the root,
    /// and whether files retire with it. A register that did not take the root already covers a later cut.
    async fn register_pending(
        &self, epoch: AppendAuthority, publish: &RootPublish, retirement: Option<RetirementWrite>,
    ) -> Result<(StagedRoot, bool)> {
        let retires = match retirement {
            Some(write) => {
                if write.identity() != (publish.through.0, publish.root) {
                    return Err(Anomaly::from_code(crate::errors::FLUSH, "Retirement belongs to another root"));
                }
                write.record_for_publication(&self.database.store).await?
            }
            None => false,
        };
        let staged = self.register_roots(epoch, Some(publish)).await?;
        self.database.options.reclaim.admit_pending(
            self.database.options.database, publish.through.0, publish.root,
        ).await?;

        let staged = staged.ok_or_else(|| {
            Anomaly::from_code(rtdb_reclaim_ledger::errors::ROOT_RELEASED, "The register did not take the root this writer stages")
        })?;
        Ok((staged, retires))
    }

    /// Writes the root `publish` names as `db/<db>/roots/<through>/<writer epoch>/<catalog digest>-<object digest>`, exact at its cut's tip, the record its
    /// `FlushCut` follows, with the newest masking position at or below it and the fork depth the fold carries, before
    /// the `RootPublish` is appended. The root object carries the checkpoint at `through` as its basis: one checkpoint
    /// per root. A boundary root's is the sealed segment's fence over its end ([`boundary_checkpoint`]); every other
    /// root lies in this writer's own segment, and its writer seals it.
    #[cfg(test)]
    pub(super) async fn put_root_object(
        &self, writer_epoch: AppendAuthority, root_publish: RootPublish, depth: u32,
    ) -> Result<Stored<RootPublish>> {
        let staged = StagedRoot::fixture(self.database.options.database, writer_epoch.epoch.0, registered(&root_publish));
        let root = self.certified_root(root_publish, depth).await?;
        put_root(&self.database.store, &staged, &root, 0).await
    }

    /// The root of `root_publish` with the checkpoint that certifies it.
    async fn certified_root(&self, root_publish: RootPublish, depth: u32) -> Result<CertifiedRoot> {
        let through = Lsn(root_publish.through.0);
        let last_masking = Lsn(flush_step::masked_through(self.last_masking().await?.0, through.0));
        let state = self.database.require_prefix()?;
        let cut = state.cut.as_ref().filter(|cut| cut.through() == root_publish.frontier.0);
        let (tip, consumed) = cut.map_or_else(|| (None, state.consumed()), |cut| (Some(cut.tip), cut.consumed));
        let owed = self.database.unresolved_birth_erases(root_publish.frontier)?;
        let root = RootRef { history: self.root_checkpoint(through)?, root_publish, through, last_masking, depth, owed };
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        certify_root(seat, tip, consumed, root).await
    }

    /// Where this writer's publications seal their objects: in the database's fork family, tagged with its writer epoch.
    /// The claim ends with that epoch, so this is for objects that hold no row: evidence packs, receipts and ledger
    /// entries. An erase waits for every claim on an object that can hold one, so rows go under
    /// [`Self::publications_leased`].
    /// A database seated under no writer epoch has no publications (Pass L invariant 11): refused `rtdb/no-writer`.
    pub fn publications(&self) -> Result<Publications> {
        self.publications_leased(0)
    }

    pub(crate) fn publications_leased(&self, upload_expires: u64) -> Result<Publications> {
        self.publications_under_leased(self.database.seat.phase.epoch().ok_or_else(no_writer)?, upload_expires)
    }

    /// Like [`Self::publications`], tagged with `writer_epoch`: a cold restore cuts its root under the head's version with no
    /// writer seated. Each upload's claim names the version its content is taken from: the pending cut's while one is
    /// open, since its files and its root hold the state there, and the head's otherwise. What is written from the head while a
    /// cut can be open goes under [`Self::publications_at_head`].
    pub fn publications_under(&self, writer_epoch: AppendAuthority) -> Result<Publications> {
        self.publications_under_leased(writer_epoch, 0)
    }

    pub(crate) fn publications_under_leased(&self, writer_epoch: AppendAuthority, upload_expires: u64) -> Result<Publications> {
        let state = self.database.require_prefix()?;
        let head = state.transactions.head().cut().basis.version();
        let content = projected(head.0, state.cut.as_ref().map(|cut| cut.meta.head().basis.version().0));
        Ok(self.publications_projected(writer_epoch, upload_expires, Version(content)))
    }

    /// Like [`Self::publications_under_leased`], for content that is taken from the state at the head, whether or not a cut is
    /// open: a census, or pages of the staging directory. An erase takes the version of a claim for one that the content
    /// reaches, and a declared loss for one that the content does not lie above. While a record past the head is under way
    /// neither the head nor a later version is both, so the claim names none.
    pub(crate) fn publications_at_head(&self, writer_epoch: AppendAuthority, upload_expires: u64) -> Result<Publications> {
        let state = self.database.require_prefix()?;
        let settled = self.database.seat.phase.writer().is_none_or(|writer|
            crate::acknowledged::settled(state.head, writer.acknowledged, writer.next, writer.pipeline.in_flight()));
        let projected = Version(plan_step::projected_head_version(settled, state.transactions.head().cut().basis.version().0));
        Ok(self.publications_projected(writer_epoch, upload_expires, projected))
    }

    fn publications_projected(&self, writer_epoch: AppendAuthority, upload_expires: u64, projected: Version) -> Publications {
        let tag = UploadTag::writer_leased(
            Arc::clone(&self.database.store),
            self.database.options.database,
            writer_epoch.epoch,
            upload_expires,
        ).projected_at(projected);
        Publications { units: self.database.options.units.clone(), tag }
    }

    fn require_settled_root(&self, epoch: AppendAuthority) -> Result<()> {
        if !self.settled_for_flush(epoch)? {
            return Err(Anomaly::from_code(crate::errors::ROOT_UNSETTLED, "A root would be cut below an appended record"));
        }
        Ok(())
    }

    /// The actor owns the fold and reservations, but the log can revoke the opening independently.
    /// A control reserves a position without staging a transaction.
    pub(super) fn settled_authority(&self) -> Result<Option<AppendAuthority>> {
        let writer = self.database.authorized_writer()?;
        let epoch = writer.writer_epoch;
        let seat = self.database.db_log.seat().ok_or_else(no_writer)?;
        let state = self.database.require_prefix()?;
        if !holds_prefix(epoch.epoch.0, seat.epoch.0, state.epoch.0) { return Err(no_writer()); }
        seat.require_current().map_err(rtdb_log::segment_log::segment_log_error)?;
        Ok(crate::acknowledged::settled(state.head, writer.acknowledged, writer.next, writer.pipeline.in_flight()).then_some(epoch))
    }

    fn publication_order(&self) -> Result<(AppendAuthority, Lsn)> {
        let epoch = self.settled_authority()?.ok_or_else(|| Anomaly::from_code(crate::errors::PUBLISH_UNSETTLED,
            "A derived publication waits for the in-flight writes to apply"))?;
        if self.database.require_prefix()?.cut.is_some() { return Err(cut_in_progress()); }
        Ok((epoch, self.database.seat.phase.serving().ok_or_else(no_writer)?.next))
    }

    pub(super) fn settled_for_flush(&self, writer_epoch: AppendAuthority) -> Result<bool> {
        may_cut(self.settled_authority()?.map(|serving| serving.epoch.0), writer_epoch.epoch.0).ok_or_else(no_writer)
    }

    pub(super) fn root_checkpoint(&self, through: Lsn) -> Result<rtdb_reclaim_ledger::root_history::RootCheckpoint> {
        Ok(self.opened_roots()?.checkpoint(through.0))
    }

    /// The applied prefix and the current stand, read together for one register edit or one root's checkpoint.
    ///
    /// The history comes from a finished replay ([`rtdb_tx::replay::Replayed`]), so it covers a root at or beyond every
    /// coverage record of the log through the head. A root that an earlier writer registered from the log has such a
    /// record, so a takeover's edit is not refused for want of it (Verus `segment_collection` `replayed_takeover`).
    ///
    /// Where the log begins at no kept root, the replay starts above its image. The coverage of the image itself lies above
    /// the image and is replayed. An image that nothing covers yet leaves an older root in the register, whose coverage can
    /// lie under the image, so the open reads the root records of the frames that it leaves out as well. That holds too for
    /// an image whose publication lies past the end of the scan, since neither its publication nor its coverage is needed.
    fn opened_roots(&self) -> Result<WriterRoots<'_>> {
        let state = self.database.require_prefix()?;
        let replayed = state.replayed().ok_or_else(|| Anomaly::from_code(
            crate::errors::ROOT_UNSETTLED, "The applied prefix is not a finished replay of the log",
        ))?;
        let newest = state.newest_root().map(|root| registered(&root.root_publish));
        let stand = self.database.db_log.seat().map(|seat| seat.stand());
        Ok(WriterRoots::opened(&state.root_history, newest, replayed.head(), state.log_floor.0, stand.as_deref()))
    }

    /// Project the applied log together with exact retained segment bases. Answers the evidence that the register holds
    /// `extra`.
    pub(super) async fn register_roots(&self, writer_epoch: AppendAuthority, extra: Option<&RootPublish>) -> Result<Option<StagedRoot>> {
        let opened = self.opened_roots()?;
        let roots = match extra {
            Some(publish) => opened.staging(registered(publish))?,
            None => opened,
        };
        let (winner, staged) = CollectionRecords::new(self.database.store.as_ref()).register_writer_roots(
            self.database.options.database, writer_epoch, &roots,
        ).await?;
        if roots.overtaken_by(winner) {
            return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "A sealed boundary already names another catalog"));
        }
        Ok(staged)
    }

    /// Registers a sealed head. The seal supplies the publication independently of any proposed upload, `admission` that
    /// the register allowed this end before the seal, and `stored` that its object was written.
    pub(super) async fn register_parked_root(
        &self, writer_epoch: AppendAuthority, head: &Versioned<Head>, admission: ParkAdmission, stored: ParkedObject,
    ) -> Result<()> {
        let db = self.database.options.database;
        let image = rtdb_fold_persisted::durable_roots::ColdImage::of_cold_head(&head.value)
            .ok_or_else(|| Anomaly::from_code(crate::errors::PARK_HEAD, "The sealed head has no Cold image"))?;
        let published = image.parked_publication(db)?;
        let checkpoint = image.basis.checkpoint()
            .ok_or_else(|| Anomaly::from_code(crate::errors::PARK_HEAD, "The sealed head has no checkpoint"))?;
        CollectionRecords::new(self.database.store.as_ref())
            .park_checkpoint(db, writer_epoch, published, checkpoint, admission, stored).await
    }
}

impl FlushRead<'_> {

    /// Links the retained frames between the newest root and the cut the next root covers.
    pub(super) async fn chain_at(&self, through: Version) -> Result<FrameChain> {
        self.chain_scan(through)?.read().await
    }

    fn chain_scan(&self, through: Version) -> Result<ChainScan> {
        let state = self.database.require_prefix()?;
        let target = state.stream.own_lsn(through)?;
        if !plan_step::chain_target_within_head(target.0, state.head.0) {
            return Err(Anomaly::from_code(crate::errors::FLUSH_CHAIN, "The root covers a position above the applied head"));
        }
        let chain = self.anchored_chain(state, through)?;
        if chain.covering(target.0).is_some() {
            return Ok(ChainScan::Applied { chain, target, frames: Vec::new() });
        }
        let from = next(Lsn(chain.through()))?;
        // Keep the authenticated prefix with the checkpoint. Keeper reads may
        // still lag these acknowledged frames while the beacon is in flight.
        if let Some(frames) = state.frame_digests(from, target) {
            return Ok(ChainScan::Applied { chain, target, frames });
        }
        Ok(ChainScan::Log { log: self.database.db_log.clone(), chain, from, target })
    }

    /// The chain that the scan goes on from: the newest root's, or the seed where the log still begins.
    fn anchored_chain(&self, state: &Committed, through: Version) -> Result<FrameChain> {
        let newest = state.root_publishes.as_ref().map(|(_, newest)| &newest.root_publish);
        let start = chain_start(newest.map(|newest| newest.frontier.0), through.0, state.log_floor.0, state.forked.is_some());
        let refused = |why| Err(Anomaly::from_code(crate::errors::FLUSH_CHAIN, why));
        Ok(match (start, newest) {
            (ChainStart::Published, Some(newest)) => rtdb_tx::replay::published_chain(newest),
            (ChainStart::Seeded(base), _) => rtdb_tx::replay::seeded_chain(self.database.options.database, Lsn(base)),
            (ChainStart::Published | ChainStart::Behind, _) => return refused("The root precedes the newest covered position"),
            (ChainStart::Trimmed, _) => return refused("The log was trimmed with no published root"),
            (ChainStart::NoFirst, _) => return refused("The log has no first position"),
        })
    }
}

enum ChainScan {
    Applied { chain: FrameChain, target: Lsn, frames: Vec<u8> },
    Log { log: rtdb_log::segment_log::SegmentLog, chain: FrameChain, from: Lsn, target: Lsn },
}

impl ChainScan {
    async fn read(self) -> Result<FrameChain> {
        let (log, mut chain, from, target) = match self {
            Self::Applied { chain, target, frames } => return chain.extended(target.0, &frames, chain_link)
                .ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH_CHAIN, "The applied frames do not reach the root's cut")),
            Self::Log { log, chain, from, target } => (log, chain, from, target),
        };
        let mut records = log.records(from..=target);
        while let Some(record) = records.next().await {
            let (at, bytes) = record.map_err(flush_chain_scan_error)?;
            chain = chain.link(at.0, rtdb_log::segment_log::commitment::frame_digest(&bytes)?, chain_link)
                .ok_or_else(|| Anomaly::from_code(crate::errors::FLUSH_CHAIN, "The log scan left the chain's next position"))?;
        }
        Ok(chain)
    }
}

pub fn flush_chain_scan_error(error: rtdb_log::segment_log::ScanError) -> Anomaly {
    use rtdb_log::{SegmentLogError, segment_log::{ScanError, segment_log_error}};

    match error {
        ScanError::Trimmed { floor } => segment_log_error(SegmentLogError::Trimmed { base: floor }),
        ScanError::Gap => Anomaly::from_code(crate::errors::FLUSH_CHAIN, "The log page skips a record of the chain"),
        ScanError::Regressed => Anomaly::from_code(crate::errors::FLUSH_CHAIN, "The log moved backwards while reading the chain"),
        ScanError::Read(error) => segment_log_error(error),
    }
}

/// A catalog page cache sized from `cache_bytes` and charged
/// to the database's memory budget. No page outlives [`rtdb_fold_persisted::catalog::PAGE_AGE`] in it.
pub fn page_cache(
    bytes: u64, memory: &Arc<MemoryBudget>, monotonic: &Arc<dyn bijection_effects::Monotonic>,
) -> Arc<PageCache> {
    PageCache::funding_reads_from(memory.scope_with_limit(usize::try_from(bytes).unwrap_or(usize::MAX)), Arc::clone(memory))
        .ageing(Arc::clone(monotonic))
}

pub(crate) fn cut_in_progress() -> Anomaly {
    Anomaly::from_code(crate::errors::CUT_IN_PROGRESS, "The catalog waits for the flush cut in progress to be published")
}

pub(super) fn prepare_job(
    request: &JobRequest,
    reply: JobReply,
) -> Result<Option<PublicationRequest>> {
    reply.check_request(request)?;
    let publication = match reply {
        JobReply::Built(record) => record,
        JobReply::ColdOffloaded(offload) => offload.publication,
        JobReply::NotOffered => return Ok(None),
    };
    Ok(Some(PublicationRequest::prepare(publication, request.ledger.clone())?))
}

/// The store keys of every object `record` adds: its outputs' data, metadata and derived files, and its derivations'.
pub(super) fn published_keys(record: &PublishRecord) -> Result<Vec<ObjectKey>> {
    let mut keys = record.wire().outputs.iter().flat_map(|file| file.object_names())
        .chain(record.derivations().iter().flat_map(rtdb_catalog::Derivation::object_names))
        .map(|name| -> Result<ObjectKey> { Ok(ObjectKey::new(rtdb_value::object::published_object_key(name)?)?) })
        .collect::<Result<Vec<_>>>()?;
    if let Some(cold) = record.cold_replacement() {
        keys.push(cold.summary.manifest_key.clone());
        keys.extend(cold.manifest.referenced_objects()?);
    }
    // A cold manifest's successor uploads its section objects and the successor manifest itself; the tail holds both
    // until a root names them.
    if let Some(cold) = record.cold_successor() {
        for name in cold.object_names() {
            keys.push(ObjectKey::new(rtdb_value::object::published_object_key(name)?)?);
        }
        keys.push(cold.successor_summary.manifest_key.clone());
    }
    Ok(keys)
}

#[cfg(test)]
pub(super) mod publication_tests {
    use crate::pipeline::tests::{put, table};
    use crate::test_support::{Cell, DATABASE};
    use rtdb_maintenance::jobs::{JobBuilder, JobKind};
    use super::*;

    struct Local;

    #[async_trait::async_trait]
    impl rtdb_maintenance::jobs::JobWorkers for Local {
        async fn workers(&self, _: &rtdb_keys::StorageDomain) -> Result<Vec<rtdb_domain::names::NodeId>> {
            Ok(Vec::new())
        }

        async fn request(
            &self, _: rtdb_domain::names::NodeId, _: &JobRequest, _: &mut rtdb_maintenance::jobs::Renewals<'_>, _: &tokio_util::sync::CancellationToken,
        ) -> Result<JobReply> {
            unreachable!("no remote workers")
        }
    }

    #[tokio::test]
    async fn a_second_publication_refused_on_the_private_head_reserves_no_position() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
        writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
        let epoch = writer.authority().unwrap();
        let upload = writer.flush_writer().begin_cut(epoch, Trigger::Policy).await.unwrap().unwrap();
        let mut uploaded = upload.upload().await.unwrap();
        let first = uploaded.publications[0].clone();
        uploaded.publications = vec![first.clone(), first];
        let plan = writer.flush_writer().plan_tables(uploaded).await.unwrap().unwrap();
        let prepared = plan.prepare().await.unwrap();
        let before = writer.state().head;
        preview_tables(writer.state(), &prepared.files.named().entries()[..1]).await.unwrap();
        let error = writer.flush_writer().commit_tables(epoch, prepared).await.err().unwrap();
        assert_eq!(error.code, rtdb_fold_persisted::errors::HEAD_STEP);
        assert_eq!(writer.state().head, before);
        assert!(writer.state().cut.is_some());
        assert_eq!(writer.flush_read().settled_authority().unwrap().unwrap().epoch, epoch.epoch);
        writer.flush_writer().flush().await.unwrap().unwrap();
        assert!(writer.state().cut.is_none());
    }

    /// The files of a cut hold the state at the cut, and what is written from the head beside it can hold a later commit.
    #[tokio::test]
    async fn an_upload_from_the_head_names_the_heads_version_while_a_cut_is_open() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "in the cut")).await.unwrap();
        let epoch = writer.authority().unwrap();
        let _upload = writer.flush_writer().begin_cut(epoch, Trigger::Policy).await.unwrap().unwrap();
        writer.apply_transaction(&put(2, 2, "after the cut")).await.unwrap();
        let cut = writer.state().cut.as_ref().unwrap().meta.head().basis.version();
        let head = writer.head().cut().basis.version();
        assert!(cut < head);
        let read = writer.flush_read();
        for (name, publications, version) in [
            ("cut", read.publications_under_leased(epoch, u64::MAX).unwrap(), cut),
            ("head", read.publications_at_head(epoch, u64::MAX).unwrap(), head),
        ] {
            let object = rtdb_blob::key::ObjectKey::new(format!("~objects/{}/{name}", DATABASE.simple())).unwrap();
            let unit = rtdb_unit_store::unit_name::UnitName::new(object.clone()).unwrap();
            publications.publication().store.put_unit(&unit, &rtdb_layout::FIXED, bytes::Bytes::from_static(b"file")).await.unwrap();
            let claims = rtdb_reclaim_ledger::collection::CollectionRecords::new(cell.store.as_ref()).claims(DATABASE).await.unwrap();
            assert_eq!(claims[&object][0].claimant, rtdb_unit_store::publication::claims::Claimant::WriterEpoch { epoch: epoch.epoch, projected: version, expires: u64::MAX }, "{name}");
        }
    }

    #[tokio::test]
    async fn preparing_again_cannot_retag_a_previous_writers_job() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut first = cell.writer(DATABASE, 1).await;
        first.apply_transaction(&put(1, 1, "base")).await.unwrap();
        first.flush_writer().flush().await.unwrap().unwrap();
        let root = first.flush_read().job_root().unwrap();
        let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().remove(0);
        let record = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
        let mut next = cell.writer(DATABASE, 2).await;
        let before = next.state().head;
        assert_ne!(next.authority().unwrap().epoch.0, root.epoch);
        let error = next.flush_writer().accept_job(&request, JobReply::Built(record.clone())).await.unwrap_err();
        assert_eq!(error.code, no_writer().code);
        assert_eq!(next.state().head, before);
        let actor = crate::WriterHandle::new(next);
        let error = actor.accept_job(request, JobReply::Built(record)).await.unwrap_err();
        assert_eq!(error.code, no_writer().code);
    }

    /// Unrun.
    #[tokio::test]
    async fn a_job_is_published_only_under_an_end_that_each_of_its_objects_is_claimed_to() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "base")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        let root = writer.flush_read().job_root_leased().await.unwrap().unwrap();
        let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
            .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table())).unwrap();
        let built = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();

        // An end that a builder never confirmed: no claim reaches it.
        let mut unclaimed = request.clone();
        unclaimed.root = root.with_upload_expires(root.upload_expires + 1);
        let refused = writer.flush_writer().accept_job(&unclaimed, JobReply::Built(built.clone())).await.unwrap_err();
        assert_eq!(refused.code, rtdb_maintenance::errors::JOB_LATE);
        assert_eq!(writer.flush_writer().accept_job(&request, JobReply::Built(built)).await.unwrap(), Some(Decision::Applied));
    }

    /// Unrun.
    #[tokio::test]
    async fn the_writer_renews_a_job_until_an_erase_and_never_after_its_end() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "base")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        let root = writer.flush_read().job_root_leased().await.unwrap().unwrap();
        let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().remove(0);
        assert!(writer.flush_read().renew_job_uploads(&root, &request.ledger).await.unwrap() >= root.upload_expires);
        let past = writer.flush_read().renew_job_uploads(&root.with_upload_expires(1), &request.ledger).await.unwrap_err();
        assert_eq!(past.code, rtdb_maintenance::errors::JOB_LATE);
        writer.apply_transaction(&crate::pipeline::tests::erase(2, 1)).await.unwrap();
        writer.erasure_work().finish_owed_erasure().await.unwrap();
        let erased = writer.flush_read().renew_job_uploads(&root, &request.ledger).await.unwrap_err();
        assert!(erased.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::LedgerOvertaken)));
    }

    /// Unrun.
    #[tokio::test]
    async fn a_job_that_waited_in_its_pass_gets_an_upload_end_of_its_own() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "base")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        // The end that the plan took is over when the job starts.
        let root = writer.flush_read().job_root().unwrap().with_upload_expires(1);
        let requests = cell.jobs.compaction_requests(DATABASE, root).await.unwrap();
        assert!(!requests.is_empty());
        let pipeline = crate::WriterHandle::new(writer);
        let decisions = cell.jobs.publish_local(requests, &tokio_util::sync::CancellationToken::new(), &pipeline).await.unwrap();
        assert!(decisions.contains(&Decision::Applied));
    }

    #[tokio::test]
    async fn a_job_checkpoint_yields_to_a_write_and_cannot_install_its_overtaken_image() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "base")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        let root = writer.flush_read().job_root().unwrap();
        let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
            .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table())).unwrap();
        let token = tokio_util::sync::CancellationToken::new();
        let dispatcher = rtdb_maintenance::jobs::JobDispatcher::new(Arc::clone(&cell.jobs), Arc::new(Local));
        let lost = cell.jobs.build(&request, &token).await.unwrap().unwrap();
        let gate = Arc::new(tokio::sync::Barrier::new(2));
        writer.flush_cut.checkpoint_gate = Some(Arc::clone(&gate));
        writer.flush_cut.policy = FlushPolicy { bytes: u64::MAX, max_age: Duration::MAX };
        let pipeline = crate::WriterHandle::new(writer);
        tokio::time::timeout(Duration::from_secs(10), async {
            let turns = rtdb_maintenance::jobs::PlanningTurns::default();
            let publish = dispatcher.pass(DATABASE, &pipeline, &turns, &token);
            let foreground = async {
                gate.wait().await;
                pipeline.transact(put(2, 2, "concurrent")).await.unwrap();
                gate.wait().await;
            };
            let (replan, ()) = bijection_effects::join2(publish, foreground).await;
            assert!(replan.unwrap());
            assert_eq!(pipeline.job_root().await.unwrap().unwrap().digest, root.digest);
            let stale = pipeline.accept_job(request, JobReply::Built(lost)).await.unwrap();
            assert!(stale.is_some_and(|decision| decision != Decision::Applied));
            pipeline.transact(put(3, 3, "after refusal")).await.unwrap();
        }).await.unwrap();
        let mut reader = cell.reader(DATABASE).await;
        for key in [1, 2, 3] {
            reader.writes().tx_status(&rtdb_value::retry_identity::RetryIdentity::perpetual([(key).max(1); 16]).unwrap()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn an_opening_at_the_published_cut_is_not_itself_a_retirement_control() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        let control = SegmentScan::covering(writer.state()).unwrap();
        let reader = cell.reader(DATABASE).await;
        assert_eq!(reader.state().newest_root().unwrap().root_publish, control);
        assert!(SegmentScan::covering(reader.state()).is_none());
    }

    #[tokio::test]
    async fn interrupted_upload_reuses_the_cut_despite_a_later_completed_write() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        let epoch = writer.authority().unwrap();
        writer.apply_transaction(&put(1, 1, "before")).await.unwrap();
        let tip = writer.state().head;
        writer.flush_cut.upload_gate = Some(Arc::new(tokio::sync::Semaphore::new(0)));
        let first = writer.flush_writer().begin_cut(epoch, Trigger::Park).await.unwrap().unwrap();
        assert_eq!(writer.state().head.0, tip.0 + 1);
        let frontier = first.frontier;
        let pending = writer.state().cut.clone().unwrap();
        let CutTip::Own(seal) = pending.tip else { panic!("expected an own cut") };
        assert_eq!(seal.last, tip);
        assert!(pending.consumed.packet().is_some_and(|end| end.sealed_by(&seal)), "the fold stands on its own acknowledged group");
        let mut stalled = Box::pin(first.upload());
        assert!(futures::poll!(&mut stalled).is_pending());
        drop(stalled);
        writer.flush_cut.upload_gate = None;
        writer.apply_transaction(&put(2, 2, "after")).await.unwrap();
        let later = writer.state().head;
        let resumed = writer.flush_writer().begin_cut(epoch, Trigger::Policy).await.unwrap().unwrap();
        assert_eq!(writer.state().head, later);
        assert_eq!(resumed.frontier, frontier);
        let retained = writer.state().cut.as_ref().unwrap();
        assert_eq!((retained.at, retained.tip, retained.hi), (pending.at, pending.tip, pending.hi));
        assert!(Arc::ptr_eq(&retained.meta, &pending.meta));
        assert_eq!(resumed.frozen.as_ref().map(FrozenLive::hi), pending.hi);
    }

    #[tokio::test]
    async fn policy_checkpoint_and_compaction_each_promote_their_pending_root() {
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "compacted")).await.unwrap();
        let epoch = writer.authority().unwrap();
        let upload = writer.flush_writer().begin_cut(epoch, Trigger::Policy).await.unwrap().unwrap();
        let cut = writer.flush_writer().append_tables(epoch, upload.upload().await.unwrap()).await.unwrap().unwrap();
        let checkpoint = writer.flush_writer().prepare_cut(epoch, &cut).await.unwrap();
        let image = checkpoint.prepare().await.unwrap();
        let plan = writer.flush_writer().prepare_retention(epoch, image).await.unwrap().unwrap();
        let prepared = plan.prepare().await.unwrap();
        let work = writer.flush_writer().commit_cut(epoch, prepared).await.unwrap();
        let Some(CutWork::Segments(scan)) = work else { panic!("expected a published checkpoint") };
        let evidence = scan.prepare().await.unwrap();
        writer.flush_writer().drop_prepared_segments(epoch, evidence).await.unwrap();

        let registered = async |root: &JobRoot| {
            let register = CollectionRecords::new(&cell.store).read_root_register(DATABASE).await.unwrap().unwrap();
            assert!(register.pending().is_empty());
            assert!(register.root_published().any(|entry| entry == (root.through, root.digest)));
        };
        let root = writer.flush_read().job_root().unwrap();
        registered(&root).await;
        let through = root.through;
        let request = cell.jobs.compaction_requests(DATABASE, root).await.unwrap().into_iter()
            .find(|request| matches!(&request.job, JobKind::Compaction { table: offered, .. } if *offered == table())).unwrap();
        let built = cell.jobs.build(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap().unwrap();
        let pipeline = crate::WriterHandle::new(writer);
        assert_eq!(pipeline.accept_job(request, JobReply::Built(built)).await.unwrap(), Some(Decision::Applied));
        let compacted = pipeline.job_root().await.unwrap().unwrap();
        assert!(compacted.through > through);
        registered(&compacted).await;
    }

    #[tokio::test]
    async fn uncheckpointed_offload_replays_one_winner_and_keeps_the_pinned_predecessor_readable() {
        offload_recovery(OffloadLoss::MetadataAfterCheckpoint).await;
    }

    #[tokio::test]
    async fn a_missing_manifest_blocks_the_read_but_not_recovery_of_the_ordered_winner() {
        offload_recovery(OffloadLoss::ManifestBeforeCheckpoint).await;
    }

    #[tokio::test]
    async fn a_retained_cold_winner_follows_two_child_rewrites_and_requires_the_final_metadata() {
        offload_recovery(OffloadLoss::ChildSuccessor).await;
    }

    enum OffloadLoss { ManifestBeforeCheckpoint, MetadataAfterCheckpoint, ChildSuccessor }

    async fn offload_recovery(loss: OffloadLoss) {
        use crate::pipeline::tests::{erase, visible_docs_at};
        use crate::test_support::CHILD;
        use rtdb_tx::transact::RowEffect;
        use rtdb_fold_persisted::persisted::{ColdReadWindow, load_cold_tries, read_metadata};
        use rtdb_tx::replay::ReplayError;

        const DAY: i64 = 86_400_000_000;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
        let scoped = matches!(loss, OffloadLoss::ChildSuccessor);
        let version = |key, text: &str| {
            let mut write = put(key, 1, text);
            if scoped {
                let RowEffect::Put { rows, .. } = &mut write.then.rows[0] else { unreachable!() };
                let mut second = rows[0].clone();
                second.id = rtdb_value::id::EntityId::Integer(4);
                rows.push(second);
            }
            write
        };
        cell.at(10 * DAY);
        writer.apply_transaction(&version(1, "v1")).await.unwrap();
        let historical = writer.head().cut();
        cell.at(11 * DAY);
        writer.apply_transaction(&version(2, "v2")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        cell.at(40 * DAY);
        writer.apply_transaction(&put(3, 2, "fresh")).await.unwrap();
        cell.at(40 * DAY + 120_000_000);
        writer.flush_writer().flush().await.unwrap().unwrap();

        let token = tokio_util::sync::CancellationToken::new();
        for _ in 0..3 {
            let root = writer.flush_read().job_root().unwrap();
            let requests = cell.jobs.compaction_requests(DATABASE, root).await.unwrap();
            if requests.is_empty() { break; }
            for request in requests {
                let reply = cell.jobs.build_reply(&request, &token).await.unwrap();
                writer.flush_writer().accept_job(&request, reply).await.unwrap();
            }
        }
        let root = writer.flush_read().job_root().unwrap();
        let request = cell.jobs.cold_offload_requests(DATABASE, root).await.unwrap().into_iter()
            .find(|r| matches!(&r.job, JobKind::ColdOffload { table: t } if *t == table())).unwrap();
        let (pin, held) = writer.pin_read(writer.head().cut().basis.version()).unwrap();
        let before = visible_docs_at(&writer, historical).await;
        assert_eq!(before, if scoped { 2 } else { 1 });
        let JobReply::ColdOffloaded(winner) = cell.jobs.build_reply(&request, &token).await.unwrap() else { panic!() };
        let JobReply::ColdOffloaded(other) = cell.jobs.build_reply(&request, &token).await.unwrap() else { panic!() };
        let cold = winner.publication.cold_replacement().unwrap();
        assert_ne!(other.publication.cold_replacement().unwrap().summary.manifest_key, cold.summary.manifest_key);
        let retention = writer.options.adapter_receipt_retention;
        let (earlier, _) = Committed::read_head(&writer.db_log, writer.catalogs(), retention, None)
            .await.map_err(ReplayError::into_anomaly).unwrap();
        assert!(earlier.transactions.head().cold_archive(&table()).is_none());

        let mut expired = request.clone();
        expired.root.upload_expires = 1;
        let prior = writer.state().head;
        let error = writer.flush_writer().accept_job(&expired, JobReply::ColdOffloaded(other.clone())).await.unwrap_err();
        assert_eq!(error.code, rtdb_maintenance::errors::JOB_LATE);
        assert_eq!(writer.state().head, prior);
        assert!(writer.head().cold_archive(&table()).is_none());

        // A live tail keeps the catalog-only checkpoint from committing.
        writer.apply_transaction(&put(4, 3, "tail")).await.unwrap();
        assert_eq!(writer.flush_writer().accept_job(&request, JobReply::ColdOffloaded(winner.clone())).await.unwrap(),
            Some(Decision::Applied));
        assert_eq!(writer.flush_read().job_root().unwrap().digest, root.digest);
        let claims = CollectionRecords::new(&cell.store).log_tail_claims(DATABASE).await.unwrap();
        for key in published_keys(&winner.publication).unwrap() {
            assert!(claims.iter().any(|claim| claim.object == key));
        }
        let memory = MemoryBudget::new(8 << 20);
        let window = ColdReadWindow { from: Timestamp::MIN, to: Timestamp::MAX };
        if let OffloadLoss::ManifestBeforeCheckpoint = loss {
            cell.lose(&cold.summary.manifest_key).await;
            drop(writer);
            let recovered = cell.reader(DATABASE).await;
            assert!(recovered.state().holds_unrooted_publication());
            let head = recovered.head();
            assert_eq!(head.cold_archive(&table()).unwrap().manifests.as_slice(), std::slice::from_ref(&cold.summary));
            let failure = load_cold_tries(head.snapshot(), &recovered.buffers(), &memory, &table(), window, None, None)
                .await.err().unwrap();
            assert!(failure.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)));
            return;
        }
        let replayed = cell.reader(DATABASE).await;
        assert!(replayed.state().holds_unrooted_publication());
        for reader in [&writer, &replayed] {
            let head = reader.head();
            assert_eq!(head.cold_archive(&table()).unwrap().manifests.as_slice(), std::slice::from_ref(&cold.summary));
            assert_eq!(visible_docs_at(reader, historical).await, before);
        }
        for retry in [other, winner.clone()] {
            assert_ne!(writer.flush_writer().accept_job(&request, JobReply::ColdOffloaded(retry)).await.unwrap(),
                Some(Decision::Applied));
        }
        writer.flush_writer().flush().await.unwrap().unwrap();
        let reopened = cell.reader(DATABASE).await;
        assert!(!reopened.state().holds_unrooted_publication());
        assert_eq!(reopened.head().cold_archive(&table()), writer.head().cold_archive(&table()));
        assert_eq!(visible_docs_at(&reopened, historical).await, before);
        let end = reopened.state().head;
        let birth = rtdb_fold_persisted::durable_roots::birth_object(&cell.store, DATABASE).await.unwrap().unwrap();
        let initial = Committed::from_cold(DATABASE, writer.catalogs(), retention, &birth.opened().unwrap()).await.unwrap();
        for start in [initial, earlier] {
            let at_cut = Committed::read_through(&writer.db_log, writer.catalogs(), retention, end, Some(start))
                .await.map_err(ReplayError::into_anomaly).unwrap();
            let recovered = at_cut.transactions.head();
            assert_eq!(at_cut.head, end);
            assert_eq!(recovered.cut(), reopened.head().cut());
            assert_eq!(recovered.meta.witnessed_lo(), reopened.head().meta.witnessed_lo());
            assert_eq!(recovered.cold_archive(&table()), reopened.head().cold_archive(&table()));
            assert_eq!(at_cut.holds_unrooted_publication(), reopened.state().holds_unrooted_publication());
        }
        assert!(held.cold_archive(&table()).is_none());
        let pinned = held.catalog().tries(&table()).await.unwrap();
        assert!(pinned.files().iter().any(|file| winner.publication.publication().inputs.contains(&file.meta.object.name)));
        drop(pin);
        let published = writer.flush_read().job_root().unwrap();
        cell.child(DATABASE, published.through, published.digest).await;
        let child = cell.reader(CHILD).await;
        assert_eq!(child.head().cold_archive(&table()), reopened.head().cold_archive(&table()));
        let tries = load_cold_tries(child.head().snapshot(), &child.buffers(), &memory, &table(), window, None, None)
            .await.unwrap();
        if scoped {
            let mut branch = cell.writer(CHILD, 1).await;
            let mut prior = tries.clone();
            let mut changed_twice = vec![true; tries.len()];
            for (ticket, id) in [(5, 1), (6, 4)] {
                cell.at(41 * DAY + i64::from(ticket) * 120_000_000);
                cell.erase(&mut branch, &erase(ticket, id)).await.unwrap();
                branch.forks().retained_root(None).await.unwrap();
                rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(CHILD)).run_erasures(CHILD).await.unwrap();
                cell.past_lease();
                let reader = cell.reader(CHILD).await;
                let next = load_cold_tries(reader.head().snapshot(), &reader.buffers(), &memory, &table(), window, None, None)
                    .await.unwrap();
                assert_eq!(next.len(), prior.len());
                for ((previous, current), changed) in prior.iter().zip(&next).zip(&mut changed_twice) {
                    assert_eq!(current.key, previous.key);
                    *changed &= current.metadata_key() != previous.metadata_key();
                    read_metadata(&reader.buffers(), current.metadata_key(), Some(current), &memory).await.unwrap();
                }
                prior = next;
            }
            let index = changed_twice.iter().position(|changed| *changed).expect("a run rewritten by both erases");
            let final_run = &prior[index];
            assert_ne!(final_run.metadata_key(), tries[index].metadata_key());
            cell.lose(&final_run.metadata_key()).await;
            let after = cell.reader(CHILD).await;
            let selected = load_cold_tries(after.head().snapshot(), &after.buffers(), &memory, &table(), window, None, None)
                .await.unwrap();
            assert_eq!(selected[index].metadata_key(), final_run.metadata_key());
            let missing = read_metadata(&after.buffers(), selected[index].metadata_key(), Some(&selected[index]), &memory)
                .await.err().unwrap();
            assert!(missing.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)));
            let parent = cell.reader(DATABASE).await;
            let unchanged = load_cold_tries(parent.head().snapshot(), &parent.buffers(), &memory, &table(), window, None, None)
                .await.unwrap();
            assert_eq!(unchanged[index].metadata_key(), tries[index].metadata_key());
            assert_eq!(visible_docs_at(&parent, historical).await, before);
            return;
        }
        let trie = &tries[0];
        let key = trie.metadata_key();
        read_metadata(&child.buffers(), key.clone(), Some(trie), &memory).await.unwrap();
        let mut wrong = trie.clone();
        wrong.metadata_file.expected.as_mut().unwrap().sha256[0] ^= 1;
        assert!(read_metadata(&child.buffers(), key.clone(), Some(&wrong), &memory).await.is_err());
        cell.lose(&key).await;
        for reader in [&child, &reopened] {
            let failure = read_metadata(&reader.buffers(), key.clone(), Some(trie), &memory).await.err().unwrap();
            assert!(failure.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)));
        }
    }

    async fn compact_all(cell: &Cell, writer: &mut WriterCore) {
        let token = tokio_util::sync::CancellationToken::new();
        for _ in 0..8 {
            let root = writer.flush_read().job_root().unwrap();
            let requests = cell.jobs.compaction_requests(DATABASE, root).await.unwrap();
            if requests.is_empty() { return; }
            for request in requests {
                let reply = cell.jobs.build_reply(&request, &token).await.unwrap();
                writer.flush_writer().accept_job(&request, reply).await.unwrap();
            }
        }
        panic!("compaction did not run out");
    }

    /// Compacts everything due, then offloads the aged runs of the test table to its cold archive.
    pub(in crate::pipeline) async fn archive_aged_runs(cell: &Cell, writer: &mut WriterCore) {
        archive_aged_runs_of(cell, writer, &table()).await;
    }

    pub(in crate::pipeline) async fn archive_aged_runs_of(cell: &Cell, writer: &mut WriterCore, table: &TableRef) {
        compact_all(cell, writer).await;
        let root = writer.flush_read().job_root().unwrap();
        let request = cell.jobs.cold_offload_requests(DATABASE, root).await.unwrap().into_iter()
            .find(|request| matches!(&request.job, JobKind::ColdOffload { table: offered } if offered == table)).unwrap();
        let reply = cell.jobs.build_reply(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap();
        assert_eq!(writer.flush_writer().accept_job(&request, reply).await.unwrap(), Some(Decision::Applied));
    }

    /// The parent archived the first version of two rows, and the child selects one. Its root names no archived run, and its
    /// own files hold the selected row's first version, which only the archive held.
    #[tokio::test]
    async fn a_filtered_fork_holds_the_archived_versions_it_selects_and_no_other() {
        use rtdb_fold_persisted::{durable_roots::put_birth_root, persisted::{filtered_fork_rows, history::ForkFrom, whole_rows_at_cut}};
        use rtdb_history::fork_scope::ForkScopeFilter;
        use crate::test_support::{CHILD, typed_docs::{apply, define, put, table}};

        const DAY: i64 = 86_400_000_000;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut parent = cell.writer(DATABASE, 1).await;
        parent.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
        cell.at(10 * DAY);
        apply(&mut parent, DATABASE, 6, define()).await;
        apply(&mut parent, DATABASE, 1, put(b"left", 1, "first", None)).await;
        apply(&mut parent, DATABASE, 2, put(b"right", 1, "first", None)).await;
        cell.at(11 * DAY);
        apply(&mut parent, DATABASE, 3, put(b"left", 1, "second", None)).await;
        apply(&mut parent, DATABASE, 4, put(b"right", 1, "second", None)).await;
        parent.flush_writer().flush().await.unwrap().unwrap();
        cell.at(40 * DAY);
        apply(&mut parent, DATABASE, 5, put(b"right", 1, "fresh", None)).await;
        cell.at(40 * DAY + 120_000_000);
        parent.flush_writer().flush().await.unwrap().unwrap();
        archive_aged_runs_of(&cell, &mut parent, &table()).await;
        let cut = parent.head().cut();
        parent.flush_writer().park().await.unwrap();

        let mut parked = cell.storage.reader_state(DATABASE).await.unwrap();
        parked.forks().load_newest_root().await.unwrap();
        assert!(parked.head().cold_archive(&table()).is_some());
        let filter = ForkScopeFilter::family(table(), b"left").unwrap();
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let (position, time) = (cut.basis.position(), cut.system_time);
        let places = rtdb_fold_persisted::persisted::SelectedPlaces::default();
        let selected = filtered_fork_rows(&parked.head(), &parked.buffers(), &memory, &table(), &filter, &places, position, time).await.unwrap();
        assert!(selected.account.closes(u64::from(selected.rows.row_count())), "each file's other rows were left out for the filter");
        let selected = selected.rows;
        let bare = parked.head().clone().with_meta(Arc::new(parked.head().meta.rebuilt()));
        let without = filtered_fork_rows(&bare, &parked.buffers(), &memory, &table(), &filter, &places, position, time).await.unwrap().rows;
        assert!(without.row_count() < selected.row_count(), "the archive alone holds the first version");

        let origin = parked.forks().cold_fork_point(CHILD, ForkFrom::Position(position)).await.unwrap();
        let birth = parked.forks()
            .filtered_birth(CHILD, &origin, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, &filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
        cell.logs.observer(CHILD).adopt_fork(birth.root.clone(), birth.basis.clone()).await.unwrap();

        let child = cell.reader(CHILD).await;
        let head = child.head();
        assert!(head.meta.cold_index().is_empty(), "an archived run holds the other row too");
        let held = whole_rows_at_cut(&head, &child.buffers(), &memory, &table(), head.cut().basis.position(), head.cut().system_time).await.unwrap().rows;
        assert_eq!(held.row_count(), selected.row_count(), "every selected version once, and no other row's");
    }

    /// The rows of a table leave the live index with the record of its file, so no head that a log gives holds a row in a file
    /// and live. This one is put together by hand. A rebuild still takes such a row once, because a file that held it twice
    /// could never be merged. A batch time is in a file and live until its whole group landed.
    #[tokio::test]
    async fn a_rebuild_takes_a_row_once_while_its_flush_is_not_absorbed() {
        use rtdb_fold_core::temporal::time_map::batches_table;
        use rtdb_fold_persisted::{head::HeadState, persisted::whole_rows_at_cut};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        cell.at(1_000_000);
        writer.apply_transaction(&put(1, 1, "one")).await.unwrap();
        writer.apply_transaction(&put(2, 2, "two")).await.unwrap();
        let live = writer.head().live().clone();
        writer.flush_writer().flush().await.unwrap().unwrap();
        let flushed = writer.head();
        assert_eq!(flushed.live().row_count(), 0);
        let both = HeadState::from_parts(
            flushed.catalog().as_ref().clone(), Arc::clone(&flushed.meta), live, flushed.snapshot().lineage_keys().clone(),
        ).unwrap();

        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let cut = flushed.cut();
        for table in [table(), batches_table()] {
            let count = async |head: &HeadState| {
                let read = whole_rows_at_cut(head, &writer.buffers, &memory, &table, cut.basis.position(), cut.system_time).await.unwrap();
                let rows = read.rows.row_count();
                assert!(read.account.closes(u64::from(rows)), "every row of the file and of the live index is accounted for");
                rows
            };
            let alone = count(&flushed).await;
            assert!(alone >= 2, "{table}");
            assert_eq!(count(&both).await, alone, "{table}");
        }
    }

    /// The same state read for a filtered fork. Its birth file holds each version of the selected row once.
    #[tokio::test]
    async fn a_filtered_rebuild_takes_a_row_once_while_its_flush_is_not_absorbed() {
        use rtdb_fold_persisted::{head::HeadState, persisted::{SelectedPlaces, filtered_fork_rows}};
        use rtdb_history::fork_scope::ForkScopeFilter;
        use crate::test_support::typed_docs::{apply, define, put, table};

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        cell.at(1_000_000);
        apply(&mut writer, DATABASE, 6, define()).await;
        apply(&mut writer, DATABASE, 1, put(b"left", 1, "first", None)).await;
        apply(&mut writer, DATABASE, 2, put(b"right", 1, "first", None)).await;
        apply(&mut writer, DATABASE, 3, put(b"left", 1, "second", None)).await;
        let live = writer.head().live().clone();
        writer.flush_writer().flush().await.unwrap().unwrap();
        let flushed = writer.head();
        assert_eq!(flushed.live().row_count(), 0);
        let both = HeadState::from_parts(
            flushed.catalog().as_ref().clone(), Arc::clone(&flushed.meta), live, flushed.snapshot().lineage_keys().clone(),
        ).unwrap();

        let filter = ForkScopeFilter::family(table(), b"left").unwrap();
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let cut = flushed.cut();
        let count = async |head: &HeadState| {
            let read = filtered_fork_rows(
                head, &writer.buffers, &memory, &table(), &filter, &SelectedPlaces::default(), cut.basis.position(), cut.system_time,
            ).await.unwrap();
            let rows = read.rows.row_count();
            assert!(read.account.closes(u64::from(rows)), "every row of the file and of the live index is accounted for");
            rows
        };
        let alone = count(&flushed).await;
        assert!(alone >= 2, "both puts of the selected row");
        assert_eq!(count(&both).await, alone);
    }

    /// Unrun. An erase that names no row of an aged file makes the file older than the table's latest erase. The file leaves for the
    /// archive once the audit of that erase passed, and not before. The record names the erase, and the archive is settled through it.
    #[tokio::test]
    async fn an_aged_file_leaves_only_after_the_erase_that_followed_it_was_asked() {
        use crate::pipeline::tests::erase;

        const DAY: i64 = 86_400_000_000;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
        cell.at(10 * DAY);
        writer.apply_transaction(&put(1, 1, "v1")).await.unwrap();
        cell.at(11 * DAY);
        writer.apply_transaction(&put(2, 1, "v2")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        cell.at(40 * DAY);
        writer.apply_transaction(&put(3, 2, "fresh")).await.unwrap();
        cell.at(40 * DAY + 120_000_000);
        writer.flush_writer().flush().await.unwrap().unwrap();
        compact_all(&cell, &mut writer).await;

        cell.erase(&mut writer, &erase(4, 2)).await.unwrap();
        writer.flush_writer().flush().await.unwrap().unwrap();
        let last = writer.head().catalog().last_erase(&table()).expect("the erase is the table's latest");
        let offered = async |writer: &WriterCore| {
            let root = writer.flush_read().job_root().unwrap();
            cell.jobs.cold_offload_requests(DATABASE, root).await.unwrap().into_iter()
                .find(|request| matches!(&request.job, JobKind::ColdOffload { table: offered } if *offered == table()))
        };
        assert!(offered(&writer).await.is_none(), "no audit of the erase passed yet");

        rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
        assert!(offered(&writer).await.is_some(), "the erase was asked about the file");

        // A root that names files from before the erase owes it a job, and until an audit judged that root the file stays.
        let root = writer.flush_read().job_root().unwrap();
        cell.passes.owe_root(DATABASE, DATABASE, (root.through, root.digest), None).await.unwrap();
        assert!(offered(&writer).await.is_none(), "no audit judged the root that owes the job");
        rtdb_erasure::Collector::over(&cell.passes, cell.keeper_time(DATABASE)).run_erasures(DATABASE).await.unwrap();
        let request = offered(&writer).await.expect("the audit judged the root");
        let reply = cell.jobs.build_reply(&request, &tokio_util::sync::CancellationToken::new()).await.unwrap();
        let JobReply::ColdOffloaded(offload) = &reply else { panic!("an offload was asked for") };
        assert_eq!(offload.publication.cold_replacement().unwrap().asked_through(), Some(last));
        assert_eq!(writer.flush_writer().accept_job(&request, reply).await.unwrap(), Some(Decision::Applied));
        let archive = writer.head().cold_archive(&table()).cloned().expect("the aged file is archived");
        assert!(archive.manifests.iter().all(|manifest| manifest.erase_settled_through == last));
    }

    /// A restore below an offloaded run rewrites no archive, so the archive still needs the restore's cap after every hot
    /// file was rewritten. The run holds the end of row 1's first version, which the restore undid.
    #[tokio::test]
    async fn a_restore_below_an_offloaded_run_keeps_its_cap_once_the_hot_files_are_rewritten() {
        use crate::pipeline::tests::visible_docs;

        const DAY: i64 = 86_400_000_000;
        let cell = Cell::new();
        cell.create(DATABASE).await;
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();
        cell.at(10 * DAY);
        writer.apply_transaction(&put(1, 1, "v1")).await.unwrap();
        let kept = writer.head().cut();
        cell.at(11 * DAY);
        writer.apply_transaction(&put(2, 1, "v2")).await.unwrap();
        let undone = writer.head().cut();
        writer.flush_writer().flush().await.unwrap().unwrap();
        cell.at(40 * DAY);
        writer.apply_transaction(&put(3, 2, "fresh")).await.unwrap();
        cell.at(40 * DAY + 120_000_000);
        writer.flush_writer().flush().await.unwrap().unwrap();

        archive_aged_runs(&cell, &mut writer).await;
        let archive = writer.head().cold_archive(&table()).cloned().expect("the ended version is archived");

        writer.forks().restore_to(kept.system_time).await.unwrap();
        let marker = writer.head().meta.last_restore_marker().unwrap();
        compact_all(&cell, &mut writer).await;
        let hot = writer.head().catalog().tries(&table()).await.unwrap();
        assert!(hot.files().iter().all(|file| file.capped_at > marker), "no hot file needs the cap");
        assert_eq!(writer.head().cold_archive(&table()), Some(&archive));

        assert!(writer.forks().settle_fork_caps().await.unwrap(), "the archived run needs it");
        writer.erasure_work().reclaim_keys().await.unwrap();
        for reader in [writer, cell.reader(DATABASE).await] {
            assert_eq!(reader.head().meta.fork_caps().len(), 1);
            assert_eq!(visible_docs(&reader).await, 1, "row 1 as it was, and not the later row 2");
            let refused = rtdb_fold_persisted::read::read(&reader.head(), None, undone).unwrap_err();
            assert_eq!(refused.code.name, rtdb_value::error::CUT_UNDONE);
        }
    }

    #[tokio::test]
    async fn live_job_pass_graduates_aged_runs_to_cold_parquet_and_offloads_cold_manifest_onto_head() {
        const DAY: i64 = 86_400_000_000;

        let cell = Cell::new();
        cell.create(DATABASE).await;
        let pipeline = crate::WriterHandle::new(cell.writer(DATABASE, 1).await);
        // Keep history long enough that aged historical versions survive past the 14-day warm window.
        pipeline.set_history_window(Duration::from_secs(90 * 86_400)).await.unwrap();

        cell.at(10 * DAY);
        pipeline.transact(put(1, 1, "v1")).await.unwrap();
        cell.at(11 * DAY);
        pipeline.transact(put(2, 1, "v2")).await.unwrap();
        let _ = pipeline.flush().await.unwrap();
        assert!(pipeline.job_root().await.unwrap().is_some());

        cell.at(40 * DAY);
        pipeline.transact(put(3, 2, "fresh")).await.unwrap();
        cell.at(41 * DAY);
        let _ = pipeline.flush().await.unwrap();
        assert!(pipeline.job_root().await.unwrap().is_some());

        let token = tokio_util::sync::CancellationToken::new();
        let dispatcher = rtdb_maintenance::jobs::JobDispatcher::new(Arc::clone(&cell.jobs), Arc::new(Local));
        let turns = rtdb_maintenance::jobs::PlanningTurns::default();
        for _ in 0..3 {
            if !dispatcher.pass(DATABASE, &pipeline, &turns, &token).await.unwrap() {
                break;
            }
        }

        let head = pipeline.applied_head().await.unwrap();
        let archive = head.cold_archive(&table()).expect("aged cold Parquet run offloaded onto HeadState / DbHead");
        assert_eq!(archive.len(), 1);
        assert_eq!(archive.manifests[0].run_count, 1);

        let hot_tries = head.catalog().tries(&table()).await.unwrap();
        assert!(
            hot_tries.files().iter().all(|file| file.meta.class != rtdb_format::trie::FileClass::Historical),
            "offloaded historical run must leave the hot catalog",
        );

        let memory = MemoryBudget::new(8 << 20);
        let manifest = rtdb_catalog::read_cold_manifest(&cell.store, &archive.manifests[0].manifest_key, &memory)
            .await
            .unwrap();
        assert_eq!(manifest.entries.len(), 1);
        let cold_bytes = cell.store
            .read_object(&manifest.entries[0].data_key, rtdb_store::ObjectRead::Whole)
            .await
            .unwrap();
        assert_eq!(rtdb_format::detect_format(&cold_bytes), Some(rtdb_format::DataFormat::Parquet));

        let after_root = pipeline.job_root().await.unwrap().unwrap();
        assert!(
            cell.jobs.cold_offload_requests(DATABASE, after_root).await.unwrap().is_empty(),
            "offloaded cold runs are never scheduled for offload again",
        );
    }
}

#[cfg(test)]
mod scan_tests {
    use rtdb_log::{SegmentLogError, segment_log::ScanError};

    use super::*;

    #[tokio::test]
    async fn resident_chain_consumes_only_complete_digests_in_physical_order() {
        let born = rtdb_tx::replay::seeded_chain(uuid::Uuid::from_u128(7), Lsn(4));
        let seed = born.covering(4).unwrap();
        let first = [1; 32];
        let second = [2; 32];
        let read = |target, frames| ChainScan::Applied { chain: born, target: Lsn(target), frames }.read();
        assert_eq!(read(4, Vec::new()).await.unwrap().covering(4), Some(seed));
        let linked = read(6, [first, second].concat()).await.unwrap();
        assert_eq!(linked.covering(6), Some(chain_link(chain_link(seed, first), second)));
        assert_eq!(linked.covering(5), None);
        for (target, frames) in [(5, vec![0; 33]), (5, vec![0; 64]), (6, vec![0; 32]), (3, Vec::new())] {
            assert_eq!(read(target, frames).await.err().unwrap().code.name, "rtdb/flush-chain");
        }
    }

    #[test]
    fn record_scan_flush_chain_faults_on_missing_or_backward_records() {
        for error in [ScanError::Gap, ScanError::Regressed] {
            let fault = flush_chain_scan_error(error);
            assert_eq!(fault.category(), AnomalyCategory::Fault);
            assert_eq!(fault.code.name, "rtdb/flush-chain");
        }
        assert_eq!(flush_chain_scan_error(ScanError::Trimmed { floor: Lsn(3) }).code.name, rtdb_value::error::HISTORY_WINDOW);
        assert_eq!(flush_chain_scan_error(ScanError::Read(SegmentLogError::Unavailable)).code.name, "rtdb/log-unavailable");
    }
}
