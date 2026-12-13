//! The port a database's writer reaches the shard runtime through (SHARD-v2 §2, N3 of the crate-graph review).
//!
//! The single-log writer answers "how does one seat sequence, apply and flush one log". How N such writers over N logs
//! behave as one database is the shard runtime, which sits above the writer and implements [`Plane`]. The writer holds
//! the implementation its opener was given (`WriterOptions::plane`) and, once the seated writer starts shards
//! ([`Plane::start`]), the runtime's state as an opaque box only the same implementation downcasts
//! ([`WriterCore::plane_state`]). Every place the pipeline branches on "the database runs shards" is one method here;
//! each is answered by the runtime at N > 1 and is never called at N = 1, where no state runs and today's pipeline runs.
//!
//! [`Plane::call`] carries the typed requests of the runtime's own handle (a split, a merge, a pin, a read side): the
//! writer transports an opaque request to the actor task and an opaque answer back, and interprets neither, so it is not
//! a way into the core.
//!
//! Staged publication at N > 1 ([`Plane::publication`]): each part lives at the owner of its cells, and
//! [`crate::publication::Directory::prepare_publish_across`] assembles the manifest-bound write of every owner's parts, with each
//! owner's settlement, which the runtime routes as one `Xact` through the path [`Plane::write`] takes (SHARD-v2 R37, R57 §7).

use std::{any::Any, collections::BTreeSet, num::NonZeroU32, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_fold_core::erasure::{LedgerMark, LineageErasures};
use rtdb_fold_persisted::head::HeadState;
use rtdb_tx::{floor::FloorRaise, request::FamilyResolution, transact::{GuardedWrite, Receipt}, typed::routers::RouterCommit};
use rtdb_index::{generation::RouterRetirement, kept_total::KeptTotalIdentity};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

use super::{WriterCore, writer::{Origin, SealJob}};
use super::turns::TurnAuthority;
use crate::reclaim::{ShardEvidence, WriterReclaim};

/// A request of the shard runtime's own handle, carried to the writer's actor task and interpreted by [`Plane::call`].
pub type PlaneRequest = Box<dyn Any + Send>;

/// The answer to a [`PlaneRequest`].
pub type PlaneAnswer = Box<dyn Any + Send>;

/// What the writer's ordered record of a change-feed cursor pin admitted (SHARD-v2 R62), for the shard runtime to hold on every owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CursorPinOrder {
    /// An enrollment recorded at `enrollment`, holding history from `after` until `window` ends. One recorded under a name whose
    /// earlier enrollment is still live supersedes it ([`Plane::cursor_pin`]).
    Enroll { enrollment: Version, after: Version, window: rtdb_history::history_pin::CursorPinWindow },
    /// An acknowledgement of the enrollment recorded at `enrollment`, moving its hold up to `after`.
    Acknowledge { enrollment: Version, after: Version },
}

/// What the shard runtime vouches for before the writer orders a change-feed cursor pin at `after` (SHARD-v2 R62): the cut across every
/// owner, resolved where the writer's own head cannot answer, and the hold that keeps every owner's retention at that cut until the
/// ordered pin is installed on all of them. The writer drops it after [`Plane::cursor_pin`], never before.
pub struct CursorCover {
    /// The system time of the version line at `after`, from home's ledger or the owners' durable streams. `None` where the writer's own
    /// head answers it (a database of one shard).
    pub time: Option<Timestamp>,
    /// The newest version the retained certified cut covers: a position above it is no version every owner can vouch for. `None` where
    /// the writer's own head bounds it (a database of one shard).
    pub certified: Option<Version>,
    _held: Option<Box<dyn Any + Send>>,
}

impl CursorCover {
    /// The cover of a database of one shard: the writer's own head and batch table answer, and nothing else is held (N = 1).
    pub fn local() -> Self { Self { time: None, certified: None, _held: None } }

    /// A cover of every owner at `after`: `held` keeps their retention and is released when the cover drops.
    pub fn across_owners(time: Timestamp, certified: Version, held: impl Any + Send) -> Self {
        Self { time: Some(time), certified: Some(certified), _held: Some(Box::new(held)) }
    }
}

/// What the shard runtime vouches for before the writer orders a named history hold at `after` (R76): the version line's bounds, and no
/// read cover. A hold is admitted by every owner's durable floor ([`Plane::named_floors`]), which an owner refuses `CUT_RETIRED` where
/// it already retired the hold's history, so no owner needs a reader here, a seated one included.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HoldBound {
    /// The newest version the retained certified cut covers: a position above it is no version every owner can vouch for. `None` where
    /// the writer's own head bounds it (a database of one shard).
    pub certified: Option<Version>,
    /// The system time of the version line at `after`, from home's ledger. `None` where the writer's own batch table answers it.
    pub time: Option<Timestamp>,
}

impl HoldBound {
    /// The bound of a database of one shard: the writer's own head and batch table answer (N = 1).
    pub fn local() -> Self { Self { certified: None, time: None } }
}

/// A declared loss of the home of a database of shards, as the shard runtime composes its successor `D′` (SHARD-v2 R60 §2 H1–H5, §6
/// RV2, seam S5): the lost database's log, whose sibling owner databases the procedure seats, its newest durable checkpoint, the
/// root of roots that checkpoint names, installed in the reader core the hook is asked on, at log position `at` with top-page digest
/// `root` and version frontier `frontier` (`f_H`), and `child`, the successor's database.
#[derive(Clone)]
pub struct LostHome {
    pub log: rtdb_log::DatabaseLog,
    pub durable: logkeeper_contract::Checkpoint,
    pub at: u64,
    pub root: [u8; 32],
    pub frontier: Version,
    pub child: Uuid,
}

/// `D′`'s birth as the shard runtime composed it (SHARD-v2 R60 §2 H2–H5, R60 P1 §4, u = C), which [`crate::Forks::fork_lost`] writes
/// as `D′`'s own root, cut `DeclaredLoss`:
///
/// - `composed`: the root of roots `D′` is born on (the lost checkpoint's), the cut `C` and its time, the head composed from home's
///   durable image and every owner's root at `C` with no shard root, its line starting at `first` and the lost database's cursor
///   holds at or below `C` carried, and every owner database it references before its catalog is durable (§6);
/// - `first`: `F′` (RV2), above the lost head's version ceiling and every version a surviving stream holds;
/// - `retired`: every database a `Prepare` of the lost database created (H5), recorded for disposal once `D′` materialized its
///   ancestry and every carried hold passed `C` or lapsed;
/// - `predecessors`: the databases whose roots `D′`'s files are inherited from, home's and each listing's, each of whose K11
///   completions `D′`'s re-purge reads before it serves (RE5(b)).
pub struct ComposedSuccessor {
    pub composed: super::fork::placed::ComposedChild,
    pub first: Version,
    pub retired: BTreeSet<Uuid>,
    pub predecessors: BTreeSet<Uuid>,
    pub sources: SuccessorSources,
}

/// What `D′`'s deadline state at birth is composed from (SHARD-v2 R60 P1 §4, seam D, `u = C`): the cut `C` on the lost line with its
/// time, and every owner's root at or above `C` with the database it lies in, the survivors' as their transient seats flushed them
/// and the lost owners' as home's checkpoint lists them. The cell reads each listing's deadline state from them: home's checkpoint
/// alone lists no survivor root at `C`.
#[derive(Clone, Debug)]
pub struct SuccessorSources {
    pub cut: rtdb_value::coord::TimedCut,
    /// The lost Home's certificate of `C`, carried opaque to the successor's birth.
    pub certificate: Option<rtdb_history::evidence::PlacedEvidence>,
    pub owners: Vec<SuccessorOwner>,
}

/// An owner catalog already opened through the successor's registered source and replayed to the cut.
#[derive(Clone, Debug)]
pub struct SuccessorOwner {
    pub database: Uuid,
    pub root: rtdb_fold_persisted::catalog::ShardRoot,
    pub head: HeadState,
}

/// Seals a continuing Home frame using the appender selected by its authenticated prefix.
#[async_trait]
pub trait ContinuingAppender: Send + Sync {
    async fn append(
        &self, log: &rtdb_log::segment_log::SegmentLog, segment: logkeeper_contract::SegmentId, at: logkeeper_contract::Lsn,
        stream: rtdb_history::frame_header::FrameCoordinates,
        entry: &mut rtdb_log::segment_log::Entry<rtdb_format::log_record::ContinuingRecord>,
    ) -> Result<rtdb_log::segment_log::PreparedFrame>;
}

/// What a writer's pipeline asks of the shard runtime. The runtime's state lives in the writer core
/// ([`WriterCore::plane_state`]) from [`Plane::start`] until a park; every method but [`Plane::start`], [`Plane::call`],
/// [`Plane::shard_heads_through`] and [`Plane::follower_shard_heads`] is called only while it runs.
#[async_trait]
pub trait Plane: Send + Sync + 'static {
    /// Builds the runtime of this seated writer for a database of `shards` shards, home included, hands home the writer's
    /// log and installs the state ([`WriterCore::install_plane`]). Asked again for as many shards as it runs, it is done.
    async fn start(&self, core: &mut WriterCore, shards: NonZeroU32) -> Result<()>;

    fn frame_agreement(&self, _: &rtdb_fold_persisted::history::DbHead) -> Option<&'static dyn crate::record_protection::FrameAgreement> {
        None
    }

    fn continuing_appender(&self, _: &rtdb_fold_persisted::history::DbHead) -> Option<&'static dyn ContinuingAppender> {
        None
    }

    fn placed_replay(&self) -> Option<&'static dyn rtdb_tx::replay::PlacedReplay> { None }

    async fn continue_replay(
        &self, _: &rtdb_log::segment_log::SegmentLog, _: &rtdb_fold_persisted::catalog::roots::Catalogs, _: std::time::Duration,
        at: logkeeper_contract::Lsn, through: logkeeper_contract::Lsn, kind: rtdb_log::segment_log::ExtensionKind, resume: rtdb_tx::replay::Committed,
    ) -> std::result::Result<rtdb_tx::replay::Committed, rtdb_tx::replay::ReplayError> {
        Err(rtdb_tx::replay::ReplayError::Extension { at, through, kind, resume: Box::new(resume) })
    }

    /// Checks the selected authenticated prefix before first-open replay decodes its contents.
    async fn scan_first_open(
        &self, _: &WriterCore, _: &rtdb_log::DatabaseLog, _: Option<&rtdb_log::segment_log::SegmentLog>,
        _: &rtdb_tx::replay::Committed, _: logkeeper_contract::Lsn,
    ) -> Result<()> {
        Ok(())
    }

    /// Extra admission floor of a read-only open, if the selected runtime has a checked cutover.
    async fn checked_read_floor(&self, core: &WriterCore, log: &rtdb_log::DatabaseLog) -> Result<Option<Version>>;

    /// Home's head, `None` while the runtime has no home writer.
    fn home_head(&self, core: &WriterCore) -> Option<HeadState>;

    /// Home's writer epoch, under which home appends for every shard.
    fn home_epoch(&self, core: &WriterCore) -> Option<u64>;

    /// Drains the ordered home, including granted appends, for one namespace rebuild.
    async fn drain_fence_lineage(
        &self, _: &mut WriterCore, _: rtdb_typed::fence::FenceNamespace, _: uuid::Uuid,
    ) -> Result<logkeeper_contract::Lsn> { Err(unsupported()) }

    /// Restarts the current open's enrollment after the rebuilt store edition is visible.
    async fn resume_fence_lineage(
        &self, _: &mut WriterCore, _: rtdb_typed::fence::FenceNamespace, _: uuid::Uuid,
    ) -> Result<()> { Err(unsupported()) }

    /// Installs an observed revocation delta through Home's existing ordered global path.
    async fn ingest_principal_revocations(
        &self, _: &mut WriterCore, _: &rtdb_value::principal_revocation::PrincipalRevocations,
    ) -> Result<()> { Err(unsupported()) }

    /// The lowest system time a reader pinned on a shard holds (home's pins; each other shard's own database keeps its own).
    fn pinned_floor_time(&self, core: &WriterCore) -> Option<Timestamp>;

    /// Hands the shards' flushes the lineage chain's erase ledgers as last read.
    fn erasures(&self, core: &WriterCore, erased: Arc<LineageErasures>, mark: Option<LedgerMark>);

    /// Starts every writer an operation left at rest again, and answers the signal a lane asks a flush with.
    fn tick(&self, core: &mut WriterCore) -> Arc<Notify>;

    /// Routes a queued write to the queue of the shard writer that owns its anchor place.
    async fn write(&self, core: &mut WriterCore, seal_jobs: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin);

    /// Orders reaction enrollment and cursor edits across their custody owners. The implementation must put each
    /// matched owner's reaction projection in that owner's append, and advance a multi-owner cursor atomically.
    async fn write_reaction(&self, _core: &mut WriterCore, _seal_jobs: &mpsc::UnboundedSender<SealJob>, _request: GuardedWrite, origin: Origin) {
        origin.refuse(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED,
            "The shard plane does not provide reaction custody"));
    }

    /// The Exact seal of a durable typed submit.
    async fn seal(&self, core: &mut WriterCore, receipt: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)>;

    /// Flushes every shard and publishes the root of roots.
    async fn flush(&self, core: &mut WriterCore) -> Result<Option<Lsn>>;

    /// The flush a shard over its `U` asks.
    async fn enforce_flush(&self, core: &mut WriterCore) -> Result<()>;

    /// Merges every shard into home and hands the log back to the single writer before either park.
    async fn merge_for_park(&self, core: &mut WriterCore) -> Result<()>;

    async fn edit_census(&self, core: &mut WriterCore, declaration: rtdb_format::census::CensusRegister) -> Result<()>;

    async fn resolve_family(&self, core: &mut WriterCore, resolution: &FamilyResolution) -> Result<Receipt>;

    async fn lineage_mask(
        &self, core: &mut WriterCore, erases: Vec<([u8; 16], u64)>, masks: &LineageErasures,
        subjects: rtdb_fold_persisted::history::MaskedTextSubjects,
    ) -> Result<()>;

    async fn raise_floor(&self, core: &mut WriterCore, requested: u64) -> Result<FloorRaise>;

    /// Collects each shard's own database and answers every shard's collected prefix on home's line.
    async fn collection_evidence(&self, core: &WriterCore, reclaim: &dyn WriterReclaim) -> Vec<ShardEvidence>;

    /// Drives the disposal of the retired owners of the lost home this database succeeds (SHARD-v2 R60 §2 H5, R1): each database a
    /// `Prepare` of the lost home created is ended and disposed of as every retired database is, once this database materialized its
    /// fork ancestry and every cursor hold it carried passed the cut. A pass that cannot finish one changes nothing and is tried again
    /// by the next collection. Nothing for a database that succeeds no lost home of shards, which is every database at N = 1.
    async fn dispose_lost_owners(&self, core: &WriterCore, reclaim: &dyn WriterReclaim);

    /// The erase by unit `receipt` acknowledges, ledgered and its family-resolution due armed.
    async fn ledger_erase(&self, core: &mut WriterCore, receipt: Receipt) -> Result<Receipt>;

    /// One calibration pass of every shard writer that runs here.
    async fn calibrate_routers(&self, core: &mut WriterCore) -> Result<usize>;

    async fn retire_routers(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, members: &BTreeSet<Uuid>, models: &BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>>;

    async fn confirm_kept_totals(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, members: &BTreeSet<Uuid>, carried: &BTreeSet<KeptTotalIdentity>,
    ) -> Result<BTreeSet<KeptTotalIdentity>>;

    /// Fences the writes and flush of every shard database of `members` that runs here against the committed family mask of the
    /// erase by unit at `erased_at` (SHARD-v2 R52, R53), once the shard applied it, answering one witness per database.
    async fn fence_owners(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, members: &BTreeSet<Uuid>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::OwnerFence>>;

    /// Logs, on every shard that runs here, the K11 completions of the erase at `erased_at`, which closed `units`, that `owed`
    /// names by owner database (R60 RE5(a)), and roots them, answering one mark per (owner, pass) logged. None at N = 1,
    /// where no owner awaits a checkpoint.
    async fn log_purges(
        &self, core: &mut WriterCore, erased_at: Version, issuer: Uuid, units: &BTreeSet<[u8; 32]>,
        owed: &std::collections::BTreeMap<Uuid, BTreeSet<[u8; 16]>>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>>;

    async fn commit_router(&self, core: &mut WriterCore, planned: LedgerMark, request: RouterCommit) -> Result<Receipt>;

    /// The status of a receipt anchored at `anchor` read where the shard that owns the anchor serves it, `None` where the
    /// owner is home or runs elsewhere (home's state answers).
    async fn tx_status_at(
        &self, core: &mut WriterCore, key: &[u8], namespace: Option<[u8; 32]>, anchor: rtdb_value::id::Place, wanted: rtdb_tx::transact::ReceiptMatch,
    ) -> Result<Option<Receipt>>;

    /// The heads of the shards other than home at the cut `through` of home's log, which ends at `end`, `home` being home's
    /// head there; the census of the database sums them. Callable on a follower, with no runtime started.
    async fn shard_heads_through(&self, core: &WriterCore, home: &HeadState, end: Lsn, through: Version) -> Result<Vec<HeadState>>;

    /// The owners of a placed family member, settled for a fence instance and read certified at the member's capture cut,
    /// with every owner of its retained window that left the placement (§2.10-H.3, H.13.2, H.14, H.19 U11). `home` is the
    /// member's head at its settled Home position `end`.
    async fn family_hold_owner_heads(
        &self, capture: &crate::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState, end: Lsn,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<Vec<HeadState>>;

    /// The owners of a family member's placed incarnation that its restore at `restore_at` undid, read certified at the cut below
    /// that restore; `before` is the member's root at `through`, the newest below the restore (§2.10-H.3, H.19 G10).
    async fn family_hold_undone_owner_heads(
        &self, capture: &crate::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, before: &HeadState, through: Lsn,
        restore_at: Version,
    ) -> Result<Vec<HeadState>>;

    /// Settles every owner stream of a placed family member for a fence instance (§2.10-H.15.2, H.16).
    async fn family_hold_settle_owners(
        &self, capture: &crate::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState,
        instance: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<()>;

    /// The placed issuer's owners of its retained window that left the placement by `home`'s cut, each read certified at the end
    /// of its tenure, or through the receiver of the merge that retired it (§2.10-H.2.4, H.14, H.15.0): the immutable givers a
    /// hold captures before its allocation. HT is checked first. Its live owners are read at the grant, under its X1 holds.
    async fn family_hold_giver_heads(
        &self, capture: &crate::erasure::FamilyCapture, log: &rtdb_log::segment_log::SegmentLog, home: &HeadState,
    ) -> Result<Vec<HeadState>>;

    /// Holds a change-feed cursor's retention on every owner of the database (SHARD-v2 R62), after the writer's ordered record
    /// admitted `order` under `name`. The record is the pin; this makes every shard keep the history it names, the owners the cursor's
    /// position has had and will have alike. Called for every database, N = 1 included, where no runtime runs and the pin register of
    /// the one log is the whole cover. The hold is monotone, never renews its fixed deadline, and an enrollment under a live name
    /// supersedes the earlier one without extending it.
    async fn cursor_pin(&self, core: &WriterCore, name: &str, order: CursorPinOrder) -> Result<()>;

    /// Secures every owner a cursor pin at `after` touches **before** the writer orders it (SHARD-v2 R62): resolves `after` against the
    /// retained certified cut, which a version only a remote owner holds needs (the writer's own head knows no more than its stream),
    /// takes its time from home's ledger or, where that was lost, the owners' durable streams, and holds the cut's retention on every
    /// owner, historical givers included, through home's read leases, refusing [`CUT_RETIRED`](crate::errors::CUT_RETIRED) where any
    /// owner already retired it. The call runs on the writer's task between two of its requests, so it is serialized with the floor
    /// raises, the placement publications and the collection that run there. The returned cover is held until the ordered pin is
    /// installed ([`Plane::cursor_pin`]), so no owner can trim the cut in between; moving a pin up secures the later cut's owners
    /// before the earlier cut's hold is released. At one shard it is [`CursorCover::local`].
    async fn cursor_cover(&self, core: &WriterCore, after: Version) -> Result<CursorCover>;

    /// Has every owner of the database durably take the whole set of its live named holds from the applied head (R76), and answers once each
    /// one did: home's own record is home's floor, and every other owner covering the database, co-located or seated on another node,
    /// appends to its own stream the holds it lacks and the releases of those the set no longer names, before it acknowledges. A hold
    /// is admitted, and a release done, only once this answered; an owner that does not take it within the wait refuses the call Busy
    /// and the set stays posted, so a repeat of the verb finishes it. Called for every database: at one shard, where no runtime runs,
    /// the one log's pin register is every owner's floor and it answers at once.
    async fn named_floors(&self, core: &mut WriterCore) -> Result<()>;

    /// The bounds a named history hold at `after` is ordered under (R76, [`HoldBound`]): the retained certified cut, refusing
    /// `basis-retired` above it, and the version line's time at `after`. It takes no reader of any owner: the hold is admitted by every
    /// owner's durable floor, not by a read cover ([`Plane::cursor_cover`] is a cursor read's). At one shard it is [`HoldBound::local`].
    async fn hold_bound(&self, core: &WriterCore, after: Version) -> Result<HoldBound>;

    /// Exposes Home's tenure-bound reservation authority outside the writer task, so lease renewal holds no writer request.
    /// A plane without Home answers its in-process reservation interface.
    async fn turns(&self, core: &mut WriterCore) -> Result<Arc<dyn TurnAuthority>>;

    /// Runs a staged-publication verb of a database of shards (SHARD-v2 R37, R57 §7) after the writer checked its binding, its
    /// database and key, and home's receipt of it: a Stage at the owner of the part's cells, an Abandon at every owner that holds
    /// a part, and a Publish as one `Xact` decision, anchored at home, that installs every owner's parts at one grant and settles
    /// each owner's staging root in its share. `ground` is the staging ground this writer supplies for the verb, and serves it
    /// only. Never called at N = 1, where the writer stages in its own root.
    async fn publication(
        &self, core: &mut WriterCore, ground: crate::publication::StagingGround, op: crate::publication::PublicationOp,
    ) -> Result<crate::publication::PublicationAnswer>;

    /// The newest root of each shard other than home whose writer runs in this process, each in the shard's own catalog, as the
    /// database's job loop plans that shard's maintenance at it (SHARD-v2 §2, §5.1 K11): planned under the database writer's
    /// compaction `horizon` and `epoch`. A shard seated on another node is maintained there. None at N = 1.
    fn retirement_owners(&self, core: &WriterCore) -> Result<Vec<rtdb_maintenance::jobs::RetirementOwner>>;

    fn owner_job_roots(&self, core: &WriterCore, horizon: Timestamp, epoch: u64) -> Vec<rtdb_maintenance::jobs::JobRoot>;

    /// Publishes a maintenance job's output, or a derived file, into the own catalog of `owner`, a shard other than home that
    /// runs in this process (SHARD-v2 §2, §5.1 K11): the shard's writer decides it over its catalog, as home's writer decides
    /// one over home's, refuses it `rtdb/publish-ledger-overtaken` where an erase ledger of the chain moved past `request`'s
    /// mark, folds it, and writes the shard's root, which home's next root of roots lists. Never called at N = 1.
    async fn publish_owner_job(
        &self, core: &mut WriterCore, owner: rtdb_format::log_record::shard::ShardId,
        request: rtdb_fold_persisted::catalog::PublicationRequest, horizon: Timestamp,
    ) -> Result<rtdb_fold_persisted::catalog::Decision>;

    /// Restores a database of more than one shard in place to `time` (SHARD-v2 R60 §4), answering what [`crate::Forks::restore_to`]
    /// answers at N = 1: the whole database rolls back to one version of home's line, under a write pause, after every owner's rows
    /// are in files. Never called at N = 1, where the writer restores its own log.
    async fn restore(&self, core: &mut WriterCore, time: Timestamp, keep_undone: Option<String>) -> Result<super::restore::Restored>;

    /// Owners to which a durable erase's follow-up obligations are routed.
    fn erasure_owners(&self, head: &HeadState) -> Result<crate::due::ErasureOwners>;

    /// Databases holding independent owner streams, in shard order.
    fn erasure_owner_databases(&self, head: &HeadState) -> Result<Vec<Uuid>>;

    /// Whether the installed runtime can resolve a member erase through scoped erasure.
    fn scopes_erasure(&self, head: &HeadState) -> bool;

    /// Whether Home holds the complete history needed to publish a parked root.
    fn placed_from(&self, _head: &rtdb_fold_persisted::history::DbHead) -> Option<Version> { None }

    fn home_holds_history(&self, head: &HeadState) -> bool;

    /// Whether a cold root needs composition over placed owners for a fork or a restore.
    fn fork_places_owners(&self, head: &HeadState) -> Result<bool>;

    /// Databases whose objects a shared birth must reference before publishing its catalog.
    fn fork_referenced_owners(&self, head: &HeadState) -> Result<Vec<Uuid>>;

    /// Composes the birth of the fork child `child` of a database of more than one shard at `from` (SHARD-v2 R60 P1 §4, u = w):
    /// every owner flushed to its root at or above the cut and its last adopted `Place`, home's root of roots published listing
    /// them, and the child's head composed from home's image and every owner's root at its share, which
    /// [`crate::Forks::composed_birth`] writes as the child's own root. Never called at N = 1, where the writer forks its own root.
    async fn compose_fork(
        &self, core: &mut WriterCore, child: Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<crate::pipeline::fork::placed::ComposedChild>;

    /// Composes a placed fork over the writer's live owners or the retained root-of-roots listings.
    /// Before composing, authenticate the certificate's judging Mark in the parent's Control log, check the
    /// current incarnation and every owner's floor, and resolve the time at the certified version.
    async fn compose_certified_fork(
        &self, _: &mut WriterCore, _: Uuid, _: &rtdb_history::evidence::CarriedVersionCut,
    ) -> Result<crate::pipeline::fork::placed::ComposedChild> {
        Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "The shard plane does not serve certified fork composition"))
    }

    /// Admits the selected placed fork's inherited keyed layouts before registering child custody.
    async fn admit_placed_fork_layouts(
        &self, core: &WriterCore, composed: &crate::ComposedChild,
        filter: Option<&rtdb_history::fork_filter::ForkFilter>,
    ) -> Result<()>;

    /// The fork point of a database of more than one shard at `from` (SHARD-v2 R60 S1, P1 §4): every owner flushed to its root at or
    /// above the cut on the version line and its last adopted `Place`, and home's root of roots published listing them, its root
    /// object written on its checkpoint. What a retained root, a fork point and a fork root read at N > 1, where home's writer is the
    /// log's one appender. Never called at N = 1, where the writer flushes and publishes its own root.
    async fn fork_point(
        &self, core: &mut WriterCore, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<crate::pipeline::fork::placed::ShardedPoint>;

    /// The cut on the version line at `from` of the root `core` holds, a root of roots no shard runtime here runs that still places
    /// owners other than home (SHARD-v2 R60 P1 §8): resolved over home's image and every owner's root it lists.
    async fn listed_cut(
        &self, core: &WriterCore, from: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<rtdb_value::coord::TimedCut>;

    /// Composes the birth of `child` at `from` from the root `core` holds, a root of roots no shard runtime here runs, published at
    /// `root` (its position and top-page digest), that still places owners other than home (SHARD-v2 R60 P1 §4, §8): home's image
    /// and every owner's root it lists at its share, at one `u`, the root's placement version. Every listed root must reach the cut
    /// and its owner's last adopted `Place`, or the fork is refused `rtdb.shard/fork-unflushed`: wake the database and fork again.
    async fn compose_listed(
        &self, core: &mut WriterCore, child: Uuid, from: rtdb_fold_persisted::persisted::history::ForkFrom, root: (rtdb_value::coord::Lsn, [u8; 32]),
    ) -> Result<crate::pipeline::fork::placed::ComposedChild>;

    /// Pins `pinned`, a root of roots home published, for its child (SHARD-v2 R60 S1, P1 §6): the child's edge on that root of
    /// roots in this database's lineage, home's reference to every owner database, then `ForkPinned` appended on home's stream by
    /// home's writer and folded into home's head, so home's collection and every owner's keep what the pinned point reaches. Never
    /// called at N = 1, where the writer appends its own pin.
    async fn pin_fork(&self, core: &mut WriterCore, pinned: rtdb_history::lineage::ForkPinned) -> Result<()>;

    /// Composes `D′`, the successor of `lost`'s home, on the reader core that installed the lost checkpoint's root (SHARD-v2 R60 §2
    /// H1–H5, §6 RV2, S5; R60 P1 §4, u = C): the placement at the lost head (the checkpoint's, then the log's `Place`, `Prepare` and
    /// `Stream` records past it); the cut `C`; a transient seat on every surviving owner's database, a giver merged above `C`
    /// included, which fences its orphaned writer, settles the decisions it is owed at or below `C` (X6) and flushes it to a root at
    /// or above `C` (H2); `D′`'s head composed from home's durable image and every owner's root at `C`; and `F′`. `None` where the
    /// lost database never placed a cell: its successor is the N = 1 one.
    async fn compose_successor(&self, core: &mut WriterCore, lost: LostHome) -> Result<Option<ComposedSuccessor>>;

    /// Refuses where the log of `log`'s database past `after`, the birth position of a database no checkpoint covers, holds a record
    /// that a database of shards appends (SHARD-v2 R60 H3): its successor composes from a checkpointed root of roots, which every
    /// split publishes first, and a durable point still at the birth names none. Retryable: the declaration is repeated once the
    /// split's root object is the lost database's durable point.
    async fn require_unplaced_since(&self, core: &WriterCore, log: &rtdb_log::DatabaseLog, after: Lsn) -> Result<()>;

    /// A request of the runtime's handle, run between two of the writer's own requests.
    async fn call(&self, core: &mut WriterCore, request: PlaneRequest) -> Result<PlaneAnswer>;
}

/// The plane of a writer no shard runtime is configured for: nothing starts, so no method runs but [`Plane::start`], which
/// refuses, and the requests of a runtime's handle, which it refuses the same way.
pub struct NoPlane;

fn unsupported() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "The database runs one shard: no shard runtime is running")
}

#[async_trait]
impl Plane for NoPlane {
    async fn checked_read_floor(&self, core: &WriterCore, _: &rtdb_log::DatabaseLog) -> Result<Option<Version>> {
        if core.durable_transactions().head().meta.placed() {
            return Err(unsupported());
        }
        Ok(None)
    }

    async fn start(&self, _: &mut WriterCore, _: NonZeroU32) -> Result<()> { Err(unsupported()) }
    fn home_head(&self, _: &WriterCore) -> Option<HeadState> { None }
    fn home_epoch(&self, _: &WriterCore) -> Option<u64> { None }
    fn pinned_floor_time(&self, _: &WriterCore) -> Option<Timestamp> { None }
    fn erasures(&self, _: &WriterCore, _: Arc<LineageErasures>, _: Option<LedgerMark>) {}
    fn tick(&self, _: &mut WriterCore) -> Arc<Notify> { Arc::new(Notify::new()) }
    async fn write(&self, _: &mut WriterCore, _: &mpsc::UnboundedSender<SealJob>, _: GuardedWrite, origin: Origin) { origin.refuse(unsupported()); }
    async fn seal(&self, _: &mut WriterCore, _: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> { Err(unsupported()) }
    async fn flush(&self, _: &mut WriterCore) -> Result<Option<Lsn>> { Err(unsupported()) }
    async fn enforce_flush(&self, _: &mut WriterCore) -> Result<()> { Err(unsupported()) }
    async fn merge_for_park(&self, _: &mut WriterCore) -> Result<()> { Err(unsupported()) }
    async fn edit_census(&self, _: &mut WriterCore, _: rtdb_format::census::CensusRegister) -> Result<()> { Err(unsupported()) }
    async fn resolve_family(&self, _: &mut WriterCore, _: &FamilyResolution) -> Result<Receipt> { Err(unsupported()) }
    async fn lineage_mask(
        &self, _: &mut WriterCore, _: Vec<([u8; 16], u64)>, _: &LineageErasures, _: rtdb_fold_persisted::history::MaskedTextSubjects,
    ) -> Result<()> { Err(unsupported()) }
    async fn raise_floor(&self, _: &mut WriterCore, _: u64) -> Result<FloorRaise> { Err(unsupported()) }
    async fn collection_evidence(&self, _: &WriterCore, _: &dyn WriterReclaim) -> Vec<ShardEvidence> { Vec::new() }
    async fn dispose_lost_owners(&self, _: &WriterCore, _: &dyn WriterReclaim) {}
    async fn ledger_erase(&self, _: &mut WriterCore, _: Receipt) -> Result<Receipt> { Err(unsupported()) }
    async fn calibrate_routers(&self, _: &mut WriterCore) -> Result<usize> { Ok(0) }
    async fn retire_routers(
        &self, _: &mut WriterCore, _: Version, _: Uuid, _: &BTreeSet<Uuid>, _: &BTreeSet<rtdb_value::id::Iid>,
    ) -> Result<BTreeSet<RouterRetirement>> { Err(unsupported()) }
    async fn confirm_kept_totals(
        &self, _: &mut WriterCore, _: Version, _: Uuid, _: &BTreeSet<Uuid>, _: &BTreeSet<KeptTotalIdentity>,
    ) -> Result<BTreeSet<KeptTotalIdentity>> { Ok(BTreeSet::new()) }
    async fn fence_owners(&self, _: &mut WriterCore, _: Version, _: Uuid, _: &BTreeSet<Uuid>) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::OwnerFence>> { Ok(BTreeSet::new()) }
    async fn log_purges(
        &self, _: &mut WriterCore, _: Version, _: Uuid, _: &BTreeSet<[u8; 32]>, _: &std::collections::BTreeMap<Uuid, BTreeSet<[u8; 16]>>,
    ) -> Result<BTreeSet<rtdb_fold_persisted::ledger::erase_ledger::PurgeMark>> { Ok(BTreeSet::new()) }
    async fn commit_router(&self, _: &mut WriterCore, _: LedgerMark, _: RouterCommit) -> Result<Receipt> { Err(unsupported()) }
    async fn tx_status_at(
        &self, _: &mut WriterCore, _: &[u8], _: Option<[u8; 32]>, _: rtdb_value::id::Place, _: rtdb_tx::transact::ReceiptMatch,
    ) -> Result<Option<Receipt>> { Ok(None) }
    async fn shard_heads_through(&self, _: &WriterCore, _: &HeadState, _: Lsn, _: Version) -> Result<Vec<HeadState>> { Ok(Vec::new()) }

    async fn family_hold_owner_heads(
        &self, _: &crate::erasure::FamilyCapture, _: &rtdb_log::segment_log::SegmentLog, _: &HeadState, _: Lsn,
        _: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<Vec<HeadState>> {
        Err(rtdb_unit_store::crypt::lineage::hold_fence::fenced())
    }

    async fn family_hold_undone_owner_heads(
        &self, _: &crate::erasure::FamilyCapture, _: &rtdb_log::segment_log::SegmentLog, _: &HeadState, _: Lsn, _: Version,
    ) -> Result<Vec<HeadState>> {
        Err(rtdb_unit_store::crypt::lineage::hold_fence::fenced())
    }

    async fn family_hold_settle_owners(
        &self, _: &crate::erasure::FamilyCapture, _: &rtdb_log::segment_log::SegmentLog, _: &HeadState,
        _: &rtdb_unit_store::crypt::lineage::hold_fence::FenceInstance,
    ) -> Result<()> {
        Err(rtdb_unit_store::crypt::lineage::hold_fence::fenced())
    }

    async fn family_hold_giver_heads(
        &self, _: &crate::erasure::FamilyCapture, _: &rtdb_log::segment_log::SegmentLog, _: &HeadState,
    ) -> Result<Vec<HeadState>> {
        Err(rtdb_unit_store::crypt::lineage::hold_fence::fenced())
    }
    async fn cursor_pin(&self, _: &WriterCore, _: &str, _: CursorPinOrder) -> Result<()> { Ok(()) }
    async fn cursor_cover(&self, _: &WriterCore, _: Version) -> Result<CursorCover> { Ok(CursorCover::local()) }
    async fn named_floors(&self, _: &mut WriterCore) -> Result<()> { Ok(()) }
    async fn hold_bound(&self, _: &WriterCore, _: Version) -> Result<HoldBound> { Ok(HoldBound::local()) }
    async fn turns(&self, core: &mut WriterCore) -> Result<Arc<dyn TurnAuthority>> { Ok(core.local_turns()) }
    async fn publication(
        &self, _: &mut WriterCore, _: crate::publication::StagingGround, _: crate::publication::PublicationOp,
    ) -> Result<crate::publication::PublicationAnswer> { Err(unsupported()) }
    fn retirement_owners(&self, core: &WriterCore) -> Result<Vec<rtdb_maintenance::jobs::RetirementOwner>> {
        use rtdb_maintenance::jobs::RetirementOwner;
        Ok(vec![core.flush_read().job_root().map_or(RetirementOwner::Unavailable(rtdb_format::log_record::shard::ShardId::HOME), RetirementOwner::Local)])
    }

    fn owner_job_roots(&self, _: &WriterCore, _: Timestamp, _: u64) -> Vec<rtdb_maintenance::jobs::JobRoot> { Vec::new() }
    async fn publish_owner_job(
        &self, _: &mut WriterCore, _: rtdb_format::log_record::shard::ShardId, _: rtdb_fold_persisted::catalog::PublicationRequest,
        _: Timestamp,
    ) -> Result<rtdb_fold_persisted::catalog::Decision> { Err(unsupported()) }
    async fn restore(&self, _: &mut WriterCore, _: Timestamp, _: Option<String>) -> Result<super::restore::Restored> { Err(unsupported()) }
    fn erasure_owners(&self, head: &HeadState) -> Result<crate::due::ErasureOwners> {
        if head.meta.placed() {
            return Err(unsupported());
        }
        Ok(crate::due::ErasureOwners::default())
    }

    fn erasure_owner_databases(&self, head: &HeadState) -> Result<Vec<Uuid>> {
        if head.meta.placed() {
            return Err(unsupported());
        }
        Ok(Vec::new())
    }

    fn scopes_erasure(&self, _: &HeadState) -> bool { false }

    fn home_holds_history(&self, head: &HeadState) -> bool {
        !head.meta.placed() && head.catalog().shard_roots().is_empty()
    }

    fn fork_places_owners(&self, head: &HeadState) -> Result<bool> {
        if head.meta.placed() {
            return Err(unsupported());
        }
        Ok(!head.catalog().shard_roots().is_empty())
    }

    fn fork_referenced_owners(&self, head: &HeadState) -> Result<Vec<Uuid>> {
        if head.meta.placed() {
            return Err(unsupported());
        }
        Ok(Vec::new())
    }

    async fn compose_fork(
        &self, _: &mut WriterCore, _: Uuid, _: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<crate::pipeline::fork::placed::ComposedChild> { Err(unsupported()) }

    async fn admit_placed_fork_layouts(
        &self, _: &WriterCore, _: &crate::ComposedChild, _: Option<&rtdb_history::fork_filter::ForkFilter>,
    ) -> Result<()> { Err(unsupported()) }
    async fn fork_point(
        &self, _: &mut WriterCore, _: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<crate::pipeline::fork::placed::ShardedPoint> { Err(unsupported()) }
    async fn listed_cut(
        &self, _: &WriterCore, _: rtdb_fold_persisted::persisted::history::ForkFrom,
    ) -> Result<rtdb_value::coord::TimedCut> { Err(unsupported()) }
    async fn compose_listed(
        &self, _: &mut WriterCore, _: Uuid, _: rtdb_fold_persisted::persisted::history::ForkFrom, _: (rtdb_value::coord::Lsn, [u8; 32]),
    ) -> Result<crate::pipeline::fork::placed::ComposedChild> { Err(unsupported()) }
    async fn pin_fork(&self, _: &mut WriterCore, _: rtdb_history::lineage::ForkPinned) -> Result<()> { Err(unsupported()) }

    async fn compose_successor(&self, core: &mut WriterCore, _: LostHome) -> Result<Option<ComposedSuccessor>> {
        if core.state().transactions.head().meta.placed() { Err(unsupported()) } else { Ok(None) }
    }
    async fn require_unplaced_since(&self, _: &WriterCore, _: &rtdb_log::DatabaseLog, _: Lsn) -> Result<()> { Ok(()) }
    async fn call(&self, _: &mut WriterCore, _: PlaneRequest) -> Result<PlaneAnswer> { Err(unsupported()) }
}

impl WriterCore {
    /// The shard runtime port this writer was opened with.
    pub fn plane(&self) -> Arc<dyn Plane> { Arc::clone(&self.options.plane) }

    /// Whether the shard runtime runs in this writer.
    pub fn is_sharded(&self) -> bool { self.plane_state.is_some() }

    /// The runtime's state, while it runs: only the [`Plane`] that installed it downcasts it.
    pub fn plane_state(&self) -> Option<&(dyn Any + Send + Sync)> { self.plane_state.as_deref() }

    /// The runtime's state, mutably.
    pub fn plane_state_mut(&mut self) -> Option<&mut (dyn Any + Send + Sync)> { self.plane_state.as_deref_mut() }

    /// Installs the runtime's state: from here the database runs shards.
    pub fn install_plane(&mut self, state: Box<dyn Any + Send + Sync>) { self.plane_state = Some(state); }

    /// Takes the runtime's state out, as a park does once every shard merged into home.
    pub fn take_plane(&mut self) -> Option<Box<dyn Any + Send + Sync>> { self.plane_state.take() }
}
