#![recursion_limit = "256"]

//! The shard runtime (SHARD-v1 §0, §3, V6, V9, SHARD-v2 §2): N shard writers in one process, each over its own Logkeeper
//! database, behind a port that can go over the network later.
//!
//! - [`Home`] is shard 0. It owns `HOME` and every global record, grants versions and times to every shard, keeps the
//!   placement map, and is the one appender of home's log ([`HomeLog`]), which holds home's own stream alone. It
//!   forwards each shard the global records, so no shard writer tails the whole log.
//! - A [`ShardWriter`] owns a set of places, its own live index and its own `U`, and runs today's pipeline at the
//!   versions and times home grants it, through a [`ShardPort`]. Every shard other than home appends to its own
//!   database ([`OwnLogPort`]); home never appends another shard's frame.
//! - The topology moves places between shards with home's `Place` and the receiver's `Adopted`: a [`split`] gives
//!   places to a new shard whose database it creates, a merge ([`merge_own_into_home`]) folds a shard's database into
//!   home's by its `Place` and disposes of it, and a park merges every shard into home first
//!   ([`Sharded::merge_for_park`]). A fork is taken from every shard's root and born at one shard ([`roots_for_fork`],
//!   [`child_catalog`]), and a restore is home's global `Restored` ([`restore`]).
//! - Each shard, home included, flushes once its own frames above its root exceed `U` ([`UnpublishedGate`]); no log is
//!   shared, so no shard's traffic enters another's count (SHARD-v2 §2, V10).
//! - [`CatalogFlush`] flushes each shard into its own catalog, and publishes home's root, the root of roots, on home's
//!   stream.
//!
//! - [`ShardRuntime`] is the runtime of a database configured with more than one shard (`WriterOptions::shards`):
//!   `WriterCore::shard_runtime` hands its seated log to home over a [`SegmentHomeLog`].
//! - [`Sharded`] runs it inside the database: `WriterCore::start_shards` builds it when the writer is seated, each
//!   shard writer runs as its own task, the pipeline routes each transaction to the queue of the writer that owns its
//!   anchor place, and a flush, a park, a split, a merge, a failover, a fork or a restore runs over the writers at rest.
//!
//! A shard's grant waits on home, never on the pipeline or on another shard's task, so nothing here waits on itself. At
//! N = 1 nothing here runs: the database's writer grants itself in process through the same `Sequencer`
//! (`writer/src/pipeline/sequencer.rs`) with no gate, writes no `Place`, and its log holds one stream.

mod catalog_flush;
mod due_inventory;
mod claims;
mod kept_owner;
mod errors;
mod head_extension;
pub use head_extension::PlacedHead;
mod lifecycle;
pub use lifecycle::{feed_boundary, home_holds_history, placed_fork_cut_lsn, placed_from};
mod database_runtime;
pub use database_runtime::{OwnerFeedPorts, ShardRuntimeFactory};
pub use errors::{CERTIFICATE_REQUIRED, SHARD_STALE, SPAN_BUSY};
pub use rtdb_writer::errors::SHARD_UNSUPPORTED;
mod multi;
mod owner;
mod placement;
mod shard_placement;

mod proto {
    include!(concat!(env!("OUT_DIR"), "/rtdb.fold.rs"));
}

mod schemas {
    include!(concat!(env!("OUT_DIR"), "/schemas.rs"));
}
mod staging;
mod write {
    pub(crate) mod appender;
    pub(crate) mod agreement;
    pub(crate) mod receipt;
    pub(crate) mod placement;
    pub(crate) mod records;
}
#[cfg(test)]
mod placed_head_tests;
#[cfg(test)]
mod test_support;
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod record_fixtures;

use std::sync::Arc;

pub use multi::home::{ATTACH_TTL, Attached, FLOOR_WAIT, FenceRead, Home, HomeResume, LEASE_MICROS, LEASE_VERSIONS, MARK_BACKSTOP, MARK_FULL_EVERY, PendingGlobal, SHARD_LEASE_DUE, STAGING_WAIT, ScopedOwed, Standing, StagingWork, TurnOrder};
pub use multi::own::own_log::{
    MemoryShardDatabases, OwnLogPort, OwnStorage, SHARD_TAIL_OVER_U, ShardDatabases, adopt_own, copied, copied_within, dispose_prepared, fail_over_own,
    merge_own_into_home, own_tail,
};
pub use multi::reads::certificate::{ArchiveOwnerCertificate, ArchiveOwnerCut};
pub use multi::own::own_db::{LogShardDatabases, OwnDbCore};
pub use owner::reads::held::{HeldCustody, HeldParts, judge_held_record};
pub use owner::home::turns::HomeTurns;
pub use owner::reads::text_sum::{anchor_sample, owner_text_corrections, owner_text_sum, sample_due};
pub use multi::remote::peers::{Adoption, DatabaseHeads, HomeView, ParticipantHead, ParticipantHeads, RemotePeers};
#[cfg(test)]
pub(crate) use multi::remote::topology::repeated_split_for_tests;
pub use multi::remote::topology::{ReadTail, RemoteMerged, Seat, adopt_over, adopt_over_lost, complete_registration, database_of, fail_over_remote, fail_over_stalled, give_back_remote, merge_remote, prepare_own, split_remote};
pub use multi::home::flush_mail::FlushWork;
pub use multi::remote::home_side::{BatchGranted, CallKey, DropReplies, HomeEndpoint, HomeSide, LocalHome, LossyHome, Owing, RemoteShardPort, Report, Resending, SubmitAnswer, grant_batch_over, submit_over, is_peer_lost, peer_lost, resending};
pub use multi::remote::seated::{SeatedCore, Assigned, Plan, Reconciled, RunningShard, SeatedFactory, SeatedHost, ShardHandle, ShardNode, assigned, plan, start_seated};
pub use multi::remote::seat_candidates::{SeatCandidate, SeatCandidates};
pub use multi::remote::seat_intents::{SeatIntents, Seating};
pub use multi::remote::serving::ShardServing;
pub use multi::topology::handoff::{DeadlineSlots, HandedExpiries, MovedPlaces};
pub use multi::passive::row_restore::RowRestore;
pub use owner::home::log::{DeadlineSink, FrameStamp, HomeAppended, HomeLog, LoggedFrame, MemoryHomeLog, OwnerSegmentRegistrar, SegmentHomeLog};
pub use owner::named_floors::NamedFloors;
pub use owner::port::{
    HoldCapturePort, HoldSlot, OwnerPort,
    AppendTerms, Ask, Bound, CommittedFrame, FenceGrant, ReserveAsk, TurnAsk, TurnCheckAsk, FrameBatch, Forwarded, GlobalRecord, GrantAsk, GrantVector, Granted, Reopened, SHARD_HOME_ONLY_ANCHOR_ELSEWHERE, SHARD_LATE, SHARD_MISROUTED, SHARD_MOVED,
    ShardFrame, ShardGrant, StagingGround, StreamRound, UndecidedGrant, is_database_gone, is_definite, is_fenced, is_moved, is_stale, is_unsupported,
};
/// The shard reservation policy and the types a shard port's reserve and turn calls speak.
pub mod reservation {
    pub use rtdb_writer::turns::ReservationLimitsSource;
    pub use rtdb_typed::reservation::{AfterConflict, Check, ConflictId, Footprint, Grant, Refusal, Rival, Ticket, Turn};
}
pub(crate) use owner::port::{home_only_anchor_elsewhere, late, misrouted, moved, stale};
pub use multi::erase_turn::{AskEraseTurn, AwaitEraseTurn, EraseDeferred, EraseGrant, ErasePlan, EraseTicket, EraseTurn, EraseTurnAnswer, EraseXactAsk, FrozenErase};
pub use multi::port::{CoordinationPort as ShardPort, ReadLeaseGrant, Registration, ScopedAsk, XactAsk};
pub use multi::xacts::XactEnd;
pub use multi::passive::marks::{MarkVector, Marks};
pub use multi::reads::certificate::{authenticate_retained_cut, authenticate_retained_evidence, certified_cut, mark_placed_from};
pub use rtdb_writer::runtime::CertificateFrames;
pub use due_inventory::{DueInventoryPage, InventoryCursor, OwnerCoverage, OwnerDueSource, OwnerDues, inventory_page};
pub use placement::tiling::Answer;
pub use write::placement::HeadFold;
pub use multi::remote::stream_merge::{FollowerMerge, MergeCore, StreamRead, fences, merge_streams, merge_streams_over};
pub use catalog_flush::CatalogFlush;
pub use owner::reads::census::{OwnerOccupancy, census_erasure, merged_occupancy, offer_owner_occupancy};
pub use rtdb_fold_persisted::catalog::ShardRoot;
pub use claims::{ClaimOpener, SHARD_CROSS_SHARD, TokenClaims};
pub use owner::family::{FamilyClosure, MaskFence, admit_owner};
pub use placement::cell_owner::CellOwnerEvidence;
pub use kept_owner::{ InheritedSettlement, settle_inherited, settle_masked_rows};
pub use owner::actor::exact::{SHARD_EXACT_ROOT_MISSING, fold_exact};
pub use owner::flush::{ShardFlush, Unpublished};
/// Accounts for unpublished bytes on a coordinated shard port.
pub type UnpublishedGate = owner::flush::UnpublishedGate<dyn ShardPort>;
pub use multi::fork::{
    BirthPoint, FORK_UNFLUSHED, OwnerListing, birth_head, birth_head_at, birth_owner_databases, child_catalog, fork_frontier,
    fork_frontier_at, restore,
    roots_for_fork, shards_to_flush,
};
pub use multi::birth_deadlines::{BirthDeadlineSources, BirthDeadlines, BirthPlacementVersion, DeadlineListing, Recarry};
pub use multi::loss::home_loss::{CarriedHold, HomeLossPlan, Survivor, carry_places, require_versioned_listings, successor_head, successor_listings};
pub use owner::reads::fresh::{
    FreshRead, HomeRegistration, READ_PATIENCE, SHARD_FRESH_BEHIND, SHARD_INCOMPLETE, ShardHead, ShardReader, ShardReads, DeadlineAddress, DeadlineHolders, DeadlineOwner,
    BirthCellOf, Unadopted, birth_cell_of, deadline_owner_in, deadline_owner_in_at, fresh_across, reaction_holders_in, reaction_holders_in_at, retired_below,
};
pub use owner::reads::fresh::monitor::{GrantRequested, ShardProgress};
pub use multi::reads::certified::CertifiedRounds;
pub use multi::reads::family_member::{
    FamilyMemberOwnerPage, FamilyMemberOwnerPoint, FamilyMemberOwnerPointRead, FamilyMemberOwnerRead,
    FamilyMemberPage, FamilyMemberPoint, FamilyMemberPoints, MemberCeiling, MemberHistory,
    read_placed_family_member, read_placed_family_member_points,
};
pub use multi::reads::keyed::PinnedKeyedHistory;
pub use placement::custody::{EventAddress, EventPosition, admits_historical, authenticate_carried_predecessor, historical_owners};
pub use owner::reads::change_scan::{Access, AddressEvents, Marker, address_events, admits_reader, MergedPage, OwnerPage, PageLimits, ScanEvent, merge as merge_change_pages, scan_historical_owner as scan_historical_change_owner, scan_owner as scan_change_owner};
pub use owner::actor::peers::PeerReads;
pub use owner::reads::pinned::{PinnedCut, PinnedShard, RegistryAdmission};
pub use owner::reads::ranked::{OwnerStatistics, RankedCut, observed_epochs};
pub use multi::actor::read_lease::ReadLease;
pub use multi::home::READ_LEASE_MAX;
pub use owner::monitor::retention::READ_LEASE_TTL;
pub use owner::reads::index_read::{IndexSections, SectionSource};
pub use owner::passive::key_frontier::{MergedKeys, OwnerKeys, merge_key_frontiers};
pub(crate) use shard_placement::HeadPlacement;
pub use shard_placement::{CapturedPlacement, PlacementChange, PlacementView};
pub use multi::plane::{OwnerLossBatch, OwnerLossOutcome, ShardPlane, WriterShards, seated_factory, shard_databases};
pub use owner::actor::runtime::{RuntimeCore, ShardRuntime};
pub use multi::actor::lane::REROUTES;
pub(crate) use owner::reply::Reply as ShardReply;
pub use multi::sharded::{ForkPoint, OwnerLoss, PlacementPolicy, ProposedSplit, RestoredShards, Sharded, ShardedCore};
pub use placement::parts::{part_custodian, part_owners};
pub use placement::serving::{Placement, WriteRoute};
pub use multi::topology::park::parks_as_one;
pub use multi::topology::{
    FailedOver, GIVER_INCOMPLETE, Handoff, Merged, StreamTail, TOPOLOGY_INVALID, appended_split, give_back, merged_at, retire, split, split_seated,
    stream_shard, successor_node,
};
/// Keys of durable scope work addressed to an owner (R87 C.3).
pub use rtdb_writer::due::{DueTarget, OwedScope, PlacedScopeJobDue};
pub use multi::first_split::{FileScan, FirstSplitFiles, FirstSplitScan, HomeFiles, REGISTRATION_BATCH, STAGED_PAGE};
pub use owner::writer::{
    CompactionDebt, FreezeDebt, FREEZE_CLEAR_AFTER, JobsReport, PurgeReceipts, read_compaction_debt, read_freeze_debt,
    SHARD_TAIL_BELOW_HEAD, ScopeDues, ScopeJobs, assemble_unique_claims, cross_shard, row_cell, row_cell_by, ShardRequest, ShardWriter,
    ShardWriterParts,
};

use logkeeper_contract::Lsn;
use rtdb_fold_persisted::history::DbHead;
use rtdb_value::coord::WriterEpoch;
use rtdb_history::frame_header::FrameCoordinates;
use rtdb_value::{error::Result, coord::Version};

/// Home over a log held in memory, for an in-process database of N shards that never split before: its stream offset
/// is 0, its log starts at position 1, and its placement map starts from `meta`'s. The N-shard tests build on it.
pub fn in_memory_home(home_epoch: WriterEpoch, meta: DbHead) -> (Arc<Home>, Arc<MemoryHomeLog>) {
    let log = Arc::new(MemoryHomeLog::starting_at(Lsn(1)));
    let home = Home::new(Arc::clone(&log) as Arc<dyn HomeLog>, FrameCoordinates::default(), home_epoch, Version(0), meta);
    (home, log)
}

/// Home reseated over `log`, the log `previous` appended in memory, after `previous` died (SHARD-v1 §9 "Home dies"):
/// under the next home epoch, so every grant and frame of the old home is refused (V9), resuming above the maximum
/// `(v, t)` the log holds, with the placement map its `Place` records leave over `meta` and the global records of its
/// stream (V6).
pub fn reseat_in_memory_home(previous: &Home, log: &Arc<MemoryHomeLog>, meta: DbHead) -> Result<Arc<Home>> {
    let (resume, meta) = HomeResume::of_frames(&log.frames(), meta)?;
    // SHARD-v2 §7 condition 4: the visible-class globals `previous` took and the installed end does not hold gate every
    // frame granted above them.
    let resume = resume.gating_over(previous.uncommitted_globals(), &log.frames())?;
    // The Marks of the log name the participants of the transactions no record of it names (SHARD-v2 §3): `of_frames` read
    // them, and `Home::beacon` decides each through its coordinator's stream.
    let epoch = WriterEpoch(previous.home_epoch().0.max(resume.home_epoch).saturating_add(1));
    Home::resuming(Arc::clone(log) as Arc<dyn HomeLog>, FrameCoordinates::default(), epoch, meta, resume)
}
