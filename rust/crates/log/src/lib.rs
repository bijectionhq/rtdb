//! One database's log (IDEAL §13 log): the records a writer appends to its seat's segments, as bytes the writer encodes,
//! and the keeper-witnessed time folded into each entry.
//! It is also where a database's id becomes the address Logkeeper knows it by ([`log_address`]), and where Logkeeper's
//! refusals become RTDB's anomalies ([`refusal`]).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

// The scoped head and its annex share the same integer codec.
use rtdb_value::big_endian as head_word;

pub mod append_capacity;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod append_capacity_step;
mod authority;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock_envelope;
pub mod wall_gap;
pub use authority::AppendAuthority;
pub mod end_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ends;
pub mod errors;
mod fresh;
pub mod held_votes;
pub mod database_scope;
mod scope_ref;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scope_step;
mod given_up;
pub mod segment_log;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod segment_step;
pub mod limits;
pub mod refusal;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod uncovered;
pub mod restorable_floor;
pub mod recovery_history;
mod retry;
pub mod head_annex;
pub mod head_snapshot;
pub mod physical;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod head_step;
pub mod staged;
pub mod version_ceiling;
pub mod scoped_head;
pub mod seat;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod seat_step;
pub mod segment_continuity;
pub mod served;
pub mod signed_time;
pub mod ended;
pub mod ended_node;
pub mod unread;
pub mod terminal;
pub mod terminal_register;
pub mod time;
mod parked_root;
pub mod proven_root;
pub mod settled_children;
pub mod root_basis;
pub mod succession;
pub mod unborn;
pub mod probe;
pub mod node_heads;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod released_record;
mod trim_basis;
pub mod release_evidence;

pub use database_scope::{
    CommittedRestore, DatabaseLog, HiddenBase, HiddenRestore, HistoryHolding, HistoryLoss, HistoryLossEvidence, HistoryRead, HistoryRelease,
    LiveSegmentReachability, LostRestore, MAX_KEY_DISCOVERY_PAGE, MAX_RESIDUAL_ORPHAN_DELETES_PER_PASS,
    MAX_TERMINAL_KEY_DELETES_PER_PASS, PoolLog, PreBarrierAuthorization, PreBarrierRetirement,
    PurgedBarrier, QuorumFenced, RestoreFence, SegmentKeyState, SegmentRetirementProbe, TerminalKeySweepPage,
    fenced_end,
};
pub use segment_log::{AppliedWatch, SegmentLogError, SegmentLogResult, QuorumHead};
pub use scope_ref::ScopeRef;
pub use limits::{CellLimits, ROLL_LEAD, backstop, roll_lead, roll_bytes};
pub use fresh::{FreshCut, FreshProbe, Join as RoundJoin, WeakFreshProbe, join as join_round};
pub use refusal::{moving, basis_refused, read_elsewhere, same_policy, checked_head, log_anomaly, no_head, no_writer, write_anomaly, fence_refused, log_error, register_denial, storage_denied, unverified, write_error};
pub use signed_time::{FoldedWitness, LatestWitness, WitnessedTime};
pub use root_basis::RootBasis;
pub use proven_root::{ProvenRoot, RootReadBack, RootedCheckpoint, StoredRoot};
pub use settled_children::{ChildStanding, SettledChildren};
pub use scoped_head::{EvidenceDigest, EvidenceKind, LastHead, delete_evidence};
pub use parked_root::{ComparedEnd, KeptEnd, ParkedRoot, RecoveredEnd};
pub use released_record::ReleasedRecord;
pub use trim_basis::TrimBasis;
/// The types alone. What makes one stays in [`release_evidence`], which only the ledger names beside this crate.
///
/// ```compile_fail,E0599
/// let account = rtdb_log::AccountedHistory::by_archive(uuid::Uuid::nil(), logkeeper_contract::Lsn(1));
/// ```
///
/// ```compile_fail,E0599
/// fn cut(checkpoint: logkeeper_contract::Checkpoint) -> Option<rtdb_log::TrimCut> {
///     rtdb_log::TrimCut::held(checkpoint, logkeeper_contract::Lsn(1))
/// }
/// ```
///
/// ```compile_fail,E0423
/// fn forge(roster: rtdb_log::database_scope::SegmentKeepers) {
///     let _ = rtdb_log::KeeperJournaled(roster);
/// }
/// ```
pub use release_evidence::{AccountedHistory, HistoryGivenUp, JournaledEnd, KeeperJournaled, ListedRetirement, RetiredParkedPrefix, TrimCut};
pub use time::{Due, KeeperTime, Witnessed, WitnessedDeadline};
pub use logkeeper_contract::{
    BoundedInterval, ClockBounds, DeadlineVerdict, DurableTimeFact, EvidenceOrigin,
    IrreversibleDeadline, OfflineBounds, OnlineBounds, RealTimeBounds,
    SafeLowerBound, SignedReading,
};

#[allow(clippy::unwrap_used, reason = "Only tests call it. A broken promise fails the test.")]
pub mod contract;
pub mod keeper;
#[cfg(any(test, feature = "memory"))]
pub mod memory;

pub mod seal_pack;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod search_window;
pub mod sealed_frame;

pub mod writer_seal;


pub mod lost_end;

pub mod terminal_memo;

pub mod feed_key;

pub mod log_address;

pub mod fence_backed;

pub mod deadline;
