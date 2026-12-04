#![recursion_limit = "256"]

mod decision_clock;
pub mod transact;
pub mod adapter;
pub use decision_clock::{DecisionClock, DecisionObservation, FundedCutoff, OrderedClockEvidence, WitnessDecisionClock};

mod values;
mod ipc;
mod source;
pub mod source_failure;
mod guard_attribution;
mod idempotency_window;
mod replay_submission;
mod bounded_retry;
mod resolver;
mod control_order;
mod resolve;
pub mod resolved_tx;
pub mod writer;
pub use resolve::{PredecessorHead, Resolve, ResolveInput, ResolveOutcome, ResolveRequest};
mod system_time;
#[cfg(not(verus_keep_ghost))]
pub use system_time::{clock_slot_reading, clock_slot_wait};
mod replica;
mod submission;
mod inspection;
pub use inspection::{OperationRows, OperationValue, decode_operation_rows, visit_operation_rows};
pub use submission::{PreparedDml, ScheduledOperation, prepare_scheduled_submission, prepare_submission, prepare_submission_with_sql_options};

pub use values::*;
pub use guard_attribution::attributed_historical_guard_original;
pub use source::SourceTransaction;
pub use resolver::*;
pub use replica::{ReplayedTransaction, decode_held_replica, decode_replica, project_held_replica};

pub use idempotency_window::expiration as idempotency_expiration;
pub use replay_submission::{ReplaySubmission, private_replay_original};
pub use bounded_retry::{BOUNDED_RETRY_METADATA_KEY, bounded_retry_original};

mod hosted_control;
pub use hosted_control::{HostedAuthority, HostedControlWrite, bind_installed_authority, MAX_PROPOSAL_LAND_ROWS, proposal_close_controls, proposal_land_controls, protected_proposal_landing_control, proposal_family_root_write, proposal_overlay_controls, retained_delete_controls, retained_release_controls};
pub use hosted_control::bind_retired_family_authority;
pub use hosted_control::{
    hosted_replay_controls, replayed_archive_cut, replayed_parent_logical_time,
    replayed_world_parent, replayed_world_parent_locator,
};
pub use hosted_control::{is_public_root_version_marker, is_proposal_landing_frontier, is_root_partition_frontier, proposal_landing_write_rows};

mod assertion;
mod placed_attempt;

pub use assertion::{ASSERTION_FAMILY_FENCES, AssertionFamilyFenceMarker, PlacedId, PlacementBinding, Position, RootLandingBinding};
pub use placed_attempt::{PlacedTerminal, PlacedTransferDebt, PlacedTransfer, PlacedDecision, issue_placed_attempt};

fn overflow() -> rtdb_types::Anomaly { rtdb_types::Anomaly::fault("rtdb.tx/overflow", "Transaction position or allocation exceeded its range") }
