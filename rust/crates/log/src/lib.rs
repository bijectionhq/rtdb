//! One database's log (IDEAL §13 log): the records a writer appends to its seat's segments, as bytes the writer encodes,
//! and the keeper-witnessed time folded into each entry.
//! It is also where a database's id becomes the address Logkeeper knows it by ([`address`]), and where Logkeeper's
//! refusals become RTDB's anomalies ([`refusal`]).

mod fresh;
pub mod database_scope;
pub mod segment_log;
pub mod limits;
pub mod refusal;
pub mod restorable_floor;
mod head_annex;
pub mod scoped_head;
pub mod head_feed;
pub mod seat_writer;
pub mod segment_continuity;
pub mod signed_time;
pub mod terminal;
pub mod time;

pub use database_scope::{DatabaseLog, PoolLog, fenced_end, fork_child};
pub use segment_log::{AppliedWatch, SegmentLogError, SegmentLogResult, Epoch, QuorumHead, SEGMENT_EXPIRED, WRITER_EQUIVOCATED};
pub use limits::{LogId, LogLimits, ROLL_LEAD, roll_lead};
pub use fresh::{FreshCut, FreshProbe, WeakFreshProbe};
pub use refusal::{checked_head, log_anomaly, no_writer, write_anomaly, FENCE_CERTIFICATE, LOG_UNKNOWN, ROOT_UNSETTLED, fence_refused, log_error, write_error};
pub use seat_writer::{SeatWriter, Stand};
pub use signed_time::{BoundedTime, FoldedWitness, KeeperWitness, SignedTime, WitnessSource, WitnessedTime};
pub use time::{Due, KeeperTime, Verdict, Witnessed, WitnessedDeadline};

#[cfg(test)]
fn test_runtime_now() -> std::time::Instant { tokio::time::Instant::now().into_std() }

pub mod keeper;

pub mod seal_pack;

pub mod sealed_frame;

pub mod writer_seal;

pub mod frame_header;

pub mod lost_end;

pub mod terminal_memo;

pub mod feed_key;

pub mod log_address;

pub mod fence_backed;

pub mod deadline;

pub mod applied_cut;

pub mod selection;
