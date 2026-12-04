//! One database's log (IDEAL §13 log): the records a writer appends to its seat's segments, as bytes the writer encodes,
//! and the keeper-witnessed time folded into each entry.
//! It is also where a database's id becomes the address Logkeeper knows it by ([`address`]), and where Logkeeper's
//! refusals become RTDB's anomalies ([`refusal`]).

pub mod address;
mod fresh;
pub mod database_log;
pub mod db_log;
pub mod limits;
pub mod refusal;
pub mod seat_writer;
pub mod signed_time;
pub mod terminal;
mod writer_seal;
mod lost_end;

pub use database_log::{DatabaseLog, PoolLog, fenced_end, fork_child};
pub use db_log::{AppliedWatch, DbLogError, DbLogResult, Epoch, Page, QuorumHead, SEGMENT_EXPIRED, WRITER_EQUIVOCATED};
pub use limits::{LogId, LogLimits, ROLL_LEAD, roll_lead};
pub use fresh::{FreshCut, FreshProbe, WeakFreshProbe};
pub use refusal::{checked_head, log_anomaly, no_writer, write_anomaly, FENCE_CERTIFICATE, LOG_UNKNOWN, ROOT_UNSETTLED, fence_refused, log_error, write_error};
pub use seat_writer::{SeatWriter, Stand};
pub use lost_end::{LostEnd, NOT_LOST};
pub use writer_seal::WriterSeal;
pub use signed_time::{BoundedTime, FoldedWitness, KeeperWitness, SignedTime, WitnessSource, WitnessedTime};

#[cfg(test)]
fn test_runtime_now() -> std::time::Instant { tokio::time::Instant::now().into_std() }
