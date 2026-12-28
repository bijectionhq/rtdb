//! A session's writes to its placed database: staged as its statements run, resolved at one read and decided by its writer.

mod open_write;
mod placed_write;
mod staged_write;
mod write_retry;

pub(crate) use open_write::OpenWrite;
pub(crate) use placed_write::{WriteReadMode, may_draw, open_placed_write, recorded_commit, submit_placed_write};
pub(crate) use staged_write::PlacedWrite;
pub use write_retry::{FirstAttempt, ResolveAttempt, ClaimedWrite, SubmitClocks, complete_write};
pub(crate) use write_retry::receipt_result;
use write_retry::failed_unsent;
