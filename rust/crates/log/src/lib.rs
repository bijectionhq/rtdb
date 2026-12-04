//! One database's log (IDEAL §13 log): the records a writer appends to its seat's segments, the head a published root
//! opens, and the keeper-witnessed time folded into each entry.

pub mod db_log;
pub mod head;
pub mod signed_time;

pub use db_log::{Epoch, QuorumHead, SEGMENT_EXPIRED};
pub use head::{FormatFloor, InstallRefusal};
pub use signed_time::{FoldedWitness, KeeperWitness, SignedTime, WitnessSource, WitnessedTime};
