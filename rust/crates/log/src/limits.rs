//! The cell's limits a node writes its pool's databases under, as the node is configured with them: Logkeeper's head
//! register and segment geneses name none.

use std::time::Duration;

/// An application log a timed Store append is checked against.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LogId(pub u128);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogLimits {
    /// `q`: how long keepers wait on a silent writer before admitting another's fence. Writers and keepers share it.
    pub quiet_ms: u64,
    /// The retained bytes one database may hold.
    pub quota_bytes: u64,
    /// The largest record a database appends; funded envelopes fit under it.
    pub max_record_bytes: u32,
    /// The application log timed Store appends are checked against.
    pub db_log: LogId,
}

/// How long before its segment's lifetime a writer rolls: a writer tick and as much again as a margin. Logkeeper refuses a
/// segment's appends `Expired` once it reaches its lifetime, so a writer that rolled only then would have its writes
/// refused until the next tick rolled it.
pub const ROLL_LEAD: Duration = Duration::from_secs(2);

/// [`ROLL_LEAD`] for a segment of `lifetime`, at most a quarter of it.
pub fn roll_lead(lifetime: Duration) -> Duration { ROLL_LEAD.min(lifetime / 4) }
