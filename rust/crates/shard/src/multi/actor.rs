//! Tasks that drive multi-owner writes and remote retention.

// The protocol shells bind these task implementations at their existing source paths.
#[path = "lane.rs"]
pub(crate) mod lane;
#[path = "reads/read_lease.rs"]
pub(crate) mod read_lease;
