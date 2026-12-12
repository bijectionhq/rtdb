//! Owner runtime assembly and operations that drive reads or replay.

// The protocol shells bind these implementations at their existing source paths.
#[path = "reads/exact.rs"]
pub(crate) mod exact;
#[path = "reads/peers.rs"]
pub(crate) mod peers;
#[path = "runtime.rs"]
pub(crate) mod runtime;
