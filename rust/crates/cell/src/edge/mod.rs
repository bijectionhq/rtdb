//! Client ingress listeners and request-aware routing for admitted shard anchors.
//!
//! The edge splices pgwire by SNI and accepts cell-wide HTTP/2 sessions for the host's request router.

pub mod errors;
pub mod front;
pub mod ingress;
