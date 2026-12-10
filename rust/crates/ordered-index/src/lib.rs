#![recursion_limit = "256"]

//! SQL ordered claims over signed bitemporal index sections.
//! Behavioural spec: `spec/ordered-index.allium`.
//!
//! The reader uses the admitted partition's shared section read port.

#[allow(dead_code)]
mod domain;
pub mod plugin;
#[allow(dead_code)]
mod replay_coverage;
#[allow(dead_code)]
mod seek;
pub mod errors;

pub use plugin::{
    ClaimBoundValue, ClaimOp, OrderedClaimPayload, OrderedClaimProvider, OrderedReader,
    OrderedSpecCodec, ordered_index_plugin,
};
