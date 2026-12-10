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
pub mod section;
#[allow(dead_code)]
mod seek;
pub mod errors;

pub use plugin::{
    ClaimBoundValue, ClaimOp, DESCRIPTOR as ORDERED_DESCRIPTOR, ORDERED_FORMAT,
    OrderedClaimPayload, OrderedClaimProvider, OrderedDerivedBuilder, OrderedReader,
    OrderedSpecCodec, ordered_index_plugin,
};
pub use section::{
    ORDERED_FORMAT_VERSION, OrderedReceipt, OrderedSectionEntry,
    build_packed_ordered_section, lower_bound_entry, scan_ordered_section,
};
