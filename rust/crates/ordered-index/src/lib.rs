#![recursion_limit = "256"]

//! Per-owner Format 16 ordered secondary indexes on the shared packed `CowTree` (Pass K K-06r).
//! Behavioural spec: `spec/ordered-index.allium`.
//!
//! The crate reaches no object store, file system or async runtime itself: its builder port stages bytes through the
//! host stager the derived lane supplies, and section pages are read through a `CowTree` page reader.

pub mod accelerate;
#[allow(dead_code)]
mod domain;
pub mod key;
pub mod plugin;
#[allow(dead_code)]
mod replay_coverage;
pub mod section;
#[allow(dead_code)]
mod seek;

use rtdb_value::error::Anomaly;

pub use accelerate::OrderedIndexAccelerator;
pub use key::{Atom, AtomRef, Family, KeyCodec, Scalar};
pub use plugin::{
    ClaimBoundValue, ClaimOp, DESCRIPTOR as ORDERED_DESCRIPTOR, ORDERED_FORMAT, ORDERED_KIND,
    OrderedClaimPayload, OrderedClaimProvider, OrderedDerivedBuilder, OrderedReader,
    OrderedSpecCodec, ordered_index_plugin,
};
pub use section::{
    DECODED_PAGE_KIND, ORDERED_FORMAT_VERSION, OrderedReceipt, OrderedSectionEntry,
    build_packed_ordered_section, lower_bound_entry, scan_ordered_section,
};

pub(crate) fn format_error(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb.ordered-index/format", error.to_string())
}
