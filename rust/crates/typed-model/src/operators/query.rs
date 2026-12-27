mod aggregate;
pub mod equijoin;
pub mod group_page;
pub mod join_chain;
pub mod join_traversal;
pub mod resumable;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_frontier;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod whole_answer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pair_page;
pub mod tuple_expr;
pub mod window;

pub use aggregate::{AggregateMerger, MergedAggregate};
