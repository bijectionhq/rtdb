#![recursion_limit = "256"]

//! Opt-in approximate nearest-neighbour search over the signed vector sections.
//! The ordered scan claim uses the same cosine kernel as the SQL sort.
//! Behavioural spec: spec/vector.allium.

pub mod plugin;
pub mod errors;
mod read;

pub use plugin::{scalar_defs, vector_plugin};
pub use read::RouterRecords;
