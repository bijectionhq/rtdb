#![recursion_limit = "256"]

//! Opt-in approximate nearest-neighbour search over the signed vector sections.
//! The ordered scan claim uses the same cosine kernel as the SQL sort.
//! Behavioural spec: spec/vector.allium.

pub mod ivf;
pub mod plugin;
pub mod errors;
mod read;

pub use plugin::{DESCRIPTOR as VECTOR_DESCRIPTOR, VECTOR_FORMAT, scalar_defs, vector_plugin};
pub use read::RouterRecords;
