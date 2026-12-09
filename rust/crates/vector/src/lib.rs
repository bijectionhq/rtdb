#![recursion_limit = "256"]

//! Opt-in approximate nearest-neighbour search as a side-index plug-in: a spec codec, a claim provider for
//! `ORDER BY cosine_distance(column, probe) LIMIT k`, a reader and a builder (Pass K K-14r, K-31).
//! Exact `cosine_distance` ranking through the one limited sort stays the default and the exact route.
//! Behavioural spec: spec/vector.allium.

pub mod ivf;
mod method;
pub mod plugin;
pub mod errors;

pub use method::Method;
pub use plugin::{DESCRIPTOR as VECTOR_DESCRIPTOR, VECTOR_FORMAT, VECTOR_KIND, VectorSpec, scalar_defs, vector_plugin};
