#![recursion_limit = "256"]

//! Opt-in approximate nearest-neighbour search: immutable IVF generations over current tries, built by the artefact lane,
//! and a scan accelerator that probes them, ranks the frontier exactly and leaves the final ranking to the query.
//! Exact `COSINE_DISTANCE` ranking stays the default and the fallback.
//! Behavioural spec: dev/doc/vector.allium.

mod accelerate;
mod definition;
mod file;
mod kmeans;
mod lane;
mod nearest;
pub mod plugin;
mod probe;
mod readiness;
mod shortlist;
mod rows;

pub use accelerate::VectorAccelerator;
pub use definition::{Approximate, CatalogDefinition, DEFINITIONS, Definitions, KIND, Method, VectorDefinition, definitions_in};
pub use lane::{VectorArtefacts, stage_native_generation};
pub use nearest::{HeldVectorOverlay, NativeNearest, NearestQuery};
pub use plugin::{DESCRIPTOR as VECTOR_DESCRIPTOR, VECTOR_FORMAT, VECTOR_KIND, VectorSpec, vector_plugin};
pub use readiness::mounted_native_definition;
pub use rows::{Partition, UnitProbe};
pub use shortlist::{Budget, Cut, NativeVectorPath, Round, Shortlist, declined};
