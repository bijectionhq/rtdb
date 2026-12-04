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
mod probe;
mod readiness;
mod ranked_ivf;
pub use ranked_ivf::RankedIvfCatalog;
mod shortlist;
mod rows;

pub use accelerate::{PREDICATE, VectorAccelerator};
pub use definition::{Approximate, CatalogDefinition, DEFINITIONS, Definitions, KIND, Method, VectorDefinition, definitions_in};
pub use lane::{VectorArtefacts, stage_native_generation};
pub use nearest::{HeldVectorOverlay, NativeNearest, NearestQuery};
pub use readiness::mounted_native_definition;
pub use rows::{Partition, UnitProbe};
pub use shortlist::{Budget, Cut, NativeVectorPath, Round, Shortlist, declined};
