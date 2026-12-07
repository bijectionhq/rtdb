mod access;
mod definition;
mod lane;
pub mod plugin;
mod postings;

use rtdb_lang::spatial as kernel;
pub use rtdb_lang::spatial::{Classification, Predicate};
pub use access::SpatialIndex;
pub use lane::SpatialArtefacts;
pub use plugin::{DESCRIPTOR as SPATIAL_DESCRIPTOR, GeometryEncodings, SPATIAL_FORMAT, SPATIAL_KIND, SpatialSpec, TAGGED_WKB_V1, scalar_defs, spatial_plugin, spatial_plugin_with_encodings};

#[cfg(test)]
mod tests;
