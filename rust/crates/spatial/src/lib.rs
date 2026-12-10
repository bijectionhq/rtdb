pub mod plugin;
pub mod postings;

pub use plugin::{DESCRIPTOR as SPATIAL_DESCRIPTOR, GeometryEncodings, SPATIAL_FORMAT, scalar_defs, spatial_plugin, spatial_plugin_with_encodings};

#[cfg(test)]
mod tests;
pub mod errors;
