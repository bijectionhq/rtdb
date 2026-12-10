pub mod plugin;

pub use plugin::{GeometryEncodings, scalar_defs, spatial_plugin, spatial_plugin_with_encodings};

#[cfg(test)]
mod tests;
pub mod errors;
