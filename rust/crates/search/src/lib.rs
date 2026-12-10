#![recursion_limit = "256"]

//! Bitemporal SQL search claims over signed document and term sections.
//! Behavioural spec: `spec/search.allium`.

pub mod plugin;
pub mod scalars;
pub mod text_fingerprint;
pub mod errors;

pub use plugin::{SearchClaimPayload, search_plugin};
pub use scalars::scalar_defs;
