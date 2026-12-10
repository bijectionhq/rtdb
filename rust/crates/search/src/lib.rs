#![recursion_limit = "256"]

//! Bitemporal SQL search claims over signed document and term sections.
//! Behavioural spec: `spec/search.allium`.

#[allow(dead_code)]
mod member_bounds;
pub mod plugin;
#[allow(dead_code)]
mod rank_windows;
pub mod scalars;
pub mod text_fingerprint;
pub mod errors;

pub use plugin::{SearchClaimPayload, search_plugin};
pub use scalars::scalar_defs;
