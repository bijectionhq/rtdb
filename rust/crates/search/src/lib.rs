#![recursion_limit = "256"]

//! Bitemporal SQL search claims over signed document and term sections.
//! Behavioural spec: `spec/search.allium`.

pub mod file;
#[allow(dead_code)]
mod member_bounds;
pub mod plugin;
#[allow(dead_code)]
mod rank_windows;
pub mod scalars;
pub mod text_fingerprint;
pub mod errors;

pub use file::{
    FORMAT_VERSION, Posting, SearchReceipt, SearchSummary, TermLeafHeader, TermPostings,
    build_packed_search_tree, read_term_header, read_term_postings, spec_digest,
    term_bound,
};
pub use plugin::{
    DESCRIPTOR as SEARCH_DESCRIPTOR, SEARCH_FORMAT, SearchClaimPayload, search_plugin,
};
pub use scalars::scalar_defs;
