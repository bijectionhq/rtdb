#![recursion_limit = "256"]

//! Bitemporal full-text search: per-owner Format 17 packed `CowTree` search files and passive side-index ports.
//! Behavioural spec: `dev/doc/fts.allium`.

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
    build_packed_search_tree, match_phrase, read_term_header, read_term_postings, spec_digest,
    term_bound,
};
pub use plugin::{
    DESCRIPTOR as SEARCH_DESCRIPTOR, SEARCH_FORMAT, SEARCH_KIND, SearchClaimPayload, SearchSpec, search_plugin,
};
pub use scalars::scalar_defs;
