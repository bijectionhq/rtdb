#![recursion_limit = "256"]

//! Bitemporal full-text search: per-owner Format 17 packed `CowTree` search files and passive side-index ports.
//! Behavioural spec: `dev/doc/fts.allium`.

pub mod accelerate;
pub mod bm25;
pub mod definitions;
pub mod file;
#[allow(dead_code)]
mod member_bounds;
pub mod plugin;
#[allow(dead_code)]
mod rank_windows;
pub mod runtime;
pub mod scalars;
pub mod scorer;
pub mod text_fingerprint;

pub use accelerate::SearchAccelerator;
pub use definitions::{SearchDefinition, definitions_in};
pub use file::{
    DECODED_PAGE_KIND, FORMAT_VERSION, Posting, SearchReceipt, SearchSummary, TermLeafHeader,
    build_packed_search_tree, match_phrase, read_term_header, read_term_postings, spec_digest,
    term_bound,
};
pub use plugin::{
    ClaimStatistics, DESCRIPTOR as SEARCH_DESCRIPTOR, SEARCH_FORMAT, SEARCH_KIND,
    ScorerStatistics, SearchClaimPayload, SearchSpec, search_plugin,
};
pub use runtime::SearchRuntime;
pub use bm25::{Corpus, Statistics, stored_length};
pub use scalars::scalar_defs;
pub use scorer::{RankScorer, Scorer, bm25, search_corpus_scorer};
