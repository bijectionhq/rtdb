#![recursion_limit = "256"]

//! Bitemporal full-text search: search files over a trie or a partition group, and the plumbing that builds and reads them.
//! Behavioural spec: dev/doc/fts.allium; plan: dev/doc/fts-implementation.adoc.

pub mod accelerate;
pub mod definitions;
pub mod file;
pub mod lane;
mod member_bounds;
pub mod plugin;
use rtdb_query_scan::rank_cutoff;
mod rank_windows;
mod rectangle;
mod term_directory;
pub mod runtime;

pub use file::{DocMatch, FORMAT_VERSION, MemberMatches, SearchFile, SearchRow, Source, build_search_file, write_group_search_file};
pub use definitions::{SearchDefinition, definitions_in};
pub use lane::{GROUP_BYTES, KIND, SearchArtefacts, search_pages};
pub use plugin::{ClaimStatistics, DESCRIPTOR as SEARCH_DESCRIPTOR, SEARCH_FORMAT, SEARCH_KIND, ScorerStatistics, SearchSpec, search_plugin};
pub use accelerate::SearchAccelerator;
pub use runtime::{Repairs, SearchBuild, SearchRunAudit, SearchRuntime, Suspect};
