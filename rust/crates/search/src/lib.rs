//! Bitemporal full-text search: search files over a trie or a partition group, and the plumbing that builds and reads them.
//! Behavioural spec: dev/doc/fts.allium; plan: dev/doc/fts-implementation.adoc.

pub mod accelerate;
pub mod definitions;
mod readiness;
pub mod file;
pub mod lane;
pub mod nearest;
mod member_bounds;
use rtdb_query::rank_cutoff;
mod rank_windows;
mod rectangle;
mod term_directory;
pub mod runtime;
mod delta;

pub use file::{DocMatch, FORMAT_VERSION, MemberMatches, SearchFile, SearchRow, Source, build_search_file, record_reveals_values, write_group_search_file};
pub use definitions::{SearchDefinition, definitions_in};
pub use readiness::committed_native_ready;
pub use lane::{GROUP_BYTES, KIND, SearchArtefacts, SearchBuilder, search_pages};
pub use accelerate::SearchAccelerator;
pub use nearest::{HeldVectorOverlay, NearestQuery};
pub use runtime::{Repairs, SearchBuild, SearchRuntime, Suspect, visit_run_versions};
