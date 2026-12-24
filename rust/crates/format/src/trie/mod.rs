pub mod bloom;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod filter_frame;
mod filter_step;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
mod insert_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod leaf_find_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod leaf_merge_step;
mod leaf_sort_step;
mod leaf_split_step;
#[allow(clippy::indexing_slicing, clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
pub(crate) mod partition_step;
mod memory;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod node;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod page_cut;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod walk_step;
mod event_row;
mod metadata;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) mod reach_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod select_step;
mod summary_step;
mod published;

pub use crate::generated::rtdb::format::trie as proto;
pub use partition_step::base4_bucket;
pub use leaf_sort_step::KeyedRow;
pub use memory::{Leaf, MemoryHashTrie, StoredNode, TrieConfig, TrieNode};
pub use event_row::EventRow;
pub use page_cut::{Cut, PageLimit, cut_pages};
pub use bloom::Bloom;
pub use filter_frame::{bits_for, read_filter, write_filter};
pub use filter_step::{admits_entry, mark_entry};
pub use metadata::{
    ColumnSummary, Comparison, FileClass, FileMeta, PageSummary, PieceHeader,
    PruningOptions, ScalarBounds, Summary, TemporalSummary, select_pages,
    select_point_pages, summarize, summarize_derived, try_summarize,
};
#[doc(hidden)]
pub use metadata::{select_pages_from_iter, select_pages_with_scratch};
