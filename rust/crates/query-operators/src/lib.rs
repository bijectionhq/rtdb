mod decorrelate;
mod optimize;
mod rewrite;

pub use decorrelate::{decorrelate, filtered_left_unnest_source};
pub use optimize::{TableStatistics, order_joins, prepare};
pub use rewrite::{Ids, with_children};

pub mod legacy_sort;
pub mod select_prefix;
pub mod timsort;

pub fn sort_size_error() -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect("rtdb.query/sort-size", "Sort state exceeds addressable memory")
        .with_kind(rtdb_types::AnomalyKind::ProgramLimitExceeded)
}
