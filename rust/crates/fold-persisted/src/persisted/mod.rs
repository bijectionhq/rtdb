mod batch_times;
pub mod cold_manifests;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod first_ids;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod last_below;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_at_cut;
mod open_basis;
pub mod history;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_choice;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_fetch;
mod page_reader;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_routes;
use crate::point_routes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_ahead;
mod read_set;
pub(crate) mod section_read;
pub use crate::timeseries_store;
mod visible;

use rtdb_format::event::{StoredEvent, StoredOperation};

pub use crate::basis_head::BasisHead;
pub use batch_times::{batch_time_event, records_transaction};
pub use cold_manifests::{ColdReadStats, ColdReadWindow, cold_run_trie, cold_section_tries, load_cold_tries, load_cold_tries_covering, select_cold_manifests};
pub use open_basis::{BasisRequest, batch_time, batch_written_at, first_surviving_version_at_or_after, open_basis, retention_version_at, surviving_data_time, trailing_data_time};
mod read_demand;
pub use read_demand::{basis_ahead, read_admission, read_with_limit, replay_admission};
pub use page_reader::{
    AdmittedPage, CachedLayout, DataProjection, ErasedPages, HeldVersions, OpenedLayout, OpenedTrieMetadata, PageReader, PageRoute,
    PrefetchConfig, RoutedPages, ScanProjection, UnreadRow, ZoneMapPruningStats, DEFAULT_PREFETCH_LOOKAHEAD_PAGES,
    DEFAULT_PREFETCH_MAX_IN_FLIGHT_BYTES, data_told, emptied_versions_of, erased_pages_of, first_refused_row,
    held_versions_of, metadata_told, point_cancelled, read_metadata, read_point_directory, read_query_metadata, read_scan_directory,
    resident_trie_leases, route_pages, trie_events_in, unique_batch_memory_size,
    visit_full_trie_events,
};
pub use read_set::{
    AccountedRows, CarrierRead, Carriers, CountRange, EventSelection, FeedRanges, FeedReader, FeedWindow,
    FootprintIndex, IidWindow, KeySeek, OrderedWork, PageRows, ProjectedEvent, RangeSeek, ReadFootprint,
    ReadKey, ReadSet, ReadsPut, ReceiptVersion, RowWindowAllowance, SectionRows, Shown, ShownRead, Told,
    batch_label, count_rows_erased_after, entities_ever, feed_iid_bounds, feed_put_key, file_row_groups,
    label_index_versions, located_entities_ever, output_section_rows, prefetch, prefetch_from, rebuild_census,
    rebuild_census_tables, try_prefetch_live, try_prefetch_live_from,
    retained_histories, retained_table_history, seek_iid_window, seek_iids_projected_with_compact,
    seek_iids_projected_with_zone_map, seek_iids_projected_with_zone_map_prefetch,
    seek_projected_with_compact, seek_projected_with_zone_map,
    seek_projected_with_zone_map_prefetch, seek_ranges, seek_row_window, stored_expiry, unmasked_row_keys,
    whole_rows_at_cut,
};
pub(crate) use read_set::live_section_rows;
pub use visible::{file_reaches, page_reaches, selected_event};
