mod basis_head;
mod batch_times;
pub mod cold_manifests;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod first_ids;
mod last_below;
mod row_at_cut;
mod open_basis;
pub mod history;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod page_choice;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod page_fetch;
mod page_reader;
mod page_times;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod point_evidence;
pub(crate) mod point_routes;
mod read_ahead;
mod read_set;
pub mod timeseries_store;
mod visible;

use rtdb_format::event::{StoredEvent, StoredOperation};

pub use basis_head::BasisHead;
pub(crate) use basis_head::AppliedBasis;
pub use batch_times::{batch_time_event, batch_written_at, records_transaction};
pub use cold_manifests::{ColdReadStats, ColdReadWindow, cold_run_trie, cold_section_tries, load_cold_tries, load_cold_tries_covering, select_cold_manifests};
pub use open_basis::{BasisRequest, batch_time, first_surviving_version_at_or_after, open_basis, retention_version_at, surviving_data_time, trailing_data_time};
mod read_demand;
pub use read_demand::{ScopedCut, basis_ahead, projected, read_admission, read_with_limit, replay_admission, scoped_cut, source_cut, visible_to_labels};
pub use page_reader::*;
pub use read_set::*;
pub use visible::{file_reaches, page_reaches, selected_event};
