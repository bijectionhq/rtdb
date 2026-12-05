//! Shared allocation and protocol contracts pending their ownership cut.

pub mod lru;
mod allocation;
mod memory;

pub use allocation::AllocationScope;
pub use memory::{MemoryBudget, MemoryReservation};

pub mod kernel;
mod future;
pub use future::{boxed, boxed_with};
pub mod readset;
pub mod rtdb_v1;
pub mod applied_cut;
pub mod capability;
pub mod custody_release;
pub mod scoped_hold;
pub mod transaction_api;
pub mod copy_format;
pub mod range_evidence;
pub mod read_tokens;
pub mod plaintext_delivery;
mod frame_digest;
pub use frame_digest::{FRAME_DIGEST_LEN, frame_digest};
mod id;
pub mod lineage;
pub mod catalog;
mod erase_predicate;
pub use erase_predicate::ErasePredicate;
mod text_fingerprint;
mod relation_types;
mod position;
mod term;
mod version;
mod object_sort;
pub mod object_keys;
pub mod page_layout;

pub use text_fingerprint::text_pair_fingerprint;
pub use id::{PLACED_ATTEMPT_OUTCOME_TABLE, FUNDED_RECEIPTS_TABLE, LineageKeys, LineageSecret, LineageSecrets, ObjectNameKey, TableIids, derive_stats_seed, stores_expiring_transaction_metadata};
pub use relation_types::{absent_type, add_declarations, declare_column_types, merge_column_types};
pub use position::*;
pub use term::{Term, TermSequence};
pub use version::{BuildInfo, DEFAULT_RUNTIME_VERSION, XTDB_COMPATIBLE_VERSION, compiled_build_info, install_runtime_version, runtime_version, runtime_revision};
pub use object_sort::ObjectSort;

/// Local time for pacing, transport cutoffs, and observation.
pub trait HostClock: Send + Sync {
    fn runtime_now(&self) -> std::time::Instant;
    fn steady_now(&self) -> std::time::Instant;
    fn wall_now(&self) -> std::time::SystemTime;
}

pub mod source;
pub mod store;
pub mod store_watch_drain;
pub mod runtime;

pub mod adapter;
pub mod adapter_erase;
pub mod tenant_access;
pub mod log_address;
pub mod fence_backed;
pub mod writer_seal;
pub mod frame_header;
pub mod seal_pack;
pub mod sealed_frame;
pub mod lost_end;
pub mod terminal_memo;

pub mod feed_key;
pub mod deadline;
