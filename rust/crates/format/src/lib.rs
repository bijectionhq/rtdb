pub mod basis;
pub mod bloom;
pub mod catalog;
pub mod catalog_time;
pub mod census;
pub mod place;
pub mod columns;
pub mod config;
pub mod batch;
pub mod cow_page;
pub mod event;
pub mod derived;
pub mod diagnostics;
pub mod entity_history;
pub mod hll;
pub mod ipc;
mod ipc_decimal;
pub mod artefact_keys;
#[cfg(test)]
pub mod memory_trie;
pub mod metadata;
pub mod page_directory;
pub mod run_index;
mod statistics;
pub use statistics::columns_for_event_page;
mod iid_prefix;

pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/protos.rs"));
}

pub use generated::xtdb::database;
pub use schema::BEHIND_SCHEMA;
pub use iid_prefix::{IID_PREFIX_BYTES, IidPrefixRange};
pub mod log_record;

pub mod trie;

pub mod relation_types;

pub mod term;

pub mod batch_ipc;
pub use batch_ipc::{FragmentBytes, decode_batches, decode_batches_observed, encode_batch};
#[cfg(test)]
mod batch_ipc_contract;
pub mod schema;
pub mod system_column;
pub use system_column::{Addressability, Bound, DmlAdmissibility, EventKind, IdentityKind, Period, ProtectedKind, SystemColumn, SystemColumnClass};
