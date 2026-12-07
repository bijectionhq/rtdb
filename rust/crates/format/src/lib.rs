pub mod basis;
pub mod bloom;
pub mod catalog;
pub mod catalog_time;
pub mod census;
pub mod columns;
pub mod config;
mod custody_index;
pub mod protected_row;
pub mod cow_page;
pub mod data;
pub mod derived;
pub mod diagnostics;
pub mod decision_clock;
pub mod envelope;
mod format_floor;
mod stage_binding;
pub mod search_manifest;
pub mod entity_history;
pub mod hll;
pub mod ipc;
mod ipc_decimal;
pub mod artefact_keys;
pub mod memory_trie;
pub mod metadata;
pub mod page_directory;
pub mod run_index;
mod statistics;
pub use statistics::columns_for_event_page;
mod publication;
pub mod term_directory;
pub mod transaction_result;

pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/xtdb.rs"));
}

pub use generated::xtdb::{block, cols, database, log};
pub use custody_index::{CUSTODY_GROUP_COLUMN, CUSTODY_INDEX_GROUPS, CustodyGroup, CustodyIndex, custody_group};
pub use format_floor::{FORMAT_BELOW_FLOOR, FORMAT_UNSUPPORTED, FORMAT_VERSION, raises_format_floor, require_format};
pub use publication::{Derivation, IID_PREFIX_BYTES, IidPrefixRange, PublishRecord, Retirement, derived_publication, derived_retirement, file_meta, publication_files, sealed_under};
impl From<rtdb_value::position::PhysicalObjectVersion> for log::proto::PublishedObjectVersion {
    fn from(object: rtdb_value::position::PhysicalObjectVersion) -> Self {
        let rtdb_value::position::PhysicalObjectVersion { namespace, key, version } = object;
        Self { bucket: Some(namespace.bucket), endpoint: namespace.endpoint, region: namespace.region,
            key: Some(key), version: Some(version), terminal: None }
    }
}

impl From<rtdb_value::position::PhysicalObjectPublication> for log::proto::PublishedObjectVersion {
    fn from(publication: rtdb_value::position::PhysicalObjectPublication) -> Self {
        match publication {
            rtdb_value::position::PhysicalObjectPublication::Version(version) => version.into(),
            rtdb_value::position::PhysicalObjectPublication::Terminal(publication) => {
                let rtdb_value::position::TerminalObjectPublication { namespace, key, allocation, etag } = publication;
                Self { bucket: Some(namespace.bucket), endpoint: namespace.endpoint, region: namespace.region,
                    key: Some(key), version: None, terminal: Some(log::proto::TerminalPublication {
                        allocation: Some(allocation.as_bytes().to_vec()), etag: Some(etag),
                    }) }
            }
        }
    }
}

impl log::proto::PublishedObjectVersion {
    pub fn physical_version(&self) -> Option<rtdb_value::position::PhysicalObjectVersion> {
        if self.terminal.is_some() { return None; }
        Some(rtdb_value::position::PhysicalObjectVersion {
            namespace: rtdb_value::position::S3ObjectNamespace {
                bucket: self.bucket.clone()?, endpoint: self.endpoint.clone(), region: self.region.clone(),
            },
            key: self.key.clone()?, version: self.version.clone()?,
        })
    }

    pub fn terminal_publication(&self) -> Option<rtdb_value::position::TerminalObjectPublication> {
        if self.version.is_some() { return None; }
        let terminal = self.terminal.as_ref()?;
        let allocation = uuid::Uuid::from_slice(terminal.allocation.as_deref()?).ok()?;
        if allocation.is_nil() { return None; }
        Some(rtdb_value::position::TerminalObjectPublication {
            namespace: rtdb_value::position::S3ObjectNamespace {
                bucket: self.bucket.clone()?, endpoint: self.endpoint.clone(), region: self.region.clone(),
            },
            key: self.key.clone()?, allocation, etag: terminal.etag.clone()?,
        })
    }
}


#[path = "envelope/log_headers.rs"]
mod log_headers;
pub use log_headers::{
    PROTOBUF_LOG_HEADER, RTDB_EXTENSION_LOG_HEADER, XTDB_REFUSAL_PREFIX,
};

pub mod log_record;
pub mod funded_control;

mod placed_admission;

pub use placed_admission::{PlacedAttempt, PlacedAttemptScope, PlacedAttemptSeed, PlacedReservation};

pub mod trie;

pub mod relation_types;

pub mod term;

pub mod transaction_metadata;

pub mod batch_ipc;
pub use batch_ipc::{FragmentBytes, decode_batches, decode_batches_observed, encode_batch};
#[cfg(test)]
mod batch_ipc_contract;
pub mod schema;
pub mod system_column;
pub use system_column::{Addressability, Bound, DmlAdmissibility, EventKind, IdentityKind, Period, ProtectedKind, SystemColumn, SystemColumnClass};
