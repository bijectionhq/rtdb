pub mod basis;
pub mod bloom;
pub mod catalog;
pub mod catalog_time;
pub mod columns;
pub mod config;
mod custody_index;
pub mod cow_tree;
pub mod data;
pub mod diagnostics;
pub mod envelope;
mod format_floor;
mod stage_binding;
pub mod search_manifest;
pub mod entity_history;
pub mod hll;
pub mod ipc;
mod ipc_decimal;
pub mod keys;
pub mod memory_trie;
pub mod metadata;
pub mod page_directory;
pub mod page_layout;
pub mod page_patch;
pub mod run_index;
mod statistics;
mod publication_identity;
mod publication;
pub mod temporal_text;
pub mod term_directory;
pub mod transit;
pub mod trie_retirement;
mod transit_cell;

pub mod generated {
    include!(concat!(env!("OUT_DIR"), "/xtdb.rs"));
}

pub use generated::xtdb::{block, cols, database, log, postgres, trie};
pub use custody_index::{CUSTODY_GROUP_COLUMN, CUSTODY_INDEX_GROUPS, CustodyGroup, CustodyIndex};
pub use format_floor::{FORMAT_BELOW_FLOOR, FORMAT_UNSUPPORTED, FORMAT_VERSION, raises_format_floor, require_format};
pub use publication::{Derivation, IID_PREFIX_BYTES, IidPrefixRange, PublishRecord, Retirement, derived_publication, derived_retirement, file_meta, file_sha256, publication_files, sealed_under};
impl From<rtdb_types::PhysicalObjectVersion> for log::proto::PublishedObjectVersion {
    fn from(object: rtdb_types::PhysicalObjectVersion) -> Self {
        let rtdb_types::PhysicalObjectVersion { namespace, key, version } = object;
        Self { bucket: Some(namespace.bucket), endpoint: namespace.endpoint, region: namespace.region,
            key: Some(key), version: Some(version), terminal: None }
    }
}

impl From<rtdb_types::PhysicalObjectPublication> for log::proto::PublishedObjectVersion {
    fn from(publication: rtdb_types::PhysicalObjectPublication) -> Self {
        match publication {
            rtdb_types::PhysicalObjectPublication::Version(version) => version.into(),
            rtdb_types::PhysicalObjectPublication::Terminal(publication) => {
                let rtdb_types::TerminalObjectPublication { namespace, key, allocation, etag } = publication;
                Self { bucket: Some(namespace.bucket), endpoint: namespace.endpoint, region: namespace.region,
                    key: Some(key), version: None, terminal: Some(log::proto::TerminalPublication {
                        allocation: Some(allocation.as_bytes().to_vec()), etag: Some(etag),
                    }) }
            }
        }
    }
}

impl log::proto::PublishedObjectVersion {
    pub fn physical_version(&self) -> Option<rtdb_types::PhysicalObjectVersion> {
        if self.terminal.is_some() { return None; }
        Some(rtdb_types::PhysicalObjectVersion {
            namespace: rtdb_types::S3ObjectNamespace {
                bucket: self.bucket.clone()?, endpoint: self.endpoint.clone(), region: self.region.clone(),
            },
            key: self.key.clone()?, version: self.version.clone()?,
        })
    }

    pub fn terminal_publication(&self) -> Option<rtdb_types::TerminalObjectPublication> {
        if self.version.is_some() { return None; }
        let terminal = self.terminal.as_ref()?;
        let allocation = uuid::Uuid::from_slice(terminal.allocation.as_deref()?).ok()?;
        if allocation.is_nil() { return None; }
        Some(rtdb_types::TerminalObjectPublication {
            namespace: rtdb_types::S3ObjectNamespace {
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

pub mod db_log;

mod assertion;
mod placed_attempt;

pub use assertion::{ASSERTION_FAMILY_FENCES, AssertionFamilyFenceMarker,
    AssertionId, AssertionWireError, PlacedId,
    PlacementBinding, Position, RootFamilyDerivativeId, RootLandingBinding, RootLandingTarget,
};
pub use placed_attempt::{PlacedAttempt, PlacedAttemptScope, PlacedAttemptSeed, PlacedDecision, PlacedReservation, PlacedTerminal, PlacedTransfer, PlacedTransferDebt};
