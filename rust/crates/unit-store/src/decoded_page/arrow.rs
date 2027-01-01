use std::{ops::Range, sync::{Arc, OnceLock}};

use rtdb_unit_contract::key::ObjectKey;
use rtdb_format::{batch::EventBatch, ipc::PageDecoder, keyed_page::KeyedPage, metadata::MetadataFile, page_directory::PageDirectory, run_index::PointDirectory};
use rtdb_format_keys::DataFormat;
use rtdb_storage_encoding::{id::Iid, time::EventHeader};
use rtdb_value::timestamp::Timestamp;

use super::DecodedLease;

/// Physical bounds of ordered puts whose valid intervals all intersect.
#[derive(Debug)]
pub struct PutBounds {
    pub oldest: usize,
    pub newest: usize,
    pub through: u64,
    pub iid_count: usize,
    /// Absent for identical intervals. Otherwise only a point in this
    /// intersection can be settled from the first put of each IID.
    pub overlap: Option<rtdb_value::time::Interval>,
    /// Within an IID every older version starts strictly before its successor.
    pub strict_times: bool,
}

/// Physical bounds of ordered puts whose valid intervals all intersect, with their boundary headers.
#[derive(Debug, Clone)]
pub struct CachedPutBounds {
    pub oldest: EventHeader,
    pub newest: EventHeader,
    pub through: u64,
    pub iid_count: usize,
    /// Absent for identical intervals. Otherwise only a point in this
    /// intersection can be settled from the first put of each IID.
    pub overlap: Option<rtdb_value::time::Interval>,
    /// Within an IID every older version starts strictly before its successor.
    pub strict_times: bool,
}

/// Physical facts only. Each reader checks its own path, cut and masks.
/// Individual headers stay in the Arrow columns of `CachedEventPage::batch`.
#[derive(Debug)]
pub struct CachedPageSummary {
    pub len: usize,
    pub system_times: Option<(Timestamp, Timestamp)>,
    pub ordered: bool,
    pub consecutive_operations: bool,
    pub first: Option<EventHeader>,
    pub last: Option<EventHeader>,
    pub puts: Option<CachedPutBounds>,
}

/// A decoded event page.
pub struct CachedEventPage {
    pub batch: Arc<arrow_array::RecordBatch>,
    pub events: Option<Arc<EventBatch>>,
    pub iids_sorted: bool,
    /// Funded at cache insertion, filled once on first scan/batch open.
    pub summary: OnceLock<Arc<CachedPageSummary>>,
    /// `rtdb_columnar::page_holds_only_rows` of `batch`. A page that an erase read stays here for the next query.
    pub rows_only: bool,
}

/// An event page under one projection.
pub struct ResidentPage {
    pub entry: Arc<CachedEventPage>,
    pub lease: DecodedLease,
    pub projection: [u8; 32],
    pub object: Option<[u8; 32]>,
    pub digest: Option<[u8; 32]>,
    pub bound: usize,
}

/// The metadata of a file with the bounds of its pages.
pub struct ResidentKeyedMetadata {
    pub data_format: DataFormat,
    pub data_key: ObjectKey,
    pub data_digest: Option<[u8; 32]>,
    pub file: Arc<MetadataFile>,
    pub point: Option<Arc<PointDirectory>>,
    pub pages: Arc<[KeyedPage]>,
    pub length: u64,
    pub lease: DecodedLease,
    pub object_digest: [u8; 32],
    pub charge_bytes: usize,
}

/// The publication and the catalog assertions checked before a query uses a trie index.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScanPublication {
    pub object: rtdb_blob::ExpectedObject,
    pub length: u64,
    pub index: Option<rtdb_format::run_index::RunIndexRef>,
    pub rows: Option<i64>,
}

/// A directory in Arrow schema metadata, paid for on admission and decoded on first use.
pub type EmbeddedDirectory = OnceLock<(Arc<PageDirectory>, Arc<PageDecoder>)>;

/// A rooted file with complete row coverage, independent of any query's read grant.
pub struct ResidentScanMetadata {
    pub publication: ScanPublication,
    pub lease: DecodedLease,
    pub file: Arc<MetadataFile>,
    pub point: Option<Arc<PointDirectory>>,
    pub embedded: Option<Arc<EmbeddedDirectory>>,
    pub file_bytes: usize,
}

/// A verified block of the IIDs of a file.
pub struct ResidentMembershipBlock {
    pub keys: Arc<[[u8; 16]]>,
    pub range: Range<u64>,
    pub lease: DecodedLease,
    pub object_digest: [u8; 32],
}

impl ResidentMembershipBlock {
    pub fn intersects(&self, keys: &[Iid]) -> bool {
        rtdb_format::intersects_iids(&self.keys, keys)
    }
}

/// The compact point directory at the front of a file's metadata.
pub struct ResidentPointDirectory {
    pub point: Arc<PointDirectory>,
    pub lease: DecodedLease,
    pub object_digest: [u8; 32],
    pub length: u64,
    pub prefix_length: u32,
    pub charge_bytes: usize,
}

/// A verified entity-history directory of a persisted trie file.
pub struct ResidentHistoryDirectory {
    pub ranges: Arc<[rtdb_format::entity_history::HistoryRange]>,
    pub owner: [u8; 32],
    pub root_stats: [u8; 44],
    pub range: Range<u64>,
    pub lease: DecodedLease,
    pub bytes_len: usize,
}

/// A verified decoded entity-history page of a persisted trie file.
pub struct ResidentHistoryPage {
    pub page: Arc<rtdb_format::entity_history::HistoryPage>,
    pub root_stats: [u8; 44],
    pub range: Range<u64>,
    pub lease: DecodedLease,
    pub bytes_len: usize,
}
