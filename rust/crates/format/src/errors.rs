//! The codes this crate raises, each bound to its kind at declaration.

#[path = "errors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_step;

use rtdb_value::error::{Anomaly, BusyKind, Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, LimitKind};

/// The code of stored bytes that do not decode, or that differ from what is recorded of them. Its kind is always the damage
/// of an object, so no reader can tell it as a mistake of its caller. What a caller passes in, and what a writer cannot
/// encode, has a plain [`Code`].
#[derive(Debug)]
pub struct Damage(Code);

impl Damage {
    pub const fn of(name: &'static str) -> Self { Self(Code::new(name, Kind::Fault(FaultKind::CorruptObject))) }

    pub fn code(self) -> Code { self.0 }

    pub fn because(self, error: impl std::fmt::Display) -> Anomaly { self.says(error.to_string()) }

    /// The same for a message that is a text already.
    pub fn says(self, message: impl rtdb_value::error::Wording) -> Anomaly { Anomaly::from_code(self.0, message) }

    /// `error` of a read of a stored object through a decoder that ingested bytes pass too. The codes of such a decoder blame
    /// the caller that gave the bytes, and here nobody gave them. Any other error is unchanged.
    pub fn stored(self, mut error: Anomaly) -> Anomaly {
        let is = |code: Code| error.code == code;
        let (event, arrow) = (is(INVALID_EVENT_DATA), is(rtdb_columnar::errors::INVALID_ARROW));
        if !errors_step::blames_caller(event, arrow, is(rtdb_columnar::errors::RTDB_INVALID_ARROW)) { return error; }
        let context = std::mem::take(&mut error.context);
        let mut damage = self.because(error);
        damage.context.extend(context);
        damage
    }

    pub(crate) fn unread(self, error: std::io::Error) -> Anomaly { unread(error, |error| self.because(error)) }
}

/// What a failed read of a file says. Bytes that end too early are a matter of the file, which `short` states. A failure of
/// the store or of the disk keeps its own kind, because the next read may succeed.
pub(crate) fn unread(error: std::io::Error, short: impl FnOnce(std::io::Error) -> Anomaly) -> Anomaly {
    let ended_early = error.kind() == std::io::ErrorKind::UnexpectedEof;
    match errors_step::read_failure(error.downcast::<Anomaly>(), ended_early) {
        Ok(anomaly) => anomaly,
        Err((errors_step::FailedRead::Short, error)) => short(error),
        Err((errors_step::FailedRead::Unseen, error)) => Anomaly::from_code(READ_FAILED, error.to_string()),
    }
}

/// A batch to send has a null where its schema declares none.
pub const NULL_IN_REQUIRED_COLUMN: Code = Code::new("rtdb.format/null-in-required-column", Kind::Fault(FaultKind::Internal));
/// A local read of a stored file or of its scratch copy failed, and its bytes were not seen.
pub const READ_FAILED: Code = Code::new("rtdb.format/read-failed", Kind::Fault(FaultKind::Internal));

pub const ARROW_SCHEMA: Code = Code::new(
    "rtdb.format/arrow-schema",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COL_META_FLOAT_PRECISION: Code = Code::new(
    "rtdb.format/col-meta-float-precision",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const COL_META_TYPE: Code = Code::new(
    "rtdb.format/col-meta-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const COL_META_UNSIGNED_INT: Code = Code::new(
    "rtdb.format/col-meta-unsigned-int",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const DECIMAL_METADATA: Code = Code::new(
    "rtdb.format/decimal-metadata",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const ENTITY_HISTORY: Code = Code::new(
    "rtdb.format/entity-history",
    Kind::Fault(FaultKind::Internal),
);
/// A stored entity history that does not decode or differs from its directory.
pub const CORRUPT_ENTITY_HISTORY: Damage = Damage::of("rtdb.format/corrupt-entity-history");
/// A stored page whose bytes differ from the digest in its page directory.
pub const FRAME_DIGEST: Damage = Damage::of("rtdb.format/frame-digest");
pub const INVALID_ARTEFACT_PACK: Code = Code::new(
    "rtdb.format/invalid-artefact-pack",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ARTEFACT_SCOPE: Code = Code::new(
    "rtdb.format/invalid-artefact-scope",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_BLOOM: Code = Code::new(
    "rtdb.format/invalid-bloom",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored Bloom bitmap that does not decode.
pub const CORRUPT_BLOOM: Damage = Damage::of("rtdb.format/corrupt-bloom");
pub const INVALID_BUILD_ID: Code = Code::new(
    "rtdb.format/invalid-build-id",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CATALOG: Code = Code::new(
    "rtdb.format/invalid-catalog",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMN_METADATA: Code = Code::new(
    "rtdb.format/invalid-column-metadata",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// Events or series that a caller gives and that no page holds. A reader of a stored page says it with [`Damage::stored`].
pub const INVALID_EVENT_DATA: Code = Code::new(
    "rtdb.format/invalid-event-data",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored series block or its retractions that do not decode.
pub const CORRUPT_SERIES_BLOCK: Damage = Damage::of("rtdb.format/corrupt-series-block");
pub const INVALID_HLL: Code = Code::new(
    "rtdb.format/invalid-hll",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// Stored sketch registers that no writer makes.
pub const CORRUPT_HLL: Damage = Damage::of("rtdb.format/corrupt-hll");
/// R87 X.37.1: an `Xact` share whose kind is absent (pre-cutover bytes) or names a role this build does not know. The
/// refusal's `reason` context says which: `xact-share-kind-absent` or `xact-share-kind-unknown`.
pub const FORMAT_UNSUPPORTED: Code = Code::new(
    "rtdb/format-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// R87 X.37.1: an `Xact` whose shares break the role table (a broken role, a participant named twice, or no single
/// Coordinator share naming its coordinator).
pub const LOG_CORRUPTED: Code = Code::new(
    "rtdb/log-corrupted",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_LOG_ENVELOPE: Code = Code::new(
    "rtdb.format/invalid-log-envelope",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_TRIE_KEY: Code = Code::new(
    "rtdb.format/invalid-trie-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored metadata file that does not decode, or whose nodes do not lead to each data page once.
pub const CORRUPT_TRIE_METADATA: Damage = Damage::of("rtdb.format/corrupt-trie-metadata");
pub const INVALID_TRIE_METADATA: Code = Code::new(
    "rtdb.format/invalid-trie-metadata",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const METADATA_FLAVOUR: Code = Code::new(
    "rtdb.format/metadata-flavour",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const NON_BYTE_BLOOM: Code = Code::new(
    "rtdb.format/non-byte-bloom",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const PAGE_DIRECTORY: Code = Code::new(
    "rtdb.format/page-directory",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored page directory that does not decode, or a data file that differs from it.
pub const CORRUPT_PAGE_DIRECTORY: Damage = Damage::of("rtdb.format/corrupt-page-directory");
/// A stored Parquet file that does not decode, or whose layout or columns no writer makes.
pub const CORRUPT_PARQUET: Damage = Damage::of("rtdb.format/corrupt-parquet");
/// A Parquet file given to a build without the `parquet` feature.
pub const PARQUET_UNSUPPORTED: Code = Code::new(
    "rtdb.format/parquet-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const PATCHED_PAGE_OUTGROWN: Code = Code::new(
    "rtdb.format/patched-page-outgrown",
    Kind::Fault(FaultKind::Internal),
);
pub const RUN_INDEX: Code = Code::new(
    "rtdb.format/run-index",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored run index that does not decode, or a membership block that differs from it.
pub const CORRUPT_RUN_INDEX: Damage = Damage::of("rtdb.format/corrupt-run-index");
/// A stored run index whose prefix differs from the length that its publication records.
pub const RUN_INDEX_PREFIX: Damage = Damage::of("rtdb.format/run-index-prefix");
pub const INVALID_NAME: Code = Code::new(
    "rtdb.index/invalid-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_DECODE: Code = Code::new(
    "rtdb.query/fragment-decode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_ENCODE: Code = Code::new(
    "rtdb.query/fragment-encode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_PATH: Code = Code::new(
    "rtdb.query/iid-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A stored filter of row identifiers that does not decode.
pub const INVALID_IID_FILTER: Damage = Damage::of("rtdb.trie/invalid-iid-filter");
pub const BYTE_RESERVATION: Code = Code::new(
    "rtdb.tx/byte-reservation",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_BASIS: Code = Code::new(
    "rtdb.value/invalid-basis",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ALLOCATION_FAILED: Code = Code::new(
    "rtdb/allocation-failed",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub const TRIE_DEPTH: Code = Code::new(
    "rtdb/trie-depth",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_LIMITS: Code = Code::new(
    "rtdb/trie-limits",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_ROW_OVERFLOW: Code = Code::new(
    "rtdb/trie-row-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const TRIE_SIZE: Code = Code::new(
    "rtdb/trie-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const TRIE_SORT_ALLOCATION: Code = Code::new(
    "rtdb/trie-sort-allocation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COW_TREE: Code = Code::new(crate::cow_page::COW_TREE_ERROR, Kind::Fault(FaultKind::Internal));
pub const RECORD_EXTENSION_UNSUPPORTED: Code = Code::new("rtdb.format/record-extension-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const UNPARSEABLE_ARROW_FILE: Code = Code::new(
    "rtdb.format/unparseable-arrow-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNPARSEABLE_PARQUET_FILE: Code = Code::new(
    "rtdb.format/unparseable-parquet-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_PARQUET: Code = Code::new(
    "rtdb.format/invalid-parquet",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NEGATIVE_POSITION: Code = Code::new(
    "rtdb.format/negative-position",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const ORDERED_INDEX_KEY: Code = Code::new(
    "rtdb.ordered-index/format",
    Kind::Fault(FaultKind::Internal),
);
pub const ENCODE_ANOMALY: Code = Code::new("rtdb.format/encode-anomaly", Kind::Fault(FaultKind::Internal));
pub const INVALID_ANOMALY: Code = Code::new("rtdb.format/invalid-anomaly", Kind::Incorrect(IncorrectKind::Invalid));

pub const INVALID_VECTOR_PARTITION: Code = Code::new(
    "rtdb.vector/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPATIAL_PARTITION: Code = Code::new(
    "rtdb.spatial/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A compressed segment bitmap (`rtdb.segment-bitmap.v1`) whose bytes are not its canonical wire form.
pub const SEGMENT_BITMAP: Damage = Damage::of("rtdb.format/segment-bitmap");
/// A Gorilla XOR float stream (`RTDBTS04` value chunk) whose bits are not its canonical encoding.
pub const XOR_FLOAT_STREAM: Damage = Damage::of("rtdb.format/xor-float-stream");
/// The joined columns of a table need a larger page schema than any node promises to lay out.
pub const LAYOUT_SIZE: Code = Code::new(
    "rtdb.format/layout-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{page_directory::PageDirectory, zone_map::{PAGE_ZONE_MAP_LEN, PageZoneMap}};
    use std::io::{Error, ErrorKind};

    #[test]
    fn a_typed_store_error_survives_an_eof_wrapper_with_its_context() {
        let store = Anomaly::from_code(INVALID_BUILD_ID, "wrong generation").with_context("page", 9.into());
        let reported = CORRUPT_RUN_INDEX.unread(Error::new(ErrorKind::UnexpectedEof, store));
        assert_eq!((reported.code, reported.context.get("page")), (INVALID_BUILD_ID, Some(&9.into())));
        for code in [INVALID_EVENT_DATA, rtdb_columnar::errors::INVALID_ARROW, rtdb_columnar::errors::RTDB_INVALID_ARROW] {
            let decoder = Anomaly::from_code(code, "bad field").with_context("page", 8.into());
            let stored = CORRUPT_RUN_INDEX.stored(decoder);
            assert_eq!((stored.code, stored.context.get("page")), (CORRUPT_RUN_INDEX.code(), Some(&8.into())));
        }
    }

    #[test]
    fn a_failed_read_is_damage_only_where_the_bytes_end() {
        let damage = Kind::Fault(FaultKind::CorruptObject);
        assert_eq!(CORRUPT_RUN_INDEX.unread(Error::from(ErrorKind::UnexpectedEof)).kind, damage);
        assert_eq!(CORRUPT_RUN_INDEX.unread(Error::from(ErrorKind::PermissionDenied)).code, READ_FAILED);
        let store = Anomaly::from_code(INVALID_BUILD_ID, "the store's own refusal");
        assert_eq!(CORRUPT_RUN_INDEX.unread(Error::other(store)).code, INVALID_BUILD_ID);
    }

    #[test]
    fn stored_bytes_that_do_not_decode_are_damage() {
        let damage = Kind::Fault(FaultKind::CorruptObject);
        let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        assert_eq!(PageDirectory::decode("AAAA", |bytes| memory.reserve(bytes)).err().unwrap().kind, damage);
        assert_eq!(PageZoneMap::decode_all(&mut &[0xff; PAGE_ZONE_MAP_LEN][..], 1).unwrap_err().kind, damage);
        assert_eq!(crate::hll::Hll::from_bytes(vec![0; 3]).unwrap_err().kind, damage);
        assert_eq!(crate::bloom::BloomFilter::from_bytes(&[1, 2, 3]).unwrap_err().kind, damage);
        assert_eq!(crate::trie::Bloom::from_bytes(&[1, 2, 3]).unwrap_err().kind, damage);
        assert_eq!(crate::segment_bitmap::UnitSegmentBitmap::decode_from(&mut &[1][..]).unwrap_err().kind, damage);
        assert_eq!(crate::float_xor::decode(&[], 1).unwrap_err().kind, damage);
        assert_eq!(crate::timeseries::VersionedRetractions::decode_exact(&[1]).unwrap_err().kind, damage);
        assert_eq!(crate::timeseries::TimeSeriesExtents::read(b"RTDBTS04").err().unwrap().kind, damage);
    }

    #[test]
    fn a_shared_decoder_blames_the_store_only_for_stored_bytes() {
        let garbage = || crate::event_file::EventFile::open((*b"ARROW1\0\0").into()).err().unwrap();
        assert_eq!(garbage().kind, Kind::Incorrect(IncorrectKind::Invalid));
        let told = CORRUPT_TRIE_METADATA.stored(garbage().with_context("page", 3.into()));
        assert_eq!((told.code, told.context.get("page")), (CORRUPT_TRIE_METADATA.code(), Some(&3.into())));
        assert_eq!(CORRUPT_TRIE_METADATA.stored(Anomaly::from_code(READ_FAILED, "disk")).code, READ_FAILED);
    }
}
