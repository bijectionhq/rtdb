//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, ConflictKind, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind, LimitKind, NotFoundKind, UnavailableKind};

pub const ABSORBED_SKETCHES: Code = Code::new("rtdb.catalog/absorbed-sketches", Kind::Fault(FaultKind::Internal));
pub const BASIS_AHEAD: Code = Code::new("rtdb/basis-ahead", Kind::Busy(BusyKind::BasisAhead));
pub const BASIS_RETIRED: Code = Code::new("rtdb/basis-retired", Kind::NotFound(NotFoundKind::NotRetained));
pub const BASIS_UNRETAINED: Code = Code::new("rtdb/basis-unretained", Kind::NotFound(NotFoundKind::NotRetained));
pub const BASIS_WINDOW: Code = Code::new("rtdb.read/basis-window", Kind::Incorrect(IncorrectKind::Invalid));
pub const BIRTH_ROOT: Code = Code::new("rtdb/birth-root", Kind::Incorrect(IncorrectKind::Invalid));
pub const CATALOG_NOT_RESIDENT: Code = Code::new("rtdb.catalog/not-resident", Kind::Fault(FaultKind::Internal));
pub const COMPOUND_INDEX_RANGE: Code = Code::new("rtdb/compound-index-range", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const CONSTRAINT_KEY: Code = Code::new("rtdb/constraint-key", Kind::Incorrect(IncorrectKind::Invalid));
/// The context of a read's error that names the stored file or page view which the read lost.
pub const LOST_FILE: &str = "file";
/// A stored data file that is no Arrow or Parquet file, or that differs from what its metadata or its catalog entry records.
pub const CORRUPT_DATA_FILE: rtdb_format::errors::Damage = rtdb_format::errors::Damage::of("rtdb.query/corrupt-data-file");
pub const CORRUPT_PAGE: Code = Code::new("rtdb.catalog/corrupt-page", Kind::Fault(FaultKind::CorruptObject));
pub const CROSS_SHARD: Code = Code::new("rtdb.shard/cross-shard", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const CUT_REGRESSED: Code = Code::new("rtdb.census/cut-regressed", Kind::Fault(FaultKind::Internal));
pub const CUT_RETIRED: Code = Code::new(rtdb_value::error::CUT_RETIRED, Kind::NotFound(NotFoundKind::CutRetired));
pub const DEFINITION_HISTORY_FULL: Code = Code::new("rtdb/definition-history-full", Kind::Busy(BusyKind::Busy));
pub const DELTA: Code = Code::new("rtdb.catalog/delta", Kind::Fault(FaultKind::Internal));
pub const DELTA_BASE: Code = Code::new("rtdb.catalog/delta-base", Kind::Incorrect(IncorrectKind::Invalid));
pub const EVENT_ROW: Code = Code::new("rtdb.index/event-row", Kind::Incorrect(IncorrectKind::Invalid));
pub const FEED_RESTORED: Code = Code::new("rtdb/feed-restored", Kind::Conflict(ConflictKind::Conflict));
pub const FILE_LAYOUT_SIZE: Code = Code::new("rtdb.query/file-layout-size", Kind::Incorrect(IncorrectKind::Invalid));
pub const FILE_SIZE: Code = Code::new("rtdb.query/file-size", Kind::Incorrect(IncorrectKind::Invalid));
pub const FOLD_ENCODER: Code = Code::new("rtdb/fold-encoder", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FOLD_INVALID_SECTION: Code = Code::new("rtdb.fold/invalid-section", Kind::Fault(FaultKind::Internal));
pub const FOLD_INVALID_SNAPSHOT: Code =
    Code::new("rtdb.fold/invalid-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
/// The instant series of the database take as much of its root as they may, and the decision puts more samples.
pub const INSTANT_SERIES_FULL: Code =
    Code::new("rtdb/instant-series-full", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::SeriesBytes)));
pub const FOLD_META_FULL: Code = Code::new("rtdb/fold-meta-full", Kind::Busy(BusyKind::Busy));
pub const FOREIGN_BASIS: Code = Code::new("rtdb/foreign-basis", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_DEPTH: Code = Code::new("rtdb/fork-depth", Kind::Fault(FaultKind::Internal));
pub const FORK_PAST_PIN: Code = Code::new("rtdb/fork-past-pin", Kind::Fault(FaultKind::Internal));
pub const FORK_PAST_ROOT: Code = Code::new("rtdb/fork-past-root", Kind::Incorrect(IncorrectKind::Invalid));
pub const FORK_POSITION: Code = Code::new("rtdb/fork-position", Kind::Incorrect(IncorrectKind::Invalid));
pub const FUTURE_READ_BASIS: Code = Code::new("rtdb.index/future-read-basis", Kind::Incorrect(IncorrectKind::Invalid));
pub const GROUP_COUNT: Code = Code::new("rtdb/group-count", Kind::Fault(FaultKind::Internal));
pub const GROUP_COUNT_FULL: Code = Code::new("rtdb/group-count-full", Kind::Busy(BusyKind::Busy));
pub const GROUP_COUNT_ROW: Code = Code::new("rtdb/group-count-row", Kind::Fault(FaultKind::Internal));
pub const HEAD_INSTALL: Code = Code::new("rtdb.index/head-install", Kind::Fault(FaultKind::Internal));
pub const HEAD_STEP: Code = Code::new("rtdb.index/head-step", Kind::Fault(FaultKind::Internal));
/// The cut lies between the first held copy of an erase and the record that closed it, so a read of the held copies there
/// would show some of them. The context names the first position that shows all. The caller reads again at a newer cut, as
/// after `rtdb/erased-since-basis`, and a hosted caller is told this code because the kind is busy.
pub const HELD_COPIES_LATER: Code = Code::new("rtdb/held-copies-later", Kind::Busy(BusyKind::Busy));
pub const HISTORY_FLOOR_LOWERED: Code = Code::new("rtdb.history/floor-lowered", Kind::Fault(FaultKind::Internal));
pub const HISTORY_WINDOW: Code = Code::new("rtdb.multi/history-window", Kind::Incorrect(IncorrectKind::Invalid));
pub const HORIZON_ABOVE_HOLDS: Code = Code::new("rtdb/horizon-above-holds", Kind::Incorrect(IncorrectKind::Invalid));
/// A filtered birth of an earlier build left out the index entries of its rows. An erase by unit cannot find those rows.
pub const INDEX_ROWS_MISSING: Code = Code::new("rtdb/index-rows-missing", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const INSTALL_REFUSED: Code = Code::new("rtdb.fold/install-refused", Kind::Fault(FaultKind::Internal));
pub const INVALID_FLUSH: Code = Code::new("rtdb.replication/invalid-flush", Kind::Fault(FaultKind::Internal));
pub const INVALID_FOLD: Code = Code::new("rtdb.history/invalid-fold", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_LIVE_INDEX: Code =
    Code::new("rtdb.index/invalid-live-index", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_OPTIONS: Code = Code::new("rtdb.node/invalid-options", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_PARTITION_TRANSITION: Code =
    Code::new("rtdb.index/invalid-partition-transition", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_RANGE: Code = Code::new("rtdb/invalid-range", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_SECTION: Code = Code::new("rtdb.fold-persisted/invalid-section", Kind::Fault(FaultKind::Internal));
pub const INVALID_SNAPSHOT: Code = Code::new("rtdb.census/invalid-snapshot", Kind::Incorrect(IncorrectKind::Invalid));
pub const MISSING_SNAPSHOT: Code = Code::new("rtdb.census/missing-snapshot", Kind::Fault(FaultKind::Internal));
pub const MOMENT_REGRESSED: Code = Code::new("rtdb.census/moment-regressed", Kind::Fault(FaultKind::Internal));
pub const NO_PART: Code = Code::new("rtdb.shard/no-part", Kind::Fault(FaultKind::Internal));
pub const OVERLAY_ORDER: Code = Code::new("rtdb.index/overlay-order", Kind::Incorrect(IncorrectKind::Invalid));
/// A data file was read out of order: before it was opened, or with a layout that nothing pays for.
pub const PAGE_DIRECTORY: Code = Code::new("rtdb.query/page-directory", Kind::Fault(FaultKind::Internal));
pub const PIN_MISSING: Code = Code::new("rtdb.shard/pin-missing", Kind::Busy(BusyKind::Busy));
pub const PAGE_ENCODE: Code = Code::new("rtdb.catalog/page-encode", Kind::Fault(FaultKind::Internal));
pub const PAGE_KEY: Code = Code::new("rtdb.catalog/page-key", Kind::Fault(FaultKind::Internal));
pub const PAGE_METADATA: Code = Code::new("rtdb.query/page-metadata", Kind::Fault(FaultKind::Internal));
pub const PAGE_NUMBERS: Code =
    Code::new("rtdb.catalog/page-numbers", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const PAGE_SIZE: Code = Code::new("rtdb.query/page-size", Kind::Incorrect(IncorrectKind::Invalid));
pub const PART_CUT: Code = Code::new("rtdb.shard/part-cut", Kind::Fault(FaultKind::Internal));
pub const PLACED_NOT_ID_KEYED: Code =
    Code::new("rtdb.index/placed-not-id-keyed", Kind::Incorrect(IncorrectKind::Invalid));
/// A rebuilt catalog stands below an erase that its source recorded, so its files would count as admitted before it.
pub const REBUILT_BEFORE_ERASE: Code = Code::new("rtdb.catalog/rebuilt-before-erase", Kind::Fault(FaultKind::Internal));
/// The file a rebuilt root names holds another number of rows than were written into it.
pub const REBUILT_SHORT: Code = Code::new("rtdb.catalog/rebuilt-short", Kind::Fault(FaultKind::Internal));
/// A rebuild did not account for every row that a file or the live index of its source records.
pub const REBUILT_UNACCOUNTED: Code = Code::new("rtdb.catalog/rebuilt-unaccounted", Kind::Fault(FaultKind::Internal));
/// A record that adds names to a catalog, or publishes a root, came to the log without the evidence that its objects are
/// stored.
pub const RECORD_NAMES_UNSTORED: Code = Code::new("rtdb.catalog/record-names-unstored", Kind::Fault(FaultKind::Internal));
pub const RESERVATION_INVALID: Code = Code::new("rtdb/reservation-invalid", Kind::Incorrect(IncorrectKind::Invalid));
pub const PLACEMENT_INVALID: Code = Code::new("rtdb.shard/placement-invalid", Kind::Incorrect(IncorrectKind::Invalid));
/// R79 §3.1, CR6: a Mark whose fold digest is not the one the replay of home's log computes, or a zombie home's Mark under an
/// older home epoch than the newest tenure. A writer fault: the follower refuses the frame and alarms.
pub const FOLD_MISMATCH: Code = Code::new("rtdb.shard/fold-mismatch", Kind::Fault(FaultKind::Internal));
pub const PLACEMENT_LOCALITY: Code =
    Code::new(rtdb_value::id::PLACEMENT_LOCALITY, Kind::Incorrect(IncorrectKind::Invalid));
pub const PUBLISH_BEFORE_RESTORE: Code =
    Code::new("rtdb/publish-before-restore", Kind::Incorrect(IncorrectKind::Invalid));
pub const PURGE_RETENTION: Code = Code::new("rtdb.store/purge-retention", Kind::Conflict(ConflictKind::Conflict));
pub const QUERY_BASIS: Code = Code::new("rtdb/query-basis", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const QUERY_CANCELLED: Code = Code::new("rtdb.query/cancelled", Kind::Interrupted(InterruptedKind::Cancelled));
pub const SECTION_ROW_BUDGET: Code = Code::new("rtdb.index/section-row-budget", Kind::Busy(BusyKind::ResourceExhausted));
pub const QUERY_FLUSHED_POSITION: Code = Code::new("rtdb/query-flushed-position", Kind::Fault(FaultKind::Internal));
pub const RANGE_SEEK_UNRESIDENT: Code = Code::new("rtdb/range-seek-unresident", Kind::Fault(FaultKind::Internal));
/// A birth's composition (SHARD-v2 R60 P1 §4) was given owners whose shares are empty or overlap, a table its registry
/// does not hold, or no listing at all.
pub const BIRTH_COMPOSE: Code = Code::new("rtdb.shard/birth-compose", Kind::Fault(FaultKind::Internal));
pub const READ_SET_CUT: Code = Code::new("rtdb/read-set-cut", Kind::Fault(FaultKind::Internal));
pub const READ_SET_MISS: Code = Code::new("rtdb/read-set-miss", Kind::Fault(FaultKind::Internal));
pub const REGISTER_MISMATCH: Code = Code::new("rtdb.census/register-mismatch", Kind::Fault(FaultKind::Internal));
pub const REGISTER_VERSION: Code = Code::new("rtdb.census/register-version", Kind::Incorrect(IncorrectKind::Invalid));
pub const RELATION_FRONTIER: Code = Code::new("rtdb.index/relation-frontier", Kind::Fault(FaultKind::Internal));
pub const RESERVED_FIELD: Code = Code::new("rtdb/reserved-field", Kind::Incorrect(IncorrectKind::Invalid));
pub const RESTORE_CATALOG: Code = Code::new("rtdb/restore-catalog", Kind::Fault(FaultKind::Internal));
pub const RESTORE_CHAIN: Code = Code::new("rtdb/restore-chain", Kind::Incorrect(IncorrectKind::Invalid));
pub const RESTORE_PAST_HEAD: Code = Code::new("rtdb/restore-past-head", Kind::Incorrect(IncorrectKind::Invalid));
pub const RESTORE_UNFLUSHED: Code = Code::new("rtdb.fold-persisted/restore-unflushed", Kind::Incorrect(IncorrectKind::Invalid));
/// The page of a root that a replay met was collected, because a newer root stands.
pub const ROOT_COLLECTED: Code =
    Code::new("rtdb.catalog/root-collected", Kind::Unavailable(UnavailableKind::Unavailable));
pub const ROOT_CUT: Code = Code::new("rtdb.catalog/root-cut", Kind::Incorrect(IncorrectKind::Invalid));
pub const ROOT_FETCH_UNAVAILABLE: Code =
    Code::new("rtdb/root-fetch-unavailable", Kind::Unavailable(UnavailableKind::Unavailable));
/// A page of a new root is larger than a reader is sure to get back. The database would not open from that root.
pub const ROOT_PAGE_UNREADABLE: Code =
    Code::new("rtdb.catalog/root-page-unreadable", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const ROOT_STORE_BOUND: Code = Code::new("rtdb/root-store-bound", Kind::Incorrect(IncorrectKind::Invalid));
pub const ROOT_FORMAT: Code = Code::new("rtdb/root-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const ROOT_MALFORMED: Code = Code::new("rtdb/root-malformed", Kind::Fault(FaultKind::Internal));
pub const ROOT_MISMATCH: Code = Code::new("rtdb/root-mismatch", Kind::Fault(FaultKind::Internal));
pub const ROOT_NAME: Code = Code::new("rtdb.catalog/root-name", Kind::Incorrect(IncorrectKind::Invalid));
pub const RTDB_HISTORY_WINDOW: Code = Code::new("rtdb/history-window", Kind::Incorrect(IncorrectKind::Invalid));
pub const SCAN_LIMIT: Code = Code::new("rtdb/scan-limit", Kind::Fault(FaultKind::Internal));
pub const SCHEMA_KEY: Code = Code::new("rtdb/schema-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const SCHEMA_KEY_CHANGE: Code = Code::new("rtdb/schema-key-change", Kind::Incorrect(IncorrectKind::Invalid));
pub const SCHEMA_SIZE: Code =
    Code::new("rtdb.index/schema-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const SCHEMA_TYPE: Code = Code::new("rtdb/schema-type", Kind::Incorrect(IncorrectKind::Invalid));
pub const SCHEMA_TYPE_CHANGE: Code = Code::new("rtdb/schema-type-change", Kind::Incorrect(IncorrectKind::Invalid));
pub const SCOPED_HOLD: Code = Code::new("rtdb/scoped-hold", Kind::NotFound(NotFoundKind::NotFound));
pub const SCOPED_HOLD_QUOTA: Code = Code::new("rtdb/scoped-hold-quota", Kind::Busy(BusyKind::Busy));
/// A read at a cut older than the structural epoch history keeps.
pub const STRUCTURAL_EPOCHS_RETIRED: Code = Code::new("rtdb.epochs/retired", Kind::NotFound(NotFoundKind::CutRetired));
pub const SKETCH_READ_BOUND: Code =
    Code::new("rtdb.catalog/sketch-read-bound", Kind::Incorrect(IncorrectKind::Invalid));
pub const SKETCH_UNREADABLE: Code = Code::new("rtdb.catalog/sketch-unreadable", Kind::Fault(FaultKind::Internal));
pub const SKETCH_UNSEALED: Code = Code::new("rtdb.catalog/sketch-unsealed", Kind::Fault(FaultKind::Internal));
pub const SNAPSHOT_MISMATCH: Code = Code::new("rtdb.census/snapshot-mismatch", Kind::Fault(FaultKind::Internal));
pub const SNAPSHOT_SIZE: Code =
    Code::new("rtdb.index/snapshot-size", Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)));
pub const SUFFIX_CUT: Code = Code::new("rtdb.index/suffix-cut", Kind::Fault(FaultKind::Internal));
pub const TIMELINE_ORDER: Code = Code::new("rtdb.census/timeline-order", Kind::Fault(FaultKind::Internal));
/// A write that would attach a unit whose anchor stands frozen by an erase (SHARD-v2 §5.1 K2): retryable, since the erase
/// either closes the unit, after which a retry is refused `Erased`, or is cleared, after which the write attaches.
pub const UNIT_ERASING: Code = Code::new("rtdb.shard/unit-erasing", Kind::Busy(BusyKind::Busy));
/// A write decided before a fold that closes a unit it lands, refused at its append (SHARD-v2 §5.1 K9, K10): retryable, and
/// its retry is decided under the closure, so it is refused `Erased` there.
pub const UNIT_ERASED_SINCE_DECISION: Code = Code::new("rtdb.shard/unit-erased-since-decision", Kind::Conflict(ConflictKind::UnitErasedSinceDecision));
pub const TOP_PAGE_KEY: Code = Code::new("rtdb.catalog/top-page-key", Kind::Incorrect(IncorrectKind::Invalid));
pub const TOTALS_OUT_OF_RANGE: Code = Code::new("rtdb.census/totals-out-of-range", Kind::Fault(FaultKind::Internal));
pub const TRANSACTION_ORDER: Code = Code::new("rtdb/transaction-order", Kind::Fault(FaultKind::Internal));
pub const UNADDRESSED_EFFECT: Code = Code::new("rtdb.fold/unaddressed-effect", Kind::Fault(FaultKind::Internal));
pub const UNDECLARED_COLUMN: Code = Code::new("rtdb/undeclared-column", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNKNOWN_BASIS: Code = Code::new("rtdb/unknown-basis", Kind::Incorrect(IncorrectKind::UnknownBasis));
/// The refusal of a bounded key range over a table holding an entity whose `_id` has no byte order.
pub const UNORDERED_ID: Code = Code::new("rtdb/unordered-id", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const UNREGISTERED_ADDRESS: Code = Code::new("rtdb.fold/unregistered-address", Kind::Fault(FaultKind::Internal));
pub const UNREGISTERED_TABLE: Code = Code::new("rtdb.catalog/unregistered-table", Kind::Fault(FaultKind::Internal));
pub const WATCH_CLOSED: Code = Code::new("rtdb.history/watch-closed", Kind::Fault(FaultKind::Internal));
