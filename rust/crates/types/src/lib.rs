//! Passive foundation values, errors, time, and allocation budgets.

pub mod affinity;
pub mod lru;
mod error;
mod allocation;
mod memory;
mod decimal_text;
mod float_text;
mod murmur3;
mod timestamp;
mod epoch_timestamp;
mod calendar;
mod instant_text;
mod zone;
mod tzdb;
mod clojure_hash;
mod decimal_float;
pub mod numeric;

pub use error::{
    Anomaly, AnomalyCategory, AnomalyKind, CUT_RETIRED, CUT_UNSEALABLE, ERASE_FAMILY_FORBIDDEN, GONE, HISTORY_WINDOW, INVALID_PREDICATE, KEY_EXPIRED, NOT_ERASABLE, NOT_HELD, OverloadCause, REPLICA_BEHIND,
    PIN_CONFLICT, PIN_OUT_OF_WINDOW, Result, SUSPENDED, TERMINAL_UNSEALED, UNKNOWN_TABLE,
    ADAPTER_FENCED, WRITER_EPOCH_STALE, WRITER_QUARANTINED,
};
pub use allocation::AllocationScope;
pub use memory::{MemoryBudget, MemoryReservation};
pub use decimal_text::{DecimalSpelling, decimal_digit, decimal_spelling, decimal_text_scale, hexadecimal_digit, decimal_parts_text, decimal_text, parse_decimal, write_decimal_digits};
pub use float_text::{java_f32_text, java_f64_text, write_java_float};
pub use murmur3::murmur3_32;
pub use timestamp::Timestamp;

pub use calendar::{CalendarDate, CivilDate, CivilDateTime, DateUnit, parse_iso_local_time, MILLIS_PER_DAY, MIN_CALENDAR_YEAR, MAX_CALENDAR_YEAR, MIN_EPOCH_DAY, MAX_EPOCH_DAY, NANOS_PER_DAY};
pub use instant_text::Instant;
pub use zone::{FixedOffset, ZoneId, legacy_rules, timezone_names, tzdb_version, TZDB_VERSION, TZDB_SHA256};
pub use tzdb::legacy::{LegacyRecurring, LegacyRules, LegacyTransition};
pub use clojure_hash::{clojure_string_hasheq, clojure_symbol_hasheq};
pub use decimal_float::{decimal_bytes_to_f64, decimal_parts_to_f64, float_integer};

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
mod logical;
mod relation_types;
mod ordered;
mod position;
mod term;
mod pg;
mod type_edn;
mod time;
mod interval_step;
#[cfg(feature = "arrow")]
mod value;
#[cfg(feature = "arrow")]
pub mod decimal_arrow;
#[cfg(feature = "arrow")]
mod list_value;
#[cfg(feature = "arrow")]
mod numeric_list;
#[cfg(feature = "arrow")]
mod scalar_list;
mod uri;
mod utf8;
mod version;
mod object_sort;
pub mod object_keys;
pub mod page_layout;
pub mod search_staging;
pub mod transit_value;

pub use text_fingerprint::text_pair_fingerprint;
pub use id::{PLACED_ATTEMPT_OUTCOME_TABLE, FUNDED_RECEIPTS_TABLE, EntityId, Iid, IidReader, LineageKeys, Keyword, LineageSecret, LineageSecrets, ObjectNameKey, RangeRelation, StatsSeed, TableIids, TableRef, TypedRange, INVALID_TYPED_RANGE};
pub use ordered::{OrderedSet, StructFields, StructFieldsIter};
pub use relation_types::{absent_type, add_declarations, declare_column_types, merge_column_types};
pub use logical::{IntervalUnit, ListKind, LogicalType, RunEndWidth, ScalarType, TimeUnit};
pub use type_edn::{TypeForm, function_type_mismatch};
pub use position::*;
pub use term::{Term, TermSequence};
pub use pg::{CAPABILITY_PARAMETER, REQUIRED_INSTALLATION_PARAMETER, VERIFIED_INSTALLATION_PARAMETER, PgType, PgTypeDescriptor, pg_name_oid, pg_table_oid};
pub use time::{ARCHIVE_TX_FROM, ARCHIVE_TX_TO, RANGE_EVENT_POSITION_COLUMN, EventHeader, EventOp, EventOrigin, EventPosition, Interval, RowVersion, TemporalBounds, TimedLogCutoff};
#[cfg(feature = "arrow")]
pub use list_value::{FloatComponent, FloatListSlice, ListBuilder, ListValue, ListView};
#[cfg(feature = "arrow")]
pub use numeric_list::{NumericCell, NumericSpan};
#[cfg(feature = "arrow")]
pub use scalar_list::ScalarList;
#[cfg(feature = "arrow")]
pub use value::{DecimalValue, Value, float_order};
pub use uri::UriParts;
pub use utf8::decode_java_utf8;
pub use version::{BuildInfo, DEFAULT_RUNTIME_VERSION, XTDB_COMPATIBLE_VERSION, compiled_build_info, install_runtime_version, runtime_version, runtime_revision};
pub use object_sort::ObjectSort;

mod spatial_geometry;
pub use spatial_geometry::SpatialGeometryEncoding;


#[cfg(feature = "arrow")]
mod calendar_value;
#[cfg(feature = "arrow")]
pub use calendar_value::CalendarValue;

mod ordered_hex;
pub use ordered_hex::{hex_bytes, lex_hex};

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
