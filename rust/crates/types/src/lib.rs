pub mod kernel;
mod future;
pub use future::{boxed, boxed_with};
pub mod readset;
pub mod rtdb_v1;
mod frame_digest;
pub use frame_digest::{FRAME_DIGEST_LEN, frame_digest};
mod id;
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
pub mod search_staging;
pub mod transit_value;

pub use text_fingerprint::text_pair_fingerprint;
#[cfg(any(test, feature = "test-key"))]
pub use id::TestLineageSecret;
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

pub use rtdb_base::{
    Anomaly, AnomalyCategory, AnomalyKind, ERASE_FAMILY_FORBIDDEN, GONE, HISTORY_WINDOW, INVALID_PREDICATE, KEY_EXPIRED, NOT_ERASABLE, NOT_HELD, OverloadCause,
    PIN_CONFLICT, PIN_OUT_OF_WINDOW, Result, SUSPENDED, UNKNOWN_TABLE, ADAPTER_FENCED, WRITER_QUARANTINED,
};
pub use rtdb_base::AllocationScope;
pub use rtdb_base::{MemoryBudget, MemoryReservation};
pub use rtdb_base::{DecimalSpelling, decimal_digit, decimal_spelling, decimal_text_scale, hexadecimal_digit};
pub use rtdb_base::{java_f32_text, java_f64_text, write_java_float};
pub use rtdb_base::murmur3_32;
pub use rtdb_base::Timestamp;

#[cfg(feature = "arrow")]
mod calendar_value;
#[cfg(feature = "arrow")]
pub use calendar_value::CalendarValue;

mod ordered_hex;
pub use ordered_hex::lex_hex;

/// Local time for pacing, transport cutoffs, and observation.
pub trait HostClock: Send + Sync {
    fn runtime_now(&self) -> std::time::Instant;
    fn steady_now(&self) -> std::time::Instant;
    fn wall_now(&self) -> std::time::SystemTime;
}
