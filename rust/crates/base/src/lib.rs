//! Foundation errors, timestamps, allocation budgets and scalar helpers.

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

pub use error::{
    Anomaly, AnomalyCategory, AnomalyKind, ERASE_FAMILY_FORBIDDEN, GONE, HISTORY_WINDOW, INVALID_PREDICATE, KEY_EXPIRED, NOT_ERASABLE, NOT_HELD, OverloadCause,
    PIN_CONFLICT, PIN_OUT_OF_WINDOW, Result, SUSPENDED, UNKNOWN_TABLE, ADAPTER_FENCED, WRITER_QUARANTINED,
};
pub use allocation::AllocationScope;
pub use memory::{MemoryBudget, MemoryReservation};
pub use decimal_text::{DecimalSpelling, decimal_digit, decimal_spelling, decimal_text_scale, hexadecimal_digit};
pub use float_text::{java_f32_text, java_f64_text, write_java_float};
pub use murmur3::murmur3_32;
pub use timestamp::Timestamp;

pub use calendar::{CalendarDate, CivilDate, CivilDateTime, DateUnit, parse_iso_local_time, MILLIS_PER_DAY, MIN_CALENDAR_YEAR, MAX_CALENDAR_YEAR, MIN_EPOCH_DAY, MAX_EPOCH_DAY, NANOS_PER_DAY};
pub use instant_text::Instant;
pub use zone::{FixedOffset, ZoneId, legacy_rules, timezone_names, tzdb_version, TZDB_VERSION, TZDB_SHA256};
pub use tzdb::legacy::{LegacyRecurring, LegacyRules, LegacyTransition};
pub use clojure_hash::{clojure_string_hasheq, clojure_symbol_hasheq};
pub use decimal_float::{decimal_bytes_to_f64, decimal_parts_to_f64, float_integer};
