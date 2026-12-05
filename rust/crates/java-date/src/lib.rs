//! Java and Clojure compatibility: OpenJDK legacy Date formatting and TimeZone, process locale inputs, Java text and case rules.

#[cfg(feature = "legacy-date")]
mod date_calendar;
#[cfg(feature = "legacy-date")]
mod date_display;
#[cfg(feature = "legacy-date")]
mod date_environment;
#[cfg(feature = "legacy-date")]
mod date_locale;
#[cfg(feature = "legacy-date")]
mod date_names;
#[cfg(feature = "legacy-date")]
mod date_number;
#[cfg(feature = "legacy-date")]
mod date_pattern;
#[cfg(feature = "legacy-date")]
mod date_zone_names;
mod java_case;
pub mod jvm_number;
mod java_map;
pub mod java_date;
mod clojure_index;
mod sql_time;
mod duration_text;
pub mod temporal_text;
#[cfg(feature = "java-regex")]
pub mod java_regex;
pub mod java_text;
pub mod scalar;
mod legacy_zone;
#[cfg(feature = "legacy-date")]
mod locale_data;

#[cfg(feature = "legacy-date")]
use crate::java_date as legacy_calendar;

#[cfg(feature = "legacy-date")]
pub use date_environment::{DateClock, DateEnvironment, DateEnvironmentInput, DatePlatform};
#[cfg(feature = "legacy-date")]
pub use date_display::DateDisplay;
#[cfg(feature = "legacy-date")]
pub use date_pattern::DatePattern;
pub use java_case::CaseLanguage;
pub use legacy_zone::LegacyTimeZone;

/// SHA-256 of the verified Temurin 25 CLDR resource archive used to build the locale tables.
#[cfg(feature = "legacy-date")]
pub const LOCALE_DATA_SHA256: &str = locale_data::LOCALE_DATA_SHA256;

#[cfg(all(test, feature = "legacy-date"))]
#[test]
fn locale_receipts_name_the_pinned_archive() {
    assert_eq!(LOCALE_DATA_SHA256, "953468a698924bbf0a70b14cc900365d8311028209cf58473e0678a7f2042458");
}

#[cfg(feature = "legacy-date")]
fn error(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("xtdb.kafka-connect-source/{code}"), message.to_string())
}

pub use java_map::{compute_if_absent_indices as java_hash_map_compute_if_absent_order, indices as java_hash_map_order, put_all_indices as java_hash_map_put_all_order};
pub use clojure_index::{CheckedIndex,ClojureKeyIndex,DuplicateKey,KeySemantics};
pub use sql_time::{parse_sql_timestamp_micros, parse_sql_timestamp_cast, parse_sql_timestamp_instant, parse_sql_local_datetime, parse_sql_zoned_datetime, parse_sql_date_literal, parse_query_clock, validate_sql_time_literal};
pub use duration_text::{DurationLiteral, format_iso_duration};
