//! The settings that PostgreSQL knows by name and this node does not set apart. One that changes what is allowed or what an
//! answer means is taken only with the value that every session has anyway, so no client believes in a setting without effect.
//!
//! A name that nobody knows is refused: a misspelt `default_transaction_read_onyl` would leave its client in a session that writes.
//! PostgreSQL refuses it too. A name with a dot belongs to the application, as there, and is kept.
//!
//! These change neither, whatever their value, and are kept ([`WITHOUT_BEARING`]):
//! - `lock_timeout`, `deadlock_timeout`: no statement waits for a lock.
//! - `idle_in_transaction_session_timeout`, `idle_session_timeout`: they end a session while its client asks for nothing, and an
//!   idle transaction keeps no other one waiting. It pins no history, and its read is judged
//!   again and again while its client is silent, so it fails once an erase that it misses has run out (`judge_held_read`).
//! - `synchronous_commit`: a commit is told only once it is durable.
//! - `default_transaction_deferrable`, `transaction_deferrable`: a read-only transaction reads one snapshot and is never the
//!   victim of a conflict.
//! - `client_min_messages`, `log_*`, `enable_*`, `work_mem`, `plan_cache_mode` and their like: messages, plans and storage.

use rtdb_value::error::{Anomaly, Result};

/// The settings that change plans, limits, messages, storage or the watch over a connection, and no answer.
const WITHOUT_BEARING: &[&str] = &[
    "allow_in_place_tablespaces", "backend_flush_after", "backslash_quote", "check_function_bodies", "client_connection_check_interval",
    "client_min_messages", "commit_delay", "commit_siblings", "compute_query_id", "constraint_exclusion", "cpu_index_tuple_cost",
    "cpu_operator_cost", "cpu_tuple_cost", "createrole_self_grant", "cursor_tuple_fraction", "deadlock_timeout",
    "default_statistics_target", "default_table_access_method", "default_tablespace", "default_toast_compression",
    "default_transaction_deferrable", "effective_cache_size", "effective_io_concurrency", "escape_string_warning",
    "force_parallel_mode", "from_collapse_limit", "gin_pending_list_limit", "hash_mem_multiplier",
    "idle_in_transaction_session_timeout", "idle_session_timeout", "io_combine_limit", "join_collapse_limit", "lc_messages",
    "lock_timeout", "logical_decoding_work_mem", "maintenance_io_concurrency", "maintenance_work_mem", "max_parallel_maintenance_workers",
    "max_parallel_workers", "max_parallel_workers_per_gather", "max_stack_depth", "min_parallel_index_scan_size",
    "min_parallel_table_scan_size", "operator_precedence_warning", "parallel_leader_participation", "parallel_setup_cost",
    "parallel_tuple_cost", "password_encryption", "plan_cache_mode", "quote_all_identifiers", "random_page_cost",
    "recursive_worktable_factor", "scram_iterations", "seq_page_cost", "ssl_renegotiation_limit", "stats_fetch_consistency",
    "synchronize_seqscans", "synchronous_commit", "tcp_keepalives_count", "tcp_keepalives_idle", "tcp_keepalives_interval",
    "tcp_user_timeout", "temp_buffers", "temp_file_limit", "temp_tablespaces", "transaction_deferrable", "update_process_title",
    "wal_compression", "wal_skip_threshold", "work_mem", "xmlbinary", "xmloption",
];

/// The first letters that such settings share.
const FAMILIES_WITHOUT_BEARING: &[&str] = &["debug_", "enable_", "geqo", "jit", "log_", "trace_", "track_", "vacuum_"];

fn is_kept(name: &str) -> bool {
    let of_the_application = name.contains('.') && !name.starts_with("rtdb.");
    of_the_application || super::is_identity(name) || WITHOUT_BEARING.contains(&name)
        || FAMILIES_WITHOUT_BEARING.iter().any(|family| name.starts_with(family))
}

/// What the server says of itself or of the connection. No client sets it, and a server tells it once at the start.
pub(super) const FACTS: [&str; 2] = ["server_version", "user"];

/// The name whose value is the default access mode of the session.
pub(super) const READ_ONLY: &str = "default_transaction_read_only";

/// Reads a boolean as PostgreSQL does: a word or any beginning of it that names no other one.
pub(super) fn boolean(value: &str) -> Option<bool> {
    let value = value.trim().to_ascii_lowercase();
    let begins = |word: &str, least: usize| value.len() >= least && word.starts_with(&value);
    if value == "1" || begins("true", 1) || begins("yes", 1) || value == "on" { Some(true) }
    else if value == "0" || begins("false", 1) || begins("no", 1) || begins("off", 2) { Some(false) }
    else { None }
}

/// The value that every session has, for the names whose value has a bearing, and whether `value` says the same.
fn stands(name: &str, value: &str) -> Option<(&'static str, bool)> {
    let word = value.trim().trim_matches(['"', '\'']).to_ascii_lowercase();
    let one_of = |words: &[&str]| words.contains(&word.as_str());
    Some(match name {
        "client_encoding" | "server_encoding" => {
            let letters: String = word.chars().filter(char::is_ascii_alphanumeric).collect();
            // A client in SQL_ASCII asks for no conversion, so it takes the bytes that every client gets here.
            ("UTF8", ["utf8", "unicode", "sqlascii"].contains(&letters.as_str()))
        }
        // The order of day and month has no bearing: only ISO dates are written, and only they are read.
        "datestyle" => ("ISO", word.split(',').map(str::trim).all(|part| {
            ["iso", "iso8601", "mdy", "dmy", "ymd", "us", "euro", "european", "noneuro", "noneuropean", "default"].contains(&part)
        })),
        // It would change the text of an interval, and a client that reads only the style it asked for would misread ours.
        "intervalstyle" => ("iso_8601", word == "iso_8601"),
        "bytea_output" => ("hex", word == "hex"),
        // From 1 on PostgreSQL writes the shortest text that reads back as the same number.
        "extra_float_digits" => ("1", one_of(&["1", "2", "3"])),
        "standard_conforming_strings" | "array_nulls" | "integer_datetimes" => ("on", boolean(value) == Some(true)),
        // With `off` PostgreSQL refuses a query whose rows a policy would filter. Here the labels always filter.
        "row_security" => ("on", boolean(value) == Some(true)),
        "transform_null_equals" => ("off", boolean(value) == Some(false)),
        "session_replication_role" => ("origin", one_of(&["origin", "local"])),
        "restrict_nonsystem_relation_kind" => ("''", word.is_empty()),
        "timezone_abbreviations" => ("Default", word == "default"),
        "lc_monetary" | "lc_numeric" | "lc_time" => ("C", one_of(&["", "c", "posix", "c.utf-8", "c.utf8"])),
        // Every transaction is at least as isolated as each of these asks.
        "default_transaction_isolation" | "transaction_isolation" => {
            ("serializable", one_of(&["serializable", "repeatable read", "read committed", "read uncommitted"]))
        }
        // A replication connection, and rows that a search in an index leaves out.
        "replication" => ("off", boolean(value) == Some(false)),
        "gin_fuzzy_search_limit" => ("0", word == "0"),
        "transaction_timeout" => ("0", super::parse_statement_timeout(value).is_ok_and(|limit| limit.is_none())),
        _ => return None,
    })
}

/// Refuses a setting that would have to change what is allowed or what an answer means, and changes nothing here, and a name
/// that nobody knows.
pub(super) fn refuse_unobeyed(name: &str, value: &str) -> Result<()> {
    let name = name.to_ascii_lowercase();
    let why = match name.as_str() {
        "transaction_read_only" => "SET TRANSACTION READ ONLY, or default_transaction_read_only for each new transaction, sets it".to_owned(),
        "seed" => "the random functions take no seed".to_owned(),
        "fallback_output_format" => match value.to_ascii_lowercase().as_str() {
            "json" | "json-ld" | "json_ld" | "transit" => return Ok(()),
            _ => "it is json, json-ld or transit".to_owned(),
        },
        name if FACTS.contains(&name) => "the server alone tells it".to_owned(),
        name => match stands(name, value) {
            Some((_, true)) => return Ok(()),
            None if is_kept(name) => return Ok(()),
            None => {
                return Err(Anomaly::from_code(crate::errors::UNKNOWN_SETTING, format!(
                    "This server has no setting \"{name}\". A setting of your application has a dot in its name")));
            }
            Some((only, false)) => format!("this server has it at {only} and cannot change it"),
        },
    };
    Err(Anomaly::from_code(crate::errors::UNOBEYED_SETTING, format!("\"{name}\" cannot be set to \"{value}\": {why}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_setting_with_a_bearing_is_kept_only_with_the_value_that_holds() {
        for (name, value) in [
            ("client_encoding", "UTF8"), ("client_encoding", "'utf-8'"), ("client_encoding", "SQL_ASCII"), ("datestyle", "ISO"), ("datestyle", "ISO, DMY"), ("datestyle", "iso8601"),
            ("intervalstyle", "ISO_8601"), ("bytea_output", "hex"), ("extra_float_digits", "3"), ("standard_conforming_strings", "true"),
            ("row_security", "on"), ("transform_null_equals", "off"), ("session_replication_role", "origin"), ("lc_numeric", "C"),
            ("transaction_isolation", "serializable"), ("default_transaction_isolation", "Read Committed"), ("transaction_timeout", "0"),
            ("lock_timeout", "5s"), ("idle_in_transaction_session_timeout", "1min"), ("synchronous_commit", "off"), ("custom.tenant", "7"),
            ("enable_seqscan", "off"), ("fallback_output_format", "JSON-LD"), ("replication", "false"), ("role", "none"),
        ] {
            assert!(refuse_unobeyed(name, value).is_ok(), "{name} = {value}");
        }
        for (name, value) in [
            ("client_encoding", "LATIN1"), ("datestyle", "German"), ("DateStyle", "SQL, DMY"), ("intervalstyle", "postgres"), ("bytea_output", "escape"),
            ("extra_float_digits", "0"), ("standard_conforming_strings", "off"), ("array_nulls", "off"), ("row_security", "off"),
            ("transform_null_equals", "on"), ("session_replication_role", "replica"), ("lc_numeric", "de_DE"), ("transaction_read_only", "on"),
            ("default_transaction_isolation", "chaos"), ("transaction_timeout", "5s"), ("seed", "0.5"), ("restrict_nonsystem_relation_kind", "view"),
            ("fallback_output_format", "jsonld"), ("replication", "database"), ("server_version", "9.6"), ("user", "mallory"),
        ] {
            assert_eq!(refuse_unobeyed(name, value).unwrap_err().code, crate::errors::UNOBEYED_SETTING, "{name} = {value}");
        }
    }

    #[test]
    fn a_name_that_nobody_knows_is_refused_by_name() {
        for name in ["default_transaction_read_onyl", "row_securty", "serch_path", "rtdb.await_token", "clock_time", ""] {
            assert_eq!(refuse_unobeyed(name, "on").unwrap_err().code, crate::errors::UNKNOWN_SETTING, "{name}");
        }
    }

    #[test]
    fn a_boolean_is_read_as_postgres_reads_it() {
        for value in ["on", "TRUE", "t", "tr", "yes", "y", " 1 "] { assert_eq!(boolean(value), Some(true), "{value}"); }
        for value in ["off", "of", "false", "f", "no", "n", "0"] { assert_eq!(boolean(value), Some(false), "{value}"); }
        for value in ["", "o", "2", "maybe", "onn"] { assert_eq!(boolean(value), None, "{value}"); }
    }
}
