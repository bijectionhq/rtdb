//! Per-`Program` compiled regex cache for `LIKE`, `ILIKE`, `LIKE_REGEX`, and `REGEXP_REPLACE`
//! (Pass I §3.3).

use regex::{Regex, RegexBuilder};
use rtdb_value::error::{Anomaly, Result};

/// Maximum compiled NFA/DFA size for a single SQL pattern.
pub const REGEX_SIZE_LIMIT: usize = 10 << 20;

/// Compiles a SQL `LIKE`/`ILIKE` pattern with optional escape character into an anchored `Regex`.
pub fn compile_like_pattern(
    pattern: &str,
    escape: Option<char>,
    case_insensitive: bool,
) -> Result<Regex> {
    let out = rtdb_lang::regex::like_pattern(pattern, escape, case_insensitive).ok_or_else(|| {
        Anomaly::from_code(crate::errors::INVALID_ESCAPE_SEQUENCE, "LIKE pattern ends with a dangling escape character")
    })?;
    RegexBuilder::new(&out)
        .case_insensitive(case_insensitive)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|err| {
            Anomaly::from_code(crate::errors::INVALID_REGEX, format!("Invalid LIKE pattern: {err}"))
        })
}

/// Compiles an ordinary regex pattern with `REGEX_SIZE_LIMIT`.
pub fn compile_regex(pattern: &str, case_insensitive: bool) -> Result<Regex> {
    RegexBuilder::new(pattern)
        .case_insensitive(case_insensitive)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|err| {
            Anomaly::from_code(crate::errors::INVALID_REGEX, format!("Invalid regular expression: {err}"))
        })
}
