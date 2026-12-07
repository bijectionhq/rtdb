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
    let mut out = String::with_capacity(pattern.len() + 8);
    out.push_str("(?s)\\A");
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        if escape == Some(ch) {
            let escaped = chars.next().ok_or_else(|| {
                Anomaly::incorrect(
                    "xtdb.expression/invalid-escape-sequence",
                    "LIKE pattern ends with a dangling escape character",
                )
            })?;
            out.push_str(&regex::escape(&escaped.to_string()));
        } else {
            match ch {
                '%' => out.push_str(".*"),
                '_' => out.push('.'),
                other => out.push_str(&regex::escape(&other.to_string())),
            }
        }
    }
    out.push_str("\\z");
    RegexBuilder::new(&out)
        .case_insensitive(case_insensitive)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|err| {
            Anomaly::incorrect(
                "xtdb.expression/invalid-regex",
                format!("Invalid LIKE pattern: {err}"),
            )
        })
}

/// Compiles an ordinary regex pattern with `REGEX_SIZE_LIMIT`.
pub fn compile_regex(pattern: &str, case_insensitive: bool) -> Result<Regex> {
    RegexBuilder::new(pattern)
        .case_insensitive(case_insensitive)
        .size_limit(REGEX_SIZE_LIMIT)
        .build()
        .map_err(|err| {
            Anomaly::incorrect(
                "xtdb.expression/invalid-regex",
                format!("Invalid regular expression: {err}"),
            )
        })
}
