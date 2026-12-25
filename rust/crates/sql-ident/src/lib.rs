//! Single RTDB SQL keyword lexicon and identifier quoting rules (Pass I §3.1, M1, M22).
//!
//! Both the lexer and `quote_ident` read this single table, through the verified lookup `lexicon::position`
//! (Verus area `sql_ident`). Period pseudo-column names
//! (`_valid_time`, `_system_time`) are intentionally absent (they belong to `rtdb-format::Period`).
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod lexicon;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod quoting;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod unquoted;

/// Classification of an SQL keyword in the RTDB grammar.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum KeywordClass {
    /// Reserved SQL keyword (cannot be used as an unquoted column/table identifier without special context).
    Reserved,
    /// Unreserved keyword (recognized in keyword positions, usable as an identifier elsewhere).
    Unreserved,
    /// Built-in SQL type name keyword.
    TypeName,
    /// Built-in SQL keyword-syntax function name (`COALESCE`, `EXTRACT`, `POSITION`, `SUBSTRING`, `TRIM`, ...).
    FunctionName,
}

/// Static RTDB SQL keyword vocabulary.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Keyword {
    pub canonical: &'static str,
    pub class: KeywordClass,
}

impl Keyword {
    pub const fn is_reserved(self) -> bool {
        matches!(self.class, KeywordClass::Reserved)
    }
}

/// The single immutable RTDB SQL lexicon.
pub struct Lexicon;

macro_rules! lexicon_table {
    (
        reserved: [$($res:literal),* $(,)?],
        type_names: [$($ty:literal),* $(,)?],
        function_names: [$($fun:literal),* $(,)?],
        unreserved: [$($unres:literal),* $(,)?],
    ) => {
        const ALL_KEYWORDS: &[Keyword] = &[
            $(Keyword { canonical: $res, class: KeywordClass::Reserved },)*
            $(Keyword { canonical: $ty, class: KeywordClass::TypeName },)*
            $(Keyword { canonical: $fun, class: KeywordClass::FunctionName },)*
            $(Keyword { canonical: $unres, class: KeywordClass::Unreserved },)*
        ];

        /// The spelling of every keyword, at its index in `ALL_KEYWORDS` (the same expansion order).
        const SPELLINGS: &[&[u8]] = &[
            $($res.as_bytes(),)*
            $($ty.as_bytes(),)*
            $($fun.as_bytes(),)*
            $($unres.as_bytes(),)*
        ];
    };
}

lexicon_table! {
    reserved: [
        "ALL", "ALTER", "ANALYZE", "AND", "ANY", "ARRAY", "AS", "ASC", "ASYMMETRIC",
        "BETWEEN", "BOTH", "BY",
        "CASE", "CAST", "CREATE", "CROSS",
        "CURRENT_CATALOG", "CURRENT_DATE", "CURRENT_SCHEMA", "CURRENT_TIME", "CURRENT_TIMESTAMP", "CURRENT_USER",
        "DEFAULT", "DELETE", "DESC", "DISTINCT", "DROP",
        "ELSE", "EXCEPT", "EXISTS",
        "FALSE", "FETCH", "FOR", "FROM", "FULL",
        "GRANT", "GROUP",
        "HAVING",
        "IN", "INNER", "INSERT", "INTERSECT", "INTO", "IS",
        "JOIN",
        "LATERAL", "LEADING", "LEFT", "LIKE", "ILIKE", "LIMIT",
        "LOCAL_DATE", "LOCALTIME", "LOCALTIMESTAMP",
        "NATURAL", "NOT", "NULL",
        "OFFSET", "ON", "ONLY", "OR", "ORDER", "OUTER", "OVER",
        "PLACING", "PRIMARY",
        "RECURSIVE", "RETURNING", "REVOKE", "RIGHT",
        "SELECT", "SOME", "SYMMETRIC",
        "TABLE", "THEN", "TO", "TRAILING", "TRUE",
        "UNION", "UNIQUE", "UPDATE", "USING",
        "VALUES",
        "WHEN", "WHERE", "WINDOW", "WITH",
    ],
    type_names: [
        "BIGINT", "BOOL", "BOOLEAN", "BPCHAR", "BYTEA",
        "CHAR", "CHARACTER",
        "DATE", "DEC", "DECIMAL", "DOUBLE", "DURATION",
        "FLOAT", "FLOAT4", "FLOAT8",
        "INT", "INT2", "INT4", "INT8", "INTEGER", "INTERVAL",
        "KEYWORD",
        "NUMERIC",
        "OBJECT", "OID",
        "PRECISION",
        "REAL", "REGCLASS", "REGPROC",
        "SMALLINT",
        "TEXT", "TIME", "TIMESTAMP", "TIMESTAMPTZ", "TSTZRANGE",
        "URI", "UUID",
        "VARBINARY", "VARCHAR",
    ],
    function_names: [
        "ARRAY_AGG", "AVG",
        "BOOL_AND", "BOOL_OR",
        "CHARACTER_LENGTH", "CHAR_LENGTH", "COALESCE", "COUNT", "CUME_DIST",
        "CURRENT_SCHEMAS", "CURRENT_SETTING",
        "DATE_BIN", "DATE_TRUNC", "DENSE_RANK",
        "EVERY", "EXTRACT",
        "FIRST_VALUE",
        "GENERATE_SERIES",
        "HAS_ANY_COLUMN_PRIVILEGE", "HAS_SCHEMA_PRIVILEGE", "HAS_TABLE_PRIVILEGE",
        "LAG", "LAST_VALUE", "LEAD", "LIKE_REGEX",
        "MAX", "MIN",
        "NEST_MANY", "NEST_ONE", "NTH_VALUE", "NTILE", "NULLIF",
        "OVERLAY",
        "PERCENTILE_CONT", "PERCENTILE_DISC", "PERCENT_RANK",
        "PG_GET_EXPR", "PG_GET_INDEXDEF", "PG_GET_USERBYID", "PG_SLEEP", "PG_SLEEP_FOR", "PG_TABLE_IS_VISIBLE",
        "POSITION",
        "RANGE_BINS", "RANK", "REGEXP_REPLACE", "ROW_NUMBER",
        "STDDEV_POP", "STDDEV_SAMP", "SUBSTRING", "SUM",
        "TRIM", "TRIM_ARRAY",
        "URI_FRAGMENT", "URI_HOST", "URI_PATH", "URI_PORT", "URI_QUERY", "URI_SCHEME", "URI_USER_INFO",
        "VALUE_OF", "VAR_POP", "VAR_SAMP",
    ],
    unreserved: [
        "_PG_EXPANDARRAY",
        "ASSERT", "ASYNC", "AT", "ATTACH", "AWAIT_TOKEN",
        "BEGIN", "BEGIN_FRAME", "BEGIN_PARTITION",
        "CENTURY", "CHARACTERISTICS", "CHARACTERS", "CLOCK_TIME", "CLOSE", "COMMIT", "COMMITTED", "CONTAINS", "COPY", "CURRENT", "CURRENT_ROW",
        "DATABASE", "DAY", "DECADE", "DETACH", "DISCARD", "DOW", "DOY",
        "END_FRAME", "END_PARTITION", "EPOCH", "EQUALS", "ERASE", "ESCAPE", "EXCLUDE", "EXECUTE", "EXPLAIN",
        "END",
        "FILTER", "FIRST", "FLAG", "FOLLOWING", "FORMAT", "FRAME_ROW",
        "GROUPS",
        "HOUR",
        "IF", "IGNORE", "IMMEDIATELY", "INDEX", "ISODOW", "ISOLATION",
        "KEY",
        "LAGS", "LAST", "LEADS", "LEVEL", "LOCAL",
        "MATERIALIZED", "METADATA", "MICROSECOND", "MILLENNIUM", "MILLISECOND", "MINUTE", "MONTH",
        "NAME", "NANOSECOND", "NEXT", "NO", "NONE", "NOW", "NULLS",
        "OCTETS", "OF", "OFF", "ORDINALITY", "OTHERS", "OVERLAPS",
        "PARTITION", "PASSWORD", "PATCH", "PERIOD", "PLACE", "PLANS", "PORTION", "PRECEDES", "PRECEDING", "PREPARE",
        "QUARTER",
        "RANGE", "READ", "RECORD", "RECORDS", "RENAME", "REPEATABLE", "REPLACE", "RESET", "RESPECT", "ROLE", "ROLLBACK", "ROW", "ROWS",
        "SECOND", "SEQUENCES", "SERIALIZABLE", "SESSION", "SET", "SETTING", "SHOW", "SIMILAR", "SNAPSHOT_TIME", "SNAPSHOT_TOKEN", "START", "STDIN", "STDOUT", "STRICTLY", "SUCCEEDS", "SYNC", "SYSTEM_TIME",
        "TEMP", "TEMPORARY", "TIES", "TIMEZONE", "TIMEZONE_HOUR", "TIMEZONE_MINUTE", "TRANSACTION",
        "UNBOUNDED", "UNCOMMITTED", "UNKNOWN", "UNLISTEN", "UNNEST", "USER",
        "VALID_TIME", "VARYING", "VERSION",
        "WEEK", "WITHIN", "WITHOUT", "WRITE",
        "XTQL",
        "YEAR",
        "ZONE",
    ],
}

/// Whether two spellings are the same bytes.
#[allow(clippy::indexing_slicing, reason = "The lengths are equal, and it runs only at compile time, where a bad index fails the build.")]
const fn same_spelling(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut k = 0;
    while k < a.len() {
        if a[k] != b[k] {
            return false;
        }
        k += 1;
    }
    true
}

/// Whether every keyword is spelled once, so the first entry a word spells is the only one (`lexicon::first_is_only`).
#[allow(clippy::indexing_slicing, reason = "Both loops stop at the length, and it runs only at compile time, where a bad index fails the build.")]
const fn spellings_distinct(spellings: &[&[u8]]) -> bool {
    let mut a = 0;
    while a < spellings.len() {
        let mut b = a + 1;
        while b < spellings.len() {
            if same_spelling(spellings[a], spellings[b]) {
                return false;
            }
            b += 1;
        }
        a += 1;
    }
    true
}

const _: () = assert!(SPELLINGS.len() == ALL_KEYWORDS.len() && spellings_distinct(SPELLINGS));

impl Lexicon {
    /// Looks up an SQL keyword case-insensitively.
    /// The keyword is the table entry the word spells (verified `lexicon::position`).
    pub fn lookup(word: &str) -> Option<Keyword> {
        lexicon::position(SPELLINGS, word.as_bytes()).and_then(|at| ALL_KEYWORDS.get(at)).copied()
    }

    /// Returns `true` if `word` is an RTDB SQL keyword.
    pub fn is_keyword(word: &str) -> bool {
        Self::lookup(word).is_some()
    }

    /// Returns `true` if `ident` can be written unquoted in rendered SQL without case-folding change (`quote_ident`).
    pub fn is_unquoted_identifier(ident: &str) -> bool {
        unquoted::simple(ident.as_bytes()) && !Self::is_keyword(ident)
    }

}

/// Quotes `ident` using the single RTDB SQL lexicon, escaping embedded `"` as `""`.
#[allow(clippy::expect_used, reason = "`quoting::quote` is verified to add only the one-byte `\"` to a UTF-8 text.")]
pub fn quote_ident(ident: &str) -> String {
    if Lexicon::is_unquoted_identifier(ident) {
        ident.to_owned()
    } else {
        String::from_utf8(quoting::quote(ident.as_bytes())).expect("A quoted identifier is UTF-8")
    }
}

/// Applies RTDB SQL unquoted identifier case folding (ASCII lowercase, the verified `unquoted::fold`).
#[allow(clippy::expect_used, reason = "`unquoted::fold` is verified to change only ASCII letters of a UTF-8 text.")]
pub fn fold_unquoted_ident(raw: &str) -> String {
    String::from_utf8(unquoted::fold(raw.as_bytes())).expect("A folded identifier is UTF-8")
}

/// Splits a qualified name into the identifiers it names, the inverse of joining [`quote_ident`] parts with `.`.
///
/// A quoted part keeps its text, reading `""` as `"`, and may hold `.` and spaces.
/// An unquoted part is folded with [`fold_unquoted_ident`].
/// SQL whitespace around a part is ignored.
/// Refuses a part that starts no identifier, and an unterminated quote. Other text after an identifier is refused where
/// `strict`, and else ends the name before it, as in PostgreSQL's `parse_ident`.
/// Every decision is a verified one of [`quoting`] and [`unquoted`] (Verus area `sql_ident`).
pub fn parse_qualified(text: &str, strict: bool) -> Option<Vec<String>> {
    let bytes = text.as_bytes();
    let mut names = Vec::new();
    let mut at = 0;
    loop {
        at = unquoted::skip_spaces(bytes, at);
        if bytes.get(at) == Some(&quoting::QUOTE) {
            // The verified reader stops just after the closing quote.
            let (name, end) = quoting::read_quoted(bytes, at + 1)?;
            names.push(String::from_utf8(name).ok()?);
            at = end;
        } else {
            let end = unquoted::word_end(bytes, at);
            if end == at { return None; }
            // The word ends beside an ASCII byte or the text's end, and folding keeps UTF-8.
            names.push(String::from_utf8(unquoted::fold(bytes.get(at..end)?)).ok()?);
            at = end;
        }
        at = unquoted::skip_spaces(bytes, at);
        match bytes.get(at) {
            Some(b'.') => at += 1,
            Some(_) if strict => return None,
            _ => return Some(names),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lexicon_quotes_keywords_uppercase_and_special_chars() {
        assert_eq!(quote_ident("normal"), "normal");
        assert_eq!(quote_ident("_name"), "_name");
        assert_eq!(quote_ident("select"), "\"select\"");
        assert_eq!(quote_ident("analyse"), "analyse");
        assert_eq!(quote_ident("local_date"), "\"local_date\"");
        assert_eq!(quote_ident("clock_time"), "\"clock_time\"");
        assert_eq!(quote_ident("Foo"), "\"Foo\"");
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_ident(""), "\"\"");
    }

    #[test]
    fn lookup_matches_the_entire_table_case_insensitively() {
        for &keyword in ALL_KEYWORDS {
            assert_eq!(Lexicon::lookup(keyword.canonical), Some(keyword));
            assert_eq!(Lexicon::lookup(&keyword.canonical.to_ascii_lowercase()), Some(keyword));
        }
        assert_eq!(Lexicon::lookup("CuRrEnT_tImEsTaMp"), Lexicon::lookup("CURRENT_TIMESTAMP"));
        assert_eq!(Lexicon::lookup("sélect"), None);
    }

    #[test]
    fn a_quoted_qualified_name_parses_back_to_its_parts() {
        let cases: [&[&str]; 6] = [
            &["normal"],
            &["public", "Scores"],
            &["a.b", "c"],
            &["", "select", "with \"quote\""],
            &[" padded ", "x"],
            &["\"", "..", "\u{e9}t\u{e9}"],
        ];
        for names in cases {
            let rendered = names.iter().map(|name| quote_ident(name)).collect::<Vec<_>>().join(".");
            assert_eq!(parse_qualified(&rendered, true), Some(names.iter().map(|name| name.to_string()).collect()), "{rendered}");
        }
        assert_eq!(parse_qualified(" Public . \"T\" ", true), Some(vec!["public".into(), "T".into()]));
        for refused in ["", "a..b", "a.", "\"open", "1a", "a.(b)"] {
            assert_eq!(parse_qualified(refused, true), None, "{refused}");
            assert_eq!(parse_qualified(refused, false), None, "{refused}");
        }
        for (text, names) in [("\"a\"b", vec!["a"]), ("a\"b", vec!["a"]), ("foo()", vec!["foo"]), ("a b", vec!["a"]), ("S.f(1.2)", vec!["s", "f"])] {
            assert_eq!(parse_qualified(text, true), None, "{text}");
            assert_eq!(parse_qualified(text, false), Some(names.into_iter().map(str::to_owned).collect()), "{text}");
        }
    }

    #[test]
    fn lexicon_holds_no_period_column_names() {
        assert!(!Lexicon::is_keyword("_valid_time"));
        assert!(!Lexicon::is_keyword("_system_time"));
        assert!(!Lexicon::is_keyword("_id"));
        assert!(!Lexicon::is_keyword("_iid"));
    }

    #[test]
    fn lexicon_admits_one_spelling_per_keyword() {
        for canonical in ["ANALYZE", "LOCAL_DATE", "LOCALTIME", "LOCALTIMESTAMP", "_PG_EXPANDARRAY"] {
            assert_eq!(Lexicon::lookup(canonical).unwrap().canonical, canonical);
        }
        for alternate in ["ANALYSE", "LOCALDATE", "LOCAL_TIME", "LOCAL_TIMESTAMP", "PG_EXPANDARRAY"] {
            assert!(!Lexicon::is_keyword(alternate));
        }
    }
}
