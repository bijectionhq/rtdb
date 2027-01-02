//! Single RTDB SQL keyword lexicon and identifier quoting rules (Pass I §3.1, M1, M22).
//!
//! Both the lexer and `quote_ident` read this single table, through the verified lookup `lexicon::position`
//! (Verus area `sql_ident`). Period pseudo-column names
//! (`_valid_time`, `_system_time`) are intentionally absent (they belong to `rtdb-format::Period`).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod lexicon;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod qualified;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod quoting;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod unquoted;

pub use lexicon::{Keyword, KeywordClass};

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

const _: () = assert!(SPELLINGS.len() == ALL_KEYWORDS.len() && lexicon::spellings_distinct(SPELLINGS));

/// Only a spelling beginning with the word's first byte, uppercased as ASCII, can match.
/// Partition the single table once, retaining its order and keyword classes within each group.
const KEYWORDS: usize = ALL_KEYWORDS.len();
const ASCII: usize = 128;

struct KeywordIndex {
    words: [Keyword; KEYWORDS],
    spellings: [&'static [u8]; KEYWORDS],
    starts: [usize; ASCII + 1],
}

#[allow(clippy::indexing_slicing, reason = "The compiler evaluates and bounds-checks this fixed table.")]
static BY_INITIAL: KeywordIndex = {
    let mut index = KeywordIndex {
        words: [ALL_KEYWORDS[0]; KEYWORDS],
        spellings: [SPELLINGS[0]; KEYWORDS],
        starts: [0; ASCII + 1],
    };
    let mut out = 0;
    let mut initial = 0;
    while initial < ASCII {
        let mut i = 0;
        while i < KEYWORDS {
            if SPELLINGS[i][0] as usize == initial {
                index.words[out] = ALL_KEYWORDS[i];
                index.spellings[out] = SPELLINGS[i];
                out += 1;
            }
            i += 1;
        }
        initial += 1;
        index.starts[initial] = out;
    }
    assert!(out == KEYWORDS);
    index
};

impl KeywordIndex {
    fn candidates(&self, word: &str) -> (&[Keyword], &[&[u8]]) {
        let Some(first) = word.as_bytes().first() else { return (&[], &[]); };
        let initial = usize::from(first.to_ascii_uppercase());
        let Some(&[start, end]) = self.starts.get(initial..=initial + 1) else { return (&[], &[]); };
        (self.words.get(start..end).unwrap_or_default(), self.spellings.get(start..end).unwrap_or_default())
    }
}

impl Lexicon {
    /// Looks up an SQL keyword case-insensitively.
    /// The keyword is the table entry the word spells (verified `lexicon::lookup_in`).
    pub fn lookup(word: &str) -> Option<Keyword> {
        let (words, spellings) = BY_INITIAL.candidates(word);
        lexicon::lookup_in(words, spellings, word.as_bytes())
    }

    /// Returns `true` if `word` is an RTDB SQL keyword.
    pub fn is_keyword(word: &str) -> bool {
        let (_, spellings) = BY_INITIAL.candidates(word);
        lexicon::is_keyword_in(spellings, word.as_bytes())
    }

    /// Returns `true` if `ident` can be written unquoted in rendered SQL without case-folding change (`quote_ident`).
    pub fn is_unquoted_identifier(ident: &str) -> bool {
        let (_, spellings) = BY_INITIAL.candidates(ident);
        qualified::is_unquoted_identifier(spellings, ident.as_bytes())
    }
}

/// Quotes `ident` using the single RTDB SQL lexicon, escaping embedded `"` as `""`.
#[allow(clippy::expect_used, reason = "`qualified::quote_ident_bytes` is verified to leave UTF-8 text valid.")]
pub fn quote_ident(ident: &str) -> String {
    let (_, spellings) = BY_INITIAL.candidates(ident);
    String::from_utf8(qualified::quote_ident_bytes(spellings, ident.as_bytes())).expect("A quoted identifier is UTF-8")
}

/// Normalizes one decoded identifier, folding ASCII capitals only when it was unquoted.
#[allow(clippy::expect_used, reason = "`unquoted::normalize` preserves every non-ASCII byte and maps ASCII to ASCII.")]
pub fn normalize_ident(raw: &str, quoted: bool) -> String {
    String::from_utf8(unquoted::normalize(raw.as_bytes(), quoted)).expect("A normalized identifier is UTF-8")
}

/// Splits a qualified name into the identifiers it names, the inverse of joining [`quote_ident`] parts with `.`.
///
/// A quoted part keeps its text, reading `""` as `"`, and may hold `.` and spaces.
/// An unquoted part uses the same ASCII folding as [`normalize_ident`].
/// SQL whitespace around a part is ignored.
/// Refuses a part that starts no identifier, and an unterminated quote. Other text after an identifier is refused where
/// `strict`, and else ends the name before it, as in PostgreSQL's `parse_ident`.
/// Every decision is a verified one of [`qualified`], [`quoting`], and [`unquoted`] (Verus area `sql_ident`).
pub fn parse_qualified(text: &str, strict: bool) -> Option<Vec<String>> {
    let parts = qualified::parse_qualified_bytes(text.as_bytes(), strict)?;
    parts.into_iter().map(String::from_utf8).collect::<Result<Vec<_>, _>>().ok()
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
    fn lexical_lookup_and_quoting_agree_with_the_complete_table() {
        let check = |word: &str| {
            let bytes = word.as_bytes();
            let expected = lexicon::lookup_in(ALL_KEYWORDS, SPELLINGS, bytes);
            assert_eq!(Lexicon::lookup(word), expected, "{word}");
            assert_eq!(Lexicon::is_keyword(word), expected.is_some(), "{word}");
            assert_eq!(Lexicon::is_unquoted_identifier(word), qualified::is_unquoted_identifier(SPELLINGS, bytes), "{word}");
            assert_eq!(quote_ident(word).as_bytes(), qualified::quote_ident_bytes(SPELLINGS, bytes), "{word}");
        };
        for word in ["", "_pg_expandarray", "_pg_expandarray2", "étoile", "seℓect", "日本語", "a\"b"] {
            check(word);
        }
        for keyword in ALL_KEYWORDS {
            let lower = keyword.canonical.to_ascii_lowercase();
            check(&lower);
            check(&format!("{lower}_"));
            check(&lower[1..]);
        }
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
        let parts = ["", "a", "select", "Case", "a.b", "\".\"", "a\"\"", "x$y", "été", "\t"];
        for first in parts {
            for second in parts {
                let rendered = format!("{}.{}", quote_ident(first), quote_ident(second));
                let call = format!("{rendered}(arg.with.dots)");
                assert_eq!(parse_qualified(&call, true), None, "{call}");
                assert_eq!(parse_qualified(&call, false), Some(vec![first.to_owned(), second.to_owned()]), "{call}");
                for strict in [false, true] {
                    assert_eq!(parse_qualified(&rendered, strict), Some(vec![first.to_owned(), second.to_owned()]), "{rendered}");
                    assert_eq!(parse_qualified(&format!("{rendered}."), strict), None, "{rendered}");
                }
            }
        }
        let tight = "a.b.c.d.e";
        for strict in [false, true] {
            let names = parse_qualified(tight, strict).unwrap();
            assert_eq!(names, ["a", "b", "c", "d", "e"]);
            assert_eq!(2 * names.len(), tight.len() + 1);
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
