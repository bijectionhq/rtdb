//! Single RTDB SQL keyword lexicon and identifier quoting rules (Pass I §3.1, M1, M22).
//!
//! Both the lexer and `quote_ident` read this single table. Period pseudo-column names
//! (`_valid_time`, `_system_time`) are intentionally absent (they belong to `rtdb-format::Period`).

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
    pub const fn name(self) -> &'static str {
        self.canonical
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
        aliases: [$(($alias_from:literal => $alias_to:literal)),* $(,)?],
    ) => {
        const ALL_KEYWORDS: &[Keyword] = &[
            $(Keyword { canonical: $res, class: KeywordClass::Reserved },)*
            $(Keyword { canonical: $ty, class: KeywordClass::TypeName },)*
            $(Keyword { canonical: $fun, class: KeywordClass::FunctionName },)*
            $(Keyword { canonical: $unres, class: KeywordClass::Unreserved },)*
        ];

        const ALIASES: &[(&str, &str)] = &[
            $(($alias_from, $alias_to),)*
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
        "ELSE", "END", "EXCEPT", "EXISTS",
        "FALSE", "FETCH", "FOR", "FROM", "FULL",
        "GRANT", "GROUP",
        "HAVING",
        "IN", "INNER", "INSERT", "INTERSECT", "INTO", "IS",
        "JOIN",
        "LATERAL", "LEADING", "LEFT", "LIKE", "ILIKE", "LIMIT",
        "LOCAL_DATE", "LOCAL_TIME", "LOCAL_TIMESTAMP",
        "NATURAL", "NOT", "NULL",
        "OFFSET", "ON", "ONLY", "OR", "ORDER", "OUTER", "OVER",
        "PLACING", "PRIMARY",
        "RECURSIVE", "RETURNING", "REVOKE", "RIGHT",
        "SELECT", "SOME", "SYMMETRIC",
        "TABLE", "THEN", "TO", "TRAILING", "TRUE",
        "UNION", "UNIQUE", "UPDATE", "USER", "USING",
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
        "CENTURY", "CHARACTERISTICS", "CHARACTERS", "CLOCK_TIME", "COMMIT", "COMMITTED", "CONTAINS", "COPY", "CURRENT", "CURRENT_ROW",
        "DATABASE", "DAY", "DECADE", "DETACH", "DISCARD", "DOW", "DOY",
        "END_FRAME", "END_PARTITION", "EPOCH", "EQUALS", "ERASE", "ESCAPE", "EXCLUDE", "EXECUTE", "EXPLAIN",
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
        "UNBOUNDED", "UNCOMMITTED", "UNKNOWN", "UNNEST",
        "VALID_TIME", "VARYING", "VERSION",
        "WEEK", "WITHIN", "WITHOUT", "WRITE",
        "XTQL",
        "YEAR",
        "ZONE",
    ],
    aliases: [
        ("ANALYSE" => "ANALYZE"),
        ("LOCALDATE" => "LOCAL_DATE"),
        ("LOCALTIME" => "LOCAL_TIME"),
        ("LOCALTIMESTAMP" => "LOCAL_TIMESTAMP"),
        ("PG_EXPANDARRAY" => "_PG_EXPANDARRAY"),
    ],
}

impl Lexicon {
    /// Looks up a keyword case-insensitively, resolving spelling aliases to their canonical keyword.
    pub fn lookup(word: &str) -> Option<Keyword> {
        if let Some(kw) = ALL_KEYWORDS
            .iter()
            .find(|kw| word.eq_ignore_ascii_case(kw.canonical))
        {
            return Some(*kw);
        }
        if let Some((_, canonical)) = ALIASES
            .iter()
            .find(|(spelling, _)| word.eq_ignore_ascii_case(spelling))
        {
            return ALL_KEYWORDS.iter().find(|kw| kw.canonical == *canonical).copied();
        }
        None
    }

    /// Returns `true` if `word` is any RTDB SQL keyword or keyword alias (case-insensitive).
    pub fn is_keyword(word: &str) -> bool {
        Self::lookup(word).is_some()
    }

    /// Returns `true` if `word` is a reserved SQL keyword.
    pub fn is_reserved(word: &str) -> bool {
        Self::lookup(word).is_some_and(|kw| kw.class == KeywordClass::Reserved)
    }

    /// Iterates every canonical keyword in the lexicon.
    pub fn all() -> &'static [Keyword] {
        ALL_KEYWORDS
    }

    /// Returns `true` if `ident` can appear as an unquoted identifier in SQL source (case-insensitive,
    /// not a reserved keyword).
    pub fn is_valid_unquoted_ident(ident: &str) -> bool {
        let mut bytes = ident.bytes();
        let valid_chars = bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_')
            && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'$');
        valid_chars && !Self::is_reserved(ident)
    }

    /// Returns `true` if `ident` can be written unquoted in rendered SQL without case-folding change (`quote_ident`).
    pub fn is_unquoted_identifier(ident: &str) -> bool {
        let mut bytes = ident.bytes();
        let simple = bytes
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
            && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        simple && !Self::is_keyword(ident)
    }

    /// Returns `true` if `ident` must be double-quoted when rendered as SQL.
    pub fn identifier_needs_quotes(ident: &str) -> bool {
        !Self::is_unquoted_identifier(ident)
    }

    /// Quotes `ident` using the single RTDB SQL lexicon, escaping embedded `"` as `""`.
    pub fn quote_ident(ident: &str) -> String {
        if Self::identifier_needs_quotes(ident) {
            format!("\"{}\"", ident.replace('"', "\"\""))
        } else {
            ident.to_owned()
        }
    }

    /// Applies RTDB SQL unquoted identifier case folding (ASCII lowercase).
    pub fn fold_unquoted_ident(raw: &str) -> String {
        raw.to_ascii_lowercase()
    }
}

/// Convenience wrapper for [`Lexicon::identifier_needs_quotes`].
pub fn identifier_needs_quotes(ident: &str) -> bool {
    Lexicon::identifier_needs_quotes(ident)
}

/// Convenience wrapper for [`Lexicon::quote_ident`].
pub fn quote_ident(ident: &str) -> String {
    Lexicon::quote_ident(ident)
}

/// Convenience wrapper for [`Lexicon::fold_unquoted_ident`].
pub fn fold_unquoted_ident(raw: &str) -> String {
    Lexicon::fold_unquoted_ident(raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lexicon_quotes_keywords_uppercase_and_special_chars() {
        assert_eq!(quote_ident("normal"), "normal");
        assert_eq!(quote_ident("_name"), "_name");
        assert_eq!(quote_ident("select"), "\"select\"");
        assert_eq!(quote_ident("analyse"), "\"analyse\"");
        assert_eq!(quote_ident("local_date"), "\"local_date\"");
        assert_eq!(quote_ident("clock_time"), "\"clock_time\"");
        assert_eq!(quote_ident("Foo"), "\"Foo\"");
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_ident(""), "\"\"");
    }

    #[test]
    fn lexicon_holds_no_period_column_names() {
        assert!(!Lexicon::is_keyword("_valid_time"));
        assert!(!Lexicon::is_keyword("_system_time"));
        assert!(!Lexicon::is_keyword("_id"));
        assert!(!Lexicon::is_keyword("_iid"));
    }

    #[test]
    fn lexicon_aliases_resolve_to_canonical_keywords() {
        assert_eq!(Lexicon::lookup("ANALYSE").unwrap().canonical, "ANALYZE");
        assert_eq!(Lexicon::lookup("localtimestamp").unwrap().canonical, "LOCAL_TIMESTAMP");
        assert_eq!(Lexicon::lookup("LOCALDATE").unwrap().canonical, "LOCAL_DATE");
        assert_eq!(Lexicon::lookup("localtime").unwrap().canonical, "LOCAL_TIME");
    }
}
