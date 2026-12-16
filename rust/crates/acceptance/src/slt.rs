//! Passive sqllogictest (`.test`) parser and RTDB-owned observation comparator.
//!
//! The parser keeps only the records that apply to RTDB: `skipif`/`onlyif` conditions name engines, and RTDB answers
//! to [`SLT_ENGINE`], the engine label its imported corpus carries.
//! A query's observed values are rendered per declared column type (`I`, `R`, `T`) and compared under the query's sort
//! mode, either value by value or through the `N values hashing to MD5` digest the script states.

use md5::{Digest, Md5};

use crate::case::TestOutcome;
use crate::pgwire::{BOOL_OID, ResultSet};

/// The engine label RTDB answers to in `skipif`/`onlyif` conditions: the imported corpus names RTDB's SQL surface
/// `xtdb`.
pub const SLT_ENGINE: &str = "xtdb";

/// Sort mode declared on an SLT `query` directive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowSortMode {
    NoSort,
    RowSort,
    ValueSort,
}

/// Declared type of one query result column, which fixes how its values render.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ColumnType {
    /// `I`: integers; a fractional value renders truncated.
    Integer,
    /// `R`: reals, rendered with three decimals.
    Real,
    /// `T`: text; the empty string renders as `(empty)`.
    Text,
}

impl ColumnType {
    fn parse(code: char) -> Option<Self> {
        match code {
            'I' => Some(Self::Integer),
            'R' => Some(Self::Real),
            'T' => Some(Self::Text),
            _ => None,
        }
    }
}

/// The RTDB-owned answer one SLT query states.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum QueryExpectation {
    /// Every rendered value, one per line, in the order the query's sort mode yields.
    Values(Vec<String>),
    /// `count values hashing to md5`: the MD5 digest of every rendered value followed by a newline.
    Hash { count: usize, md5: String },
}

/// One parsed record from an SLT `.test` script that applies to RTDB.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SltRecord {
    StatementOk {
        line: usize,
        sql: String,
        commit_time: Option<String>,
    },
    StatementError {
        line: usize,
        sql: String,
        expected_error: Option<String>,
    },
    Query {
        line: usize,
        columns: Vec<ColumnType>,
        sort: RowSortMode,
        label: Option<String>,
        sql: String,
        expected: QueryExpectation,
    },
    Halt {
        line: usize,
    },
}

impl SltRecord {
    /// The 1-based script line of the record's directive.
    pub fn line(&self) -> usize {
        match self {
            Self::StatementOk { line, .. }
            | Self::StatementError { line, .. }
            | Self::Query { line, .. }
            | Self::Halt { line } => *line,
        }
    }
}

/// Whether the record following a run of `skipif`/`onlyif` conditions applies to RTDB.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Applies {
    Yes,
    No,
}

/// Parses an SLT `.test` script into the ordered [`SltRecord`]s that apply to RTDB, stopping at the first `halt`
/// that applies.
pub fn parse_slt(source: &str) -> Result<Vec<SltRecord>, String> {
    let lines: Vec<&str> = source.lines().collect();
    let mut records = Vec::new();
    let mut applies = Applies::Yes;
    let mut i = 0usize;

    while i < lines.len() {
        let line = strip_comment(lines[i]).trim();
        let line_no = i + 1;
        if line.is_empty() {
            i += 1;
            continue;
        }
        let mut words = line.split_whitespace();
        let directive = words.next().unwrap_or_default();
        match directive {
            "skipif" | "onlyif" => {
                let engine = words
                    .next()
                    .ok_or_else(|| format!("line {line_no}: {directive} names no engine"))?;
                let excluded = (directive == "skipif") == (engine == SLT_ENGINE);
                if excluded {
                    applies = Applies::No;
                }
                i += 1;
            }
            "hash-threshold" => {
                words
                    .next()
                    .and_then(|value| value.parse::<usize>().ok())
                    .ok_or_else(|| format!("line {line_no}: hash-threshold takes a count"))?;
                i += 1;
            }
            "halt" => {
                i += 1;
                if std::mem::replace(&mut applies, Applies::Yes) == Applies::Yes {
                    records.push(SltRecord::Halt { line: line_no });
                    break;
                }
            }
            "statement" => {
                let mode = words.next().unwrap_or_default();
                let rest: Vec<&str> = words.collect();
                i += 1;
                let (sql, next) = take_block(&lines, i, false);
                i = next;
                let record = match mode {
                    "ok" => {
                        let commit_time = match rest.as_slice() {
                            [] => None,
                            ["commit-time", name] if !name.is_empty()
                                && name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_') =>
                            {
                                Some((*name).to_owned())
                            }
                            _ => return Err(format!("line {line_no}: unsupported statement directive '{line}'")),
                        };
                        SltRecord::StatementOk { line: line_no, sql, commit_time }
                    }
                    "error" => SltRecord::StatementError {
                        line: line_no,
                        sql,
                        expected_error: (!rest.is_empty()).then(|| rest.join(" ")),
                    },
                    _ => return Err(format!("line {line_no}: unsupported statement directive '{line}'")),
                };
                if std::mem::replace(&mut applies, Applies::Yes) == Applies::Yes {
                    records.push(record);
                }
            }
            "query" => {
                let types = words
                    .next()
                    .ok_or_else(|| format!("line {line_no}: query directive missing column types"))?;
                let columns = types
                    .chars()
                    .map(|code| {
                        ColumnType::parse(code)
                            .ok_or_else(|| format!("line {line_no}: unknown column type '{code}'"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let sort = match words.next().unwrap_or("nosort") {
                    "nosort" => RowSortMode::NoSort,
                    "rowsort" => RowSortMode::RowSort,
                    "valuesort" => RowSortMode::ValueSort,
                    other => return Err(format!("line {line_no}: unknown query sort mode '{other}'")),
                };
                let label = words.next().map(str::to_owned);
                if let Some(extra) = words.next() {
                    return Err(format!("line {line_no}: unexpected query argument '{extra}'"));
                }
                i += 1;
                let (sql, next) = take_block(&lines, i, true);
                i = next;
                let mut expected_lines = Vec::new();
                if i < lines.len() && lines[i].trim() == "----" {
                    i += 1;
                    while i < lines.len() && !lines[i].trim().is_empty() {
                        expected_lines.push(lines[i].trim_end().to_owned());
                        i += 1;
                    }
                }
                let expected = expectation(expected_lines, line_no)?;
                let record = SltRecord::Query { line: line_no, columns, sort, label, sql, expected };
                if std::mem::replace(&mut applies, Applies::Yes) == Applies::Yes {
                    records.push(record);
                }
            }
            _ => return Err(format!("line {line_no}: unrecognized SLT directive '{line}'")),
        }
    }

    Ok(records)
}

/// A directive line without its trailing `# comment`; a line starting with `#` is all comment.
fn strip_comment(line: &str) -> &str {
    if line.trim_start().starts_with('#') {
        return "";
    }
    match line.find(" #") {
        Some(position) => &line[..position],
        None => line,
    }
}

/// The SQL block starting at `start`, ending at a blank line or, for a query, at its `----` separator.
fn take_block(lines: &[&str], start: usize, query: bool) -> (String, usize) {
    let mut i = start;
    let mut sql = Vec::new();
    while i < lines.len() && !lines[i].trim().is_empty() && !(query && lines[i].trim() == "----") {
        sql.push(lines[i]);
        i += 1;
    }
    (sql.join("\n"), i)
}

fn expectation(lines: Vec<String>, line_no: usize) -> Result<QueryExpectation, String> {
    if let [only] = lines.as_slice()
        && let Some((count, md5)) = only.split_once(" values hashing to ")
    {
        let count = count
            .trim()
            .parse()
            .map_err(|_| format!("line {line_no}: invalid hashed value count '{count}'"))?;
        let md5 = md5.trim();
        if md5.len() != 32 || !md5.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(format!("line {line_no}: invalid result digest '{md5}'"));
        }
        return Ok(QueryExpectation::Hash { count, md5: md5.to_ascii_lowercase() });
    }
    Ok(QueryExpectation::Values(lines))
}

/// Renders the query answer `result` as SLT rows under the declared `columns`.
pub fn render_rows(columns: &[ColumnType], result: &ResultSet) -> Vec<Vec<String>> {
    result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(index, value)| {
                    let column = columns.get(index).copied().unwrap_or(ColumnType::Text);
                    let oid = result.columns.get(index).map_or(0, |column| column.type_oid);
                    render_value(column, oid, value.as_deref())
                })
                .collect()
        })
        .collect()
}

fn render_value(column: ColumnType, type_oid: u32, value: Option<&str>) -> String {
    let Some(text) = value else {
        return "NULL".to_owned();
    };
    let text = match (type_oid, text) {
        (BOOL_OID, "t") => "true",
        (BOOL_OID, "f") => "false",
        _ => text,
    };
    match column {
        ColumnType::Integer => match (text.parse::<i64>(), text.parse::<f64>()) {
            (Ok(integer), _) => integer.to_string(),
            (Err(_), Ok(real)) if real.abs() < 1.0 => "0".to_owned(),
            (Err(_), Ok(real)) if real.is_finite() => real.trunc().to_string(),
            _ => text.to_owned(),
        },
        ColumnType::Real => match text.parse::<f64>() {
            Ok(real) => format!("{real:.3}"),
            Err(_) => text.to_owned(),
        },
        ColumnType::Text if text.is_empty() => "(empty)".to_owned(),
        ColumnType::Text => text.to_owned(),
    }
}

/// The rendered values of `rows` in the order `sort` yields.
pub fn sorted_values(rows: Vec<Vec<String>>, sort: RowSortMode) -> Vec<String> {
    match sort {
        RowSortMode::NoSort => rows.into_iter().flatten().collect(),
        RowSortMode::RowSort => {
            let mut rows = rows;
            rows.sort();
            rows.into_iter().flatten().collect()
        }
        RowSortMode::ValueSort => {
            let mut values: Vec<String> = rows.into_iter().flatten().collect();
            values.sort();
            values
        }
    }
}

/// The lowercase hex MD5 digest of every value followed by a newline, as `N values hashing to` states it.
pub fn values_digest(values: &[String]) -> String {
    let mut hasher = Md5::new();
    for value in values {
        hasher.update(value.as_bytes());
        hasher.update(b"\n");
    }
    hasher.finalize().iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Compares the observed, rendered `rows` of a query with `columns` declared columns against its RTDB-owned
/// `expected` answer under `sort`.
pub fn check_query(
    columns: usize,
    sort: RowSortMode,
    expected: &QueryExpectation,
    rows: Vec<Vec<String>>,
) -> TestOutcome {
    let observed = sorted_values(rows, sort);
    match expected {
        QueryExpectation::Hash { count, md5 } => {
            let digest = values_digest(&observed);
            if observed.len() == *count && digest == *md5 {
                TestOutcome::Pass
            } else {
                TestOutcome::Fail(format!(
                    "expected {count} values hashing to {md5}, got {} values hashing to {digest}",
                    observed.len()
                ))
            }
        }
        QueryExpectation::Values(values) => {
            let expected = match sort {
                RowSortMode::NoSort => values.clone(),
                RowSortMode::ValueSort => sorted_values(vec![values.clone()], RowSortMode::ValueSort),
                RowSortMode::RowSort => {
                    let width = columns.max(1);
                    if values.len() % width != 0 {
                        return TestOutcome::Fail(format!(
                            "{} expected values do not form rows of {width} columns",
                            values.len()
                        ));
                    }
                    let rows = values.chunks(width).map(<[String]>::to_vec).collect();
                    sorted_values(rows, RowSortMode::RowSort)
                }
            };
            if expected == observed {
                TestOutcome::Pass
            } else {
                TestOutcome::Fail(format!("expected {expected:?}, got {observed:?}"))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pgwire::Column;

    fn strings(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_owned()).collect()
    }

    #[test]
    fn parses_statements_queries_labels_hashes_and_halt() {
        let script = r#"
# sample RTDB SLT case
hash-threshold 8

statement ok commit-time add_alpha
INSERT INTO items (_id, label) VALUES (1, 'alpha')

query IT rowsort label-1
SELECT _id, label FROM items
----
1
alpha

query I valuesort
SELECT _id FROM items
----
30 values hashing to 3C13DEE48D9356AE19AF2515E05E6B54

statement error invalid syntax
SELECT FROM

halt

statement ok
SELECT 999
"#;
        let records = parse_slt(script).expect("valid SLT script");
        assert_eq!(records.len(), 5);
        assert!(matches!(&records[0], SltRecord::StatementOk { line: 5, commit_time: Some(name), .. }
            if name == "add_alpha"));
        assert_eq!(
            records[1],
            SltRecord::Query {
                line: 8,
                columns: vec![ColumnType::Integer, ColumnType::Text],
                sort: RowSortMode::RowSort,
                label: Some("label-1".to_owned()),
                sql: "SELECT _id, label FROM items".to_owned(),
                expected: QueryExpectation::Values(strings(&["1", "alpha"])),
            }
        );
        assert!(matches!(
            &records[2],
            SltRecord::Query { expected: QueryExpectation::Hash { count: 30, md5 }, .. }
                if md5 == "3c13dee48d9356ae19af2515e05e6b54"
        ));
        assert!(matches!(
            &records[3],
            SltRecord::StatementError { expected_error: Some(pattern), .. } if pattern == "invalid syntax"
        ));
        assert!(matches!(records[4], SltRecord::Halt { .. }));
    }

    #[test]
    fn keeps_only_records_whose_conditions_admit_rtdb() {
        let script = "\
onlyif mysql # CAST syntax
query I nosort
SELECT CAST(1 AS SIGNED)
----
1

skipif mysql # not compatible
query I nosort
SELECT 2
----
2

skipif xtdb # see #2342
statement ok
SELECT unsupported

onlyif xtdb
statement ok
SELECT 3

skipif postgresql
onlyif mysql
halt

statement ok
SELECT 4
";
        let records = parse_slt(script).expect("valid SLT script");
        let lines: Vec<usize> = records.iter().map(SltRecord::line).collect();
        assert_eq!(lines, vec![8, 18, 25]);
    }

    #[test]
    fn refuses_unknown_directives_and_column_types() {
        assert!(parse_slt("query X nosort\nSELECT 1\n----\n1\n").is_err());
        assert!(parse_slt("statement maybe\nSELECT 1\n").is_err());
        assert!(parse_slt("loop i 0 10\n").is_err());
    }

    #[test]
    fn integer_rendering_has_one_zero_after_truncation() {
        for input in ["-0.875", "-0.0", "0.0", "0.875"] {
            assert_eq!(render_value(ColumnType::Integer, 701, Some(input)), "0");
        }
        assert_eq!(render_value(ColumnType::Integer, 701, Some("-1.875")), "-1");
        assert_eq!(render_value(ColumnType::Real, 701, Some("-0.875")), "-0.875");
    }

    #[test]
    fn renders_values_per_declared_column_type() {
        let result = ResultSet {
            columns: vec![
                Column { name: "i".to_owned(), type_oid: 20 },
                Column { name: "r".to_owned(), type_oid: 701 },
                Column { name: "t".to_owned(), type_oid: 25 },
                Column { name: "b".to_owned(), type_oid: BOOL_OID },
            ],
            rows: vec![
                vec![Some("7.9".to_owned()), Some("8.4852".to_owned()), Some(String::new()), Some("t".to_owned())],
                vec![None, Some("27".to_owned()), Some("fish".to_owned()), Some("f".to_owned())],
            ],
        };
        let columns = [ColumnType::Integer, ColumnType::Real, ColumnType::Text, ColumnType::Text];
        assert_eq!(
            render_rows(&columns, &result),
            vec![strings(&["7", "8.485", "(empty)", "true"]), strings(&["NULL", "27.000", "fish", "false"])]
        );
    }

    #[test]
    fn compares_rows_under_all_sort_modes() {
        let expected = QueryExpectation::Values(strings(&["1", "a", "2", "b"]));
        let reversed = vec![strings(&["2", "b"]), strings(&["1", "a"])];
        assert!(!check_query(2, RowSortMode::NoSort, &expected, reversed.clone()).is_pass());
        assert!(check_query(2, RowSortMode::RowSort, &expected, reversed.clone()).is_pass());
        assert!(check_query(2, RowSortMode::ValueSort, &expected, reversed).is_pass());
        assert!(!check_query(3, RowSortMode::RowSort, &expected, vec![strings(&["1", "a", "2"])]).is_pass());
    }

    #[test]
    fn compares_hashed_results_by_count_and_digest() {
        let rows = vec![strings(&["2"]), strings(&["1"])];
        let digest = values_digest(&strings(&["1", "2"]));
        assert_eq!(digest, "6ddb4095eb719e2a9f0a3f95677d24e0");
        let hashed = QueryExpectation::Hash { count: 2, md5: digest };
        assert!(check_query(1, RowSortMode::RowSort, &hashed, rows.clone()).is_pass());
        assert!(!check_query(1, RowSortMode::NoSort, &hashed, rows).is_pass());
    }
}
