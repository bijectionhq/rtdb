//! Passive sqllogictest (`.test`) parser and RTDB-owned observation comparator.

use crate::case::TestOutcome;

/// Sort mode declared on an SLT `query` directive.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowSortMode {
    NoSort,
    RowSort,
    ValueSort,
}

/// One parsed record from an SLT `.test` script.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SltRecord {
    StatementOk {
        line: usize,
        sql: String,
    },
    StatementError {
        line: usize,
        sql: String,
        expected_error: Option<String>,
    },
    Query {
        line: usize,
        columns: String,
        sort: RowSortMode,
        sql: String,
        expected_lines: Vec<String>,
    },
    Halt {
        line: usize,
    },
}

/// Parses an SLT `.test` script into ordered [`SltRecord`] entries.
pub fn parse_slt(source: &str) -> Result<Vec<SltRecord>, String> {
    let lines: Vec<&str> = source.lines().collect();
    let mut records = Vec::new();
    let mut i = 0usize;

    while i < lines.len() {
        let line = lines[i].trim();
        let line_no = i + 1;
        if line.is_empty() || line.starts_with('#') {
            i += 1;
            continue;
        }
        if line == "halt" {
            records.push(SltRecord::Halt { line: line_no });
            break;
        }
        if line.starts_with("hash-threshold")
            || line.starts_with("skipif")
            || line.starts_with("onlyif")
        {
            i += 1;
            continue;
        }
        if let Some(rest) = line.strip_prefix("statement ") {
            let mode = rest.trim();
            i += 1;
            let mut sql_lines = Vec::new();
            while i < lines.len() && !lines[i].trim().is_empty() {
                sql_lines.push(lines[i]);
                i += 1;
            }
            let sql = sql_lines.join("\n");
            if mode == "ok" {
                records.push(SltRecord::StatementOk { line: line_no, sql });
            } else if let Some(err_pat) = mode.strip_prefix("error") {
                let expected_error = err_pat.trim();
                records.push(SltRecord::StatementError {
                    line: line_no,
                    sql,
                    expected_error: (!expected_error.is_empty()).then(|| expected_error.to_owned()),
                });
            } else {
                return Err(format!("line {line_no}: unsupported statement mode '{mode}'"));
            }
            continue;
        }
        if let Some(rest) = line.strip_prefix("query ") {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            let columns = parts
                .first()
                .ok_or_else(|| format!("line {line_no}: query directive missing column types"))?
                .to_string();
            let sort = match parts.get(1).copied().unwrap_or("nosort") {
                "nosort" => RowSortMode::NoSort,
                "rowsort" => RowSortMode::RowSort,
                "valuesort" => RowSortMode::ValueSort,
                other => return Err(format!("line {line_no}: unknown query sort mode '{other}'")),
            };
            i += 1;
            let mut sql_lines = Vec::new();
            while i < lines.len() && lines[i].trim() != "----" && !lines[i].trim().is_empty() {
                sql_lines.push(lines[i]);
                i += 1;
            }
            let mut expected_lines = Vec::new();
            if i < lines.len() && lines[i].trim() == "----" {
                i += 1;
                while i < lines.len() && !lines[i].trim().is_empty() {
                    expected_lines.push(lines[i].to_owned());
                    i += 1;
                }
            }
            records.push(SltRecord::Query {
                line: line_no,
                columns,
                sort,
                sql: sql_lines.join("\n"),
                expected_lines,
            });
            continue;
        }
        return Err(format!("line {line_no}: unrecognized SLT directive '{line}'"));
    }

    Ok(records)
}

/// Compares observed query rows against RTDB-owned expected rows under `sort`.
pub fn compare_rows(
    expected: &[Vec<String>],
    observed: &[Vec<String>],
    sort: RowSortMode,
) -> TestOutcome {
    match sort {
        RowSortMode::NoSort => {
            if expected == observed {
                TestOutcome::Pass
            } else {
                TestOutcome::Fail(format!(
                    "row mismatch (nosort): expected {expected:?}, got {observed:?}"
                ))
            }
        }
        RowSortMode::RowSort => {
            let mut exp = expected.to_vec();
            let mut obs = observed.to_vec();
            exp.sort();
            obs.sort();
            if exp == obs {
                TestOutcome::Pass
            } else {
                TestOutcome::Fail(format!(
                    "row mismatch (rowsort): expected {exp:?}, got {obs:?}"
                ))
            }
        }
        RowSortMode::ValueSort => {
            let mut exp: Vec<&String> = expected.iter().flatten().collect();
            let mut obs: Vec<&String> = observed.iter().flatten().collect();
            exp.sort();
            obs.sort();
            if exp == obs {
                TestOutcome::Pass
            } else {
                TestOutcome::Fail(format!(
                    "value mismatch (valuesort): expected {exp:?}, got {obs:?}"
                ))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_statements_queries_and_halt() {
        let script = r#"
# sample RTDB SLT case
statement ok
INSERT INTO items (_id, label) VALUES (1, 'alpha')

query IT rowsort
SELECT _id, label FROM items
----
1
alpha

statement error invalid syntax
SELECT FROM

halt
statement ok
SELECT 999
"#;
        let records = parse_slt(script).expect("valid SLT script");
        assert_eq!(records.len(), 4);
        assert!(matches!(records[0], SltRecord::StatementOk { .. }));
        match &records[1] {
            SltRecord::Query {
                columns,
                sort,
                expected_lines,
                ..
            } => {
                assert_eq!(columns, "IT");
                assert_eq!(*sort, RowSortMode::RowSort);
                assert_eq!(expected_lines, &vec!["1".to_owned(), "alpha".to_owned()]);
            }
            other => panic!("expected Query, got {other:?}"),
        }
        match &records[2] {
            SltRecord::StatementError { expected_error, .. } => {
                assert_eq!(expected_error.as_deref(), Some("invalid syntax"));
            }
            other => panic!("expected StatementError, got {other:?}"),
        }
        assert!(matches!(records[3], SltRecord::Halt { .. }));
    }

    #[test]
    fn compares_rows_under_all_sort_modes() {
        let expected = vec![
            vec!["1".to_owned(), "a".to_owned()],
            vec!["2".to_owned(), "b".to_owned()],
        ];
        let reversed = vec![
            vec!["2".to_owned(), "b".to_owned()],
            vec!["1".to_owned(), "a".to_owned()],
        ];
        assert!(!compare_rows(&expected, &reversed, RowSortMode::NoSort).is_pass());
        assert!(compare_rows(&expected, &reversed, RowSortMode::RowSort).is_pass());
        assert!(compare_rows(&expected, &reversed, RowSortMode::ValueSort).is_pass());
    }
}
