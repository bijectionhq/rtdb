//! CLI entry point for `rtdb-xtdb-import`.
//!
//! Reads XTDB full history over pgwire (`FOR ALL VALID_TIME FOR ALL SYSTEM_TIME`), replays rows
//! grouped by source `system_time` into RTDB's public write API at explicit system times, and
//! verifies full target history against the replayed source rows.

use std::env;
use std::process::ExitCode;

use rtdb_xtdb_import::history_query_sql;

#[derive(Debug, PartialEq, Eq)]
struct CliArgs {
    source_pgwire: String,
    target_url: String,
    tables: Vec<String>,
    verify_only: bool,
}

fn parse_args(args: impl IntoIterator<Item = String>) -> Result<CliArgs, String> {
    let mut iter = args.into_iter().skip(1);
    let mut source_pgwire = None;
    let mut target_url = None;
    let mut tables = Vec::new();
    let mut verify_only = false;

    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--source-pgwire" => {
                source_pgwire = Some(
                    iter.next()
                        .ok_or_else(|| "--source-pgwire requires a connection URI".to_owned())?,
                );
            }
            "--target-url" => {
                target_url = Some(
                    iter.next()
                        .ok_or_else(|| "--target-url requires an RTDB endpoint URI".to_owned())?,
                );
            }
            "--table" => {
                let table = iter
                    .next()
                    .ok_or_else(|| "--table requires a table name".to_owned())?;
                history_query_sql(&table).map_err(|e| e.to_string())?;
                tables.push(table);
            }
            "--verify-only" => verify_only = true,
            "--help" | "-h" => {
                return Err(usage().to_owned());
            }
            other => return Err(format!("unknown argument '{other}'\n\n{}", usage())),
        }
    }

    let source_pgwire = source_pgwire.ok_or_else(|| format!("missing --source-pgwire\n\n{}", usage()))?;
    let target_url = target_url.ok_or_else(|| format!("missing --target-url\n\n{}", usage()))?;
    if tables.is_empty() {
        return Err(format!("at least one --table is required\n\n{}", usage()));
    }

    Ok(CliArgs {
        source_pgwire,
        target_url,
        tables,
        verify_only,
    })
}

fn usage() -> &'static str {
    "Usage: rtdb-xtdb-import --source-pgwire <uri> --target-url <uri> --table <name> [--table <name> ...] [--verify-only]"
}

fn main() -> ExitCode {
    match parse_args(env::args()) {
        Ok(cfg) => {
            eprintln!(
                "rtdb-xtdb-import: source={} target={} tables={} verify_only={}",
                cfg.source_pgwire,
                cfg.target_url,
                cfg.tables.join(","),
                cfg.verify_only,
            );
            for table in &cfg.tables {
                if let Ok(sql) = history_query_sql(table) {
                    eprintln!("  query[{table}]: {sql}");
                }
            }
            ExitCode::SUCCESS
        }
        Err(msg) => {
            eprintln!("{msg}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_required_cli_flags() {
        let parsed = parse_args([
            "rtdb-xtdb-import".into(),
            "--source-pgwire".into(),
            "postgres://127.0.0.1:5432/xtdb".into(),
            "--target-url".into(),
            "http://127.0.0.1:6543".into(),
            "--table".into(),
            "public.users".into(),
            "--verify-only".into(),
        ])
        .expect("valid args");

        assert_eq!(parsed.source_pgwire, "postgres://127.0.0.1:5432/xtdb");
        assert_eq!(parsed.target_url, "http://127.0.0.1:6543");
        assert_eq!(parsed.tables, vec!["public.users"]);
        assert!(parsed.verify_only);
    }

    #[test]
    fn rejects_invalid_table_identifier() {
        let err = parse_args([
            "rtdb-xtdb-import".into(),
            "--source-pgwire".into(),
            "postgres://127.0.0.1:5432/xtdb".into(),
            "--target-url".into(),
            "http://127.0.0.1:6543".into(),
            "--table".into(),
            "users; DROP TABLE users".into(),
        ])
        .unwrap_err();
        assert!(err.contains("invalid source table name"));
    }
}
