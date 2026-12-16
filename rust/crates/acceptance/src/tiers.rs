//! Passive case catalogs across the RTDB acceptance tiers (Pass H §3.5, D4, D45, X11).

use std::path::Path;

use crate::case::{AcceptanceCase, CaseInput, ClientExecutor, RecoveryScenario, ServedInput};

/// Discovers RTDB-owned `.test` scripts under `corpus_dir` (`direct-sql/` and `sqlite-test/`).
pub fn sql_cases(corpus_dir: &Path) -> Result<Vec<AcceptanceCase>, String> {
    let mut paths = Vec::new();
    collect_test_files(corpus_dir, corpus_dir, &mut paths)?;
    paths.sort();
    Ok(paths
        .into_iter()
        .map(|rel| AcceptanceCase {
            id: format!("sql/{rel}"),
            input: CaseInput::Served(ServedInput::SltScript { relative_path: rel }),
        })
        .collect())
}

fn collect_test_files(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), String> {
    if !dir.exists() {
        return Ok(());
    }
    let entries = std::fs::read_dir(dir)
        .map_err(|e| format!("failed reading corpus directory {}: {e}", dir.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("failed reading corpus entry: {e}"))?;
        let path = entry.path();
        if path.is_dir() {
            collect_test_files(root, &path, out)?;
        } else if path.extension().and_then(|s| s.to_str()) == Some("test") {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| format!("failed computing relative corpus path: {e}"))?
                .to_string_lossy()
                .replace('\\', "/");
            out.push(rel);
        }
    }
    Ok(())
}

/// Kept per-language driver programs under `lang/` (Pass H D4).
pub fn client_driver_cases() -> Vec<AcceptanceCase> {
    let specs: &[(&str, ClientExecutor, &str, &str)] = &[
        ("client/js/wire-contract", ClientExecutor::Node, "lang/js", "test/wire-contract.js"),
        ("client/js/test", ClientExecutor::Node, "lang/js", "test/test.js"),
        ("client/js/docs", ClientExecutor::Node, "lang/js", "test/docs.js"),
        ("client/js/iso-ts-3685", ClientExecutor::Node, "lang/js", "test/iso-ts-3685.js"),
        ("client/python/psycopg", ClientExecutor::Python, "lang/python", "test/test_psycopg.py"),
        ("client/python/copy", ClientExecutor::Python, "lang/python", "test/copy_test.py"),
        (
            "client/python/adbc-flightsql",
            ClientExecutor::Python,
            "lang/python",
            "test/test_adbc_flightsql.py",
        ),
        ("client/dotnet/efcore-and-npgsql", ClientExecutor::DotNet, "lang/dotnet", "RtdbDriverFixtures.csproj"),
        ("client/elixir/postgrex", ClientExecutor::Elixir, "lang/elixir", "test/postgrex_test.exs"),
        ("client/rust/pgwire", ClientExecutor::Rust, "lang/rust", "integration_test"),
        ("client/rust/flight-sql", ClientExecutor::Rust, "lang/rust", "flight_sql_test"),
    ];

    specs
        .iter()
        .map(|(id, executor, working_dir, entry)| AcceptanceCase {
            id: (*id).to_owned(),
            input: CaseInput::Served(ServedInput::ClientProgram {
                executor: *executor,
                working_dir: (*working_dir).to_owned(),
                entry: (*entry).to_owned(),
            }),
        })
        .collect()
}

/// Fixed, hand-authored bitemporal history cases at cuts, erasures, and fork points (Pass H D45).
pub fn bitemporal_history_cases() -> Vec<AcceptanceCase> {
    vec![
        AcceptanceCase {
            id: "history/as-of-system-time-cut".to_owned(),
            input: CaseInput::Served(ServedInput::HistoryScenario {
                statements: vec![
                    "INSERT INTO accounts (_id, balance) VALUES (1, 100)".to_owned(),
                    "UPDATE accounts SET balance = 250 WHERE _id = 1".to_owned(),
                ],
                query: "SELECT historical._id, historical.balance AS historical_balance, latest.balance AS current_balance \
                        FROM accounts FOR SYSTEM_TIME AS OF $1 AS historical \
                        JOIN accounts AS latest ON historical._id = latest._id ORDER BY historical._id"
                    .to_owned(),
                system_time_from: Some("SELECT MIN(_system_from) FROM accounts FOR ALL SYSTEM_TIME".to_owned()),
                expected_rows: vec![vec!["1".to_owned(), "100".to_owned(), "250".to_owned()]],
            }),
        },
        AcceptanceCase {
            id: "history/erasure-removes-all-versions".to_owned(),
            input: CaseInput::Served(ServedInput::HistoryScenario {
                statements: vec![
                    "INSERT INTO sensitive (_id, secret) VALUES (1, 'v1'), (2, 'keep')".to_owned(),
                    "UPDATE sensitive SET secret = 'v2' WHERE _id = 1".to_owned(),
                    "ERASE FROM sensitive WHERE _id = 1".to_owned(),
                ],
                query: "SELECT _id, secret FROM sensitive \
                        FOR ALL VALID_TIME FOR ALL SYSTEM_TIME ORDER BY _id"
                    .to_owned(),
                system_time_from: None,
                expected_rows: vec![vec!["2".to_owned(), "keep".to_owned()]],
            }),
        },
        AcceptanceCase {
            id: "history/valid-time-range-and-fork-cut".to_owned(),
            input: CaseInput::Served(ServedInput::HistoryScenario {
                statements: vec![
                    "INSERT INTO prices (_id, amount, _valid_from, _valid_to) VALUES \
                     (1, 10, TIMESTAMP '2024-01-01T00:00:00Z', TIMESTAMP '2024-06-01T00:00:00Z')"
                        .to_owned(),
                    "INSERT INTO prices (_id, amount, _valid_from) VALUES \
                     (1, 15, TIMESTAMP '2024-06-01T00:00:00Z')"
                        .to_owned(),
                ],
                query: "SELECT _id, amount FROM prices \
                        FOR VALID_TIME AS OF TIMESTAMP '2024-03-01T00:00:00Z'"
                    .to_owned(),
                system_time_from: None,
                expected_rows: vec![vec!["1".to_owned(), "10".to_owned()]],
            }),
        },
    ]
}

/// The `Deployment::Local` document of a single-node local cell over a private state directory
/// ([`RecoveryScenario::STATE`]), whose node serves pgwire on IPv6 loopback.
const LOCAL_NODE_DEPLOYMENT: &str = "\
deployment:
  local:
    directory: {state}/cell
    trust: {state}/trust.pem
    identity: {certificate: {state}/node.pem, privateKey: {state}/node.key}
    keepers: {zones: [use1-az1], quietMs: 1000}
    domain: local
    keys: {directory: {state}/keys}
process:
  node:
    peer: '[::1]:0'
    cache: {state}/cache
    quotaBytes: 1073741824
    maxRecordBytes: 1048576
    local: {pgwire: '[::1]:0', grpc: '[::1]:0'}
";

/// Kill-and-restart recovery cases over `Deployment::Local` documents (Pass H X11).
pub fn recovery_lifecycle_cases() -> Vec<AcceptanceCase> {
    vec![AcceptanceCase {
        id: "recovery/sigkill-local-deployment-preserves-acked-commits".to_owned(),
        input: CaseInput::Recovery(RecoveryScenario {
            deployment_document: LOCAL_NODE_DEPLOYMENT.to_owned(),
            pre_kill_writes: vec![
                "INSERT INTO ledger (_id, amount) VALUES (1, 100)".to_owned(),
                "INSERT INTO ledger (_id, amount) VALUES (2, 200)".to_owned(),
            ],
            post_restart_query: "SELECT _id, amount FROM ledger ORDER BY _id".to_owned(),
            expected_rows: vec![
                vec!["1".to_owned(), "100".to_owned()],
                vec!["2".to_owned(), "200".to_owned()],
            ],
        }),
    }]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalogs_cover_client_drivers_history_and_recovery() {
        let clients = client_driver_cases();
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::Served(ServedInput::ClientProgram {
                executor: ClientExecutor::Node,
                ..
            })
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::Served(ServedInput::ClientProgram {
                executor: ClientExecutor::Python,
                ..
            })
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::Served(ServedInput::ClientProgram {
                executor: ClientExecutor::DotNet,
                ..
            })
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::Served(ServedInput::ClientProgram {
                executor: ClientExecutor::Elixir,
                ..
            })
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::Served(ServedInput::ClientProgram {
                executor: ClientExecutor::Rust,
                ..
            })
        )));

        assert_eq!(bitemporal_history_cases().len(), 3);
        assert_eq!(recovery_lifecycle_cases().len(), 1);

    }

    #[test]
    fn discovers_imported_slt_corpus_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sub = dir.path().join("direct-sql");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("dml.test"), "statement ok\nSELECT 1\n").unwrap();
        std::fs::write(dir.path().join("PROVENANCE.txt"), "inert\n").unwrap();

        let cases = sql_cases(dir.path()).expect("discover corpus");
        assert_eq!(cases.len(), 1);
        assert_eq!(cases[0].id, "sql/direct-sql/dml.test");
    }
}
