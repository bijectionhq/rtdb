//! Passive case catalogs across all five RTDB acceptance tiers (Pass H §3.5, D4, D45, D48, X11).

use std::path::Path;

use crate::case::{
    AcceptanceCase, AcceptanceTier, CaseInput, ClientExecutor, ExpectedObservation,
    IngestMappingSpec, IngestSource, MissingFieldPolicy, ValidFromSource,
};

/// Discovers RTDB-owned `.test` scripts under `corpus_dir` (`direct-sql/` and `sqlite-test/`).
pub fn sql_xtql_cases(corpus_dir: &Path) -> Result<Vec<AcceptanceCase>, String> {
    let mut paths = Vec::new();
    collect_test_files(corpus_dir, corpus_dir, &mut paths)?;
    paths.sort();
    Ok(paths
        .into_iter()
        .map(|rel| AcceptanceCase {
            id: format!("sql-xtql/{rel}"),
            tier: AcceptanceTier::SqlXtql,
            input: CaseInput::SltScript { relative_path: rel },
            expected: ExpectedObservation::SltAllPass,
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
        ("client/js/copy", ClientExecutor::Node, "lang/js", "test/copy_test.js"),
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
            tier: AcceptanceTier::ClientDrivers,
            input: CaseInput::ClientProgram {
                executor: *executor,
                working_dir: (*working_dir).to_owned(),
                entry: (*entry).to_owned(),
            },
            expected: ExpectedObservation::ClientReportAllPass,
        })
        .collect()
}

/// Fixed, hand-authored bitemporal history cases at cuts, erasures, and fork points (Pass H D45).
pub fn bitemporal_history_cases() -> Vec<AcceptanceCase> {
    vec![
        AcceptanceCase {
            id: "history/as-of-system-time-cut".to_owned(),
            tier: AcceptanceTier::BitemporalHistory,
            input: CaseInput::HistoryScenario {
                statements: vec![
                    "BEGIN READ WRITE WITH (SYSTEM_TIME = TIMESTAMP '2024-01-01T00:00:00Z'); \
                     INSERT INTO accounts (_id, balance) VALUES (1, 100); COMMIT;"
                        .to_owned(),
                    "BEGIN READ WRITE WITH (SYSTEM_TIME = TIMESTAMP '2024-01-02T00:00:00Z'); \
                     UPDATE accounts SET balance = 250 WHERE _id = 1; COMMIT;"
                        .to_owned(),
                ],
                query: "SELECT _id, balance FROM accounts \
                        FOR SYSTEM_TIME AS OF TIMESTAMP '2024-01-01T12:00:00Z' \
                        ORDER BY _id"
                    .to_owned(),
            },
            expected: ExpectedObservation::QueryRows(vec![vec!["1".to_owned(), "100".to_owned()]]),
        },
        AcceptanceCase {
            id: "history/erasure-removes-all-versions".to_owned(),
            tier: AcceptanceTier::BitemporalHistory,
            input: CaseInput::HistoryScenario {
                statements: vec![
                    "INSERT INTO sensitive (_id, secret) VALUES (1, 'v1'), (2, 'keep')".to_owned(),
                    "UPDATE sensitive SET secret = 'v2' WHERE _id = 1".to_owned(),
                    "ERASE FROM sensitive WHERE _id = 1".to_owned(),
                ],
                query: "SELECT _id, secret FROM sensitive \
                        FOR ALL VALID_TIME FOR ALL SYSTEM_TIME ORDER BY _id"
                    .to_owned(),
            },
            expected: ExpectedObservation::QueryRows(vec![vec!["2".to_owned(), "keep".to_owned()]]),
        },
        AcceptanceCase {
            id: "history/valid-time-range-and-fork-cut".to_owned(),
            tier: AcceptanceTier::BitemporalHistory,
            input: CaseInput::HistoryScenario {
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
            },
            expected: ExpectedObservation::QueryRows(vec![vec!["1".to_owned(), "10".to_owned()]]),
        },
    ]
}

/// Kill-and-restart recovery cases over `Deployment::Local` documents (Pass H X11).
pub fn recovery_lifecycle_cases() -> Vec<AcceptanceCase> {
    vec![AcceptanceCase {
        id: "recovery/sigkill-local-deployment-preserves-acked-commits".to_owned(),
        tier: AcceptanceTier::RecoveryLifecycle,
        input: CaseInput::RecoveryScenario {
            deployment_document: "deployment: !Local\n  storage_dir: data/storage\n  log_dir: data/log\n".to_owned(),
            pre_kill_writes: vec![
                "INSERT INTO ledger (_id, amount) VALUES (1, 100)".to_owned(),
                "INSERT INTO ledger (_id, amount) VALUES (2, 200)".to_owned(),
            ],
            post_restart_query: "SELECT _id, amount FROM ledger ORDER BY _id".to_owned(),
        },
        expected: ExpectedObservation::QueryRows(vec![
            vec!["1".to_owned(), "100".to_owned()],
            vec!["2".to_owned(), "200".to_owned()],
        ]),
    }]
}

/// Kafka and PostgreSQL ingest fixture cases exercising `IngestMapping` defaults, non-defaults,
/// tombstones, record-timestamp valid-from, and `Field` time-source refusals (Pass H D40, D48).
pub fn ingest_cases() -> Vec<AcceptanceCase> {
    vec![
        AcceptanceCase {
            id: "ingest/kafka/default-source-time-and-tombstone-delete".to_owned(),
            tier: AcceptanceTier::Ingest,
            input: CaseInput::IngestScenario {
                source: IngestSource::Kafka,
                mapping: IngestMappingSpec::default(),
                records: vec![
                    r#"{"ts":"2024-05-01T00:00:00Z","key":"u1","value":{"_id":"u1","name":"Alice"}}"#.to_owned(),
                    r#"{"ts":"2024-05-01T00:01:00Z","key":"u2","value":{"_id":"u2","name":"Bob"}}"#.to_owned(),
                    r#"{"ts":"2024-05-01T00:02:00Z","key":"u1","value":null}"#.to_owned(),
                ],
                query: "SELECT _id, name, _valid_from FROM topic_events ORDER BY _id".to_owned(),
            },
            expected: ExpectedObservation::QueryRows(vec![vec![
                "u2".to_owned(),
                "Bob".to_owned(),
                "2024-05-01T00:01:00Z".to_owned(),
            ]]),
        },
        AcceptanceCase {
            id: "ingest/kafka/non-default-fixed-table-field-id-and-valid-window".to_owned(),
            tier: AcceptanceTier::Ingest,
            input: CaseInput::IngestScenario {
                source: IngestSource::Kafka,
                mapping: IngestMappingSpec {
                    fixed_table: Some("orders_mapped".to_owned()),
                    id_field: Some("order_id".to_owned()),
                    valid_from: ValidFromSource::Field {
                        name: "effective_at".to_owned(),
                        when_absent: MissingFieldPolicy::Refuse,
                    },
                    valid_to_field: Some("expires_at".to_owned()),
                    tombstone_delete: true,
                },
                records: vec![
                    r#"{"ts":"2024-05-01T00:00:00Z","key":"k1","value":{"order_id":"ord-1","total":42,"effective_at":"2024-05-02T00:00:00Z","expires_at":"2024-06-02T00:00:00Z"}}"#.to_owned(),
                ],
                query: "SELECT _id, total, _valid_from, _valid_to FROM orders_mapped ORDER BY _id"
                    .to_owned(),
            },
            expected: ExpectedObservation::QueryRows(vec![vec![
                "ord-1".to_owned(),
                "42".to_owned(),
                "2024-05-02T00:00:00Z".to_owned(),
                "2024-06-02T00:00:00Z".to_owned(),
            ]]),
        },
        AcceptanceCase {
            id: "ingest/kafka/field-valid-from-refuses-when-absent".to_owned(),
            tier: AcceptanceTier::Ingest,
            input: CaseInput::IngestScenario {
                source: IngestSource::Kafka,
                mapping: IngestMappingSpec {
                    fixed_table: Some("strict_events".to_owned()),
                    id_field: Some("event_id".to_owned()),
                    valid_from: ValidFromSource::Field {
                        name: "effective_at".to_owned(),
                        when_absent: MissingFieldPolicy::Refuse,
                    },
                    valid_to_field: None,
                    tombstone_delete: true,
                },
                records: vec![
                    r#"{"ts":"2024-05-01T00:00:00Z","key":"e1","value":{"event_id":"e1","body":"missing valid-from"}}"#.to_owned(),
                ],
                query: "SELECT _id FROM strict_events".to_owned(),
            },
            expected: ExpectedObservation::RefusalCode("rtdb.source/missing-valid-from".to_owned()),
        },
        AcceptanceCase {
            id: "ingest/postgres/default-cdc-and-delete".to_owned(),
            tier: AcceptanceTier::Ingest,
            input: CaseInput::IngestScenario {
                source: IngestSource::Postgres,
                mapping: IngestMappingSpec::default(),
                records: vec![
                    "INSERT INTO pg_users (id, email) VALUES (1, 'a@example.com'), (2, 'b@example.com')".to_owned(),
                    "DELETE FROM pg_users WHERE id = 1".to_owned(),
                ],
                query: "SELECT _id, email FROM pg_users ORDER BY _id".to_owned(),
            },
            expected: ExpectedObservation::QueryRows(vec![vec![
                "2".to_owned(),
                "b@example.com".to_owned(),
            ]]),
        },
        AcceptanceCase {
            id: "ingest/postgres/non-default-fixed-table-field-id-and-field-valid-from".to_owned(),
            tier: AcceptanceTier::Ingest,
            input: CaseInput::IngestScenario {
                source: IngestSource::Postgres,
                mapping: IngestMappingSpec {
                    fixed_table: Some("pg_mapped".to_owned()),
                    id_field: Some("external_id".to_owned()),
                    valid_from: ValidFromSource::Field {
                        name: "effective_at".to_owned(),
                        when_absent: MissingFieldPolicy::Refuse,
                    },
                    valid_to_field: None,
                    tombstone_delete: true,
                },
                records: vec![
                    "INSERT INTO raw_rows (external_id, amount, effective_at) VALUES ('p-1', 99, '2024-07-01T00:00:00Z')".to_owned(),
                ],
                query: "SELECT _id, amount, _valid_from FROM pg_mapped ORDER BY _id".to_owned(),
            },
            expected: ExpectedObservation::QueryRows(vec![vec![
                "p-1".to_owned(),
                "99".to_owned(),
                "2024-07-01T00:00:00Z".to_owned(),
            ]]),
        },
        AcceptanceCase {
            id: "ingest/postgres/field-valid-from-refuses-when-absent".to_owned(),
            tier: AcceptanceTier::Ingest,
            input: CaseInput::IngestScenario {
                source: IngestSource::Postgres,
                mapping: IngestMappingSpec {
                    fixed_table: Some("pg_strict".to_owned()),
                    id_field: Some("external_id".to_owned()),
                    valid_from: ValidFromSource::Field {
                        name: "effective_at".to_owned(),
                        when_absent: MissingFieldPolicy::Refuse,
                    },
                    valid_to_field: None,
                    tombstone_delete: true,
                },
                records: vec![
                    "INSERT INTO raw_strict (external_id, effective_at) VALUES ('p-2', NULL)".to_owned(),
                ],
                query: "SELECT _id FROM pg_strict".to_owned(),
            },
            expected: ExpectedObservation::RefusalCode("rtdb.source/missing-valid-from".to_owned()),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalogs_cover_all_five_tiers_and_d48_ingest_requirements() {
        let clients = client_driver_cases();
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::ClientProgram {
                executor: ClientExecutor::Node,
                ..
            }
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::ClientProgram {
                executor: ClientExecutor::Python,
                ..
            }
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::ClientProgram {
                executor: ClientExecutor::DotNet,
                ..
            }
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::ClientProgram {
                executor: ClientExecutor::Elixir,
                ..
            }
        )));
        assert!(clients.iter().any(|c| matches!(
            c.input,
            CaseInput::ClientProgram {
                executor: ClientExecutor::Rust,
                ..
            }
        )));

        assert_eq!(bitemporal_history_cases().len(), 3);
        assert_eq!(recovery_lifecycle_cases().len(), 1);

        let ingest = ingest_cases();
        let kafka_refusals = ingest
            .iter()
            .filter(|c| {
                matches!(
                    (&c.input, &c.expected),
                    (
                        CaseInput::IngestScenario {
                            source: IngestSource::Kafka,
                            ..
                        },
                        ExpectedObservation::RefusalCode(_)
                    )
                )
            })
            .count();
        let pg_refusals = ingest
            .iter()
            .filter(|c| {
                matches!(
                    (&c.input, &c.expected),
                    (
                        CaseInput::IngestScenario {
                            source: IngestSource::Postgres,
                            ..
                        },
                        ExpectedObservation::RefusalCode(_)
                    )
                )
            })
            .count();
        assert_eq!(kafka_refusals, 1);
        assert_eq!(pg_refusals, 1);
    }

    #[test]
    fn discovers_imported_slt_corpus_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let sub = dir.path().join("direct-sql");
        std::fs::create_dir_all(&sub).unwrap();
        std::fs::write(sub.join("dml.test"), "statement ok\nSELECT 1\n").unwrap();
        std::fs::write(dir.path().join("PROVENANCE.txt"), "inert\n").unwrap();

        let cases = sql_xtql_cases(dir.path()).expect("discover corpus");
        assert_eq!(cases.len(), 1);
        assert_eq!(cases[0].id, "sql-xtql/direct-sql/dml.test");
    }
}
