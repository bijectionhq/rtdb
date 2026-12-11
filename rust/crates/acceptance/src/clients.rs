//! Passive client-driver command builders and report parsers for each [`ClientExecutor`] variant
//! (Pass H D4).

use std::path::{Path, PathBuf};

use crate::case::{ClientExecutor, TestOutcome};

/// Endpoints started by [`crate::AcceptanceRun`] and injected into client driver programs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceEndpoints {
    pub pg_host: String,
    pub pg_port: u16,
    pub flight_host: String,
    pub flight_port: u16,
    pub database: String,
    pub username: String,
}

/// Passive command invocation built for one client driver program.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientCommand {
    pub program: String,
    pub args: Vec<String>,
    pub working_dir: PathBuf,
    pub env: Vec<(String, String)>,
}

/// Builds the command line and environment for executing one client driver case under
/// [`crate::AcceptanceRun`]'s process group.
pub fn build_command(
    executor: ClientExecutor,
    repo_root: &Path,
    working_dir: &str,
    entry: &str,
    endpoints: &ServiceEndpoints,
) -> ClientCommand {
    let dir = repo_root.join(working_dir);
    let env = vec![
        ("PG_HOST".to_owned(), endpoints.pg_host.clone()),
        ("PG_PORT".to_owned(), endpoints.pg_port.to_string()),
        ("FLIGHT_SQL_HOST".to_owned(), endpoints.flight_host.clone()),
        ("FLIGHT_SQL_PORT".to_owned(), endpoints.flight_port.to_string()),
        ("PG_DATABASE".to_owned(), endpoints.database.clone()),
        ("PG_USER".to_owned(), endpoints.username.clone()),
    ];

    let (program, args) = match executor {
        ClientExecutor::Node => (
            "yarn".to_owned(),
            vec![
                "mocha".to_owned(),
                "--reporter".to_owned(),
                "tap".to_owned(),
                entry.to_owned(),
            ],
        ),
        ClientExecutor::Python => (
            "poetry".to_owned(),
            vec![
                "run".to_owned(),
                "pytest".to_owned(),
                "-v".to_owned(),
                "--tb=short".to_owned(),
                entry.to_owned(),
            ],
        ),
        ClientExecutor::DotNet => (
            "dotnet".to_owned(),
            vec![
                "test".to_owned(),
                "--no-restore".to_owned(),
                "--verbosity".to_owned(),
                "normal".to_owned(),
                entry.to_owned(),
            ],
        ),
        ClientExecutor::Elixir => (
            "mix".to_owned(),
            vec!["test".to_owned(), "--trace".to_owned(), entry.to_owned()],
        ),
        ClientExecutor::Rust => (
            "cargo".to_owned(),
            vec![
                "test".to_owned(),
                "--locked".to_owned(),
                "--test".to_owned(),
                entry.to_owned(),
            ],
        ),
    };

    ClientCommand {
        program,
        args,
        working_dir: dir,
        env,
    }
}

/// Parses a toolchain's test output into per-test `(name, Pass | Fail(message))` observations.
pub fn parse_report(
    executor: ClientExecutor,
    exit_code: i32,
    stdout: &str,
    stderr: &str,
) -> Vec<(String, TestOutcome)> {
    let mut results = Vec::new();
    match executor {
        ClientExecutor::Node => {
            // TAP lines: "ok 1 <name>" or "not ok 2 <name>"
            for line in stdout.lines() {
                let trimmed = line.trim();
                if let Some(rest) = trimmed.strip_prefix("ok ") {
                    let name = rest.split_once(' ').map_or(rest, |(_, n)| n).trim();
                    results.push((name.to_owned(), TestOutcome::Pass));
                } else if let Some(rest) = trimmed.strip_prefix("not ok ") {
                    let name = rest.split_once(' ').map_or(rest, |(_, n)| n).trim();
                    results.push((
                        name.to_owned(),
                        TestOutcome::Fail(format!("TAP failure: {trimmed}")),
                    ));
                }
            }
        }
        ClientExecutor::Python => {
            // pytest -v lines: "test/test_psycopg.py::test_name PASSED" / "FAILED"
            for line in stdout.lines() {
                let trimmed = line.trim();
                if let Some(name) = trimmed.strip_suffix(" PASSED") {
                    results.push((name.trim().to_owned(), TestOutcome::Pass));
                } else if let Some(name) = trimmed.strip_suffix(" FAILED") {
                    results.push((
                        name.trim().to_owned(),
                        TestOutcome::Fail(format!("pytest failure: {trimmed}")),
                    ));
                }
            }
        }
        ClientExecutor::DotNet => {
            // dotnet test --verbosity normal lines: "Passed <name>" / "Failed <name>"
            for line in stdout.lines() {
                let trimmed = line.trim();
                if let Some(name) = trimmed.strip_prefix("Passed ") {
                    results.push((name.trim().to_owned(), TestOutcome::Pass));
                } else if let Some(name) = trimmed.strip_prefix("Failed ") {
                    results.push((
                        name.trim().to_owned(),
                        TestOutcome::Fail(format!("dotnet test failure: {trimmed}")),
                    ));
                }
            }
        }
        ClientExecutor::Elixir => {
            // mix test --trace lines: "* test <name> (1.2ms) [L#12]" or "1) test <name>"
            for line in stdout.lines() {
                let trimmed = line.trim();
                if let Some(rest) = trimmed.strip_prefix("* test ") {
                    let name = rest.split(" (").next().unwrap_or(rest).trim();
                    results.push((name.to_owned(), TestOutcome::Pass));
                } else if let Some(pos) = trimmed.find(") test ") {
                    let name = trimmed[pos + 7..].trim();
                    results.push((
                        name.to_owned(),
                        TestOutcome::Fail(format!("ExUnit failure: {trimmed}")),
                    ));
                }
            }
        }
        ClientExecutor::Rust => {
            // cargo test lines: "test <name> ... ok" / "test <name> ... FAILED"
            for line in stdout.lines() {
                let trimmed = line.trim();
                if let Some(rest) = trimmed.strip_prefix("test ") {
                    if let Some(name) = rest.strip_suffix(" ... ok") {
                        results.push((name.to_owned(), TestOutcome::Pass));
                    } else if let Some(name) = rest.strip_suffix(" ... FAILED") {
                        results.push((
                            name.to_owned(),
                            TestOutcome::Fail(format!("cargo test failure: {trimmed}")),
                        ));
                    }
                }
            }
        }
    }

    if results.is_empty() {
        if exit_code == 0 {
            results.push((format!("{executor}"), TestOutcome::Pass));
        } else {
            let detail = if stderr.trim().is_empty() {
                stdout.trim()
            } else {
                stderr.trim()
            };
            results.push((
                format!("{executor}"),
                TestOutcome::Fail(format!("exit status {exit_code}: {detail}")),
            ));
        }
    }

    results
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoints() -> ServiceEndpoints {
        ServiceEndpoints {
            pg_host: "127.0.0.1".to_owned(),
            pg_port: 15432,
            flight_host: "127.0.0.1".to_owned(),
            flight_port: 13000,
            database: "rtdb".to_owned(),
            username: "rtdb".to_owned(),
        }
    }

    #[test]
    fn builds_commands_for_every_client_executor_variant() {
        let root = Path::new("/repo");
        let ep = endpoints();

        let node = build_command(ClientExecutor::Node, root, "lang/js", "test/test.js", &ep);
        assert_eq!(node.program, "yarn");
        assert!(node.args.contains(&"tap".to_owned()));
        assert!(node.env.contains(&("PG_PORT".to_owned(), "15432".to_owned())));

        let py = build_command(ClientExecutor::Python, root, "lang/python", "test/test_psycopg.py", &ep);
        assert_eq!(py.program, "poetry");
        assert!(py.args.contains(&"pytest".to_owned()));

        let dn = build_command(ClientExecutor::DotNet, root, "lang/dotnet", "RtdbDriverFixtures.csproj", &ep);
        assert_eq!(dn.program, "dotnet");

        let ex = build_command(ClientExecutor::Elixir, root, "lang/elixir", "test/postgrex_test.exs", &ep);
        assert_eq!(ex.program, "mix");

        let rs = build_command(ClientExecutor::Rust, root, "lang/rust", "integration_test", &ep);
        assert_eq!(rs.program, "cargo");
        assert!(rs.args.contains(&"--locked".to_owned()));
    }

    #[test]
    fn parses_reports_for_every_toolchain() {
        let tap = parse_report(
            ClientExecutor::Node,
            1,
            "1..2\nok 1 connects to RTDB\nnot ok 2 transit round-trip\n",
            "",
        );
        assert_eq!(tap.len(), 2);
        assert!(tap[0].1.is_pass());
        assert!(!tap[1].1.is_pass());

        let py = parse_report(
            ClientExecutor::Python,
            0,
            "test/test_psycopg.py::test_insert PASSED\n",
            "",
        );
        assert_eq!(py, vec![("test/test_psycopg.py::test_insert".to_owned(), TestOutcome::Pass)]);

        let dn = parse_report(
            ClientExecutor::DotNet,
            0,
            "  Passed EfCoreLinqQuery [12 ms]\n",
            "",
        );
        assert_eq!(dn[0].1, TestOutcome::Pass);

        let ex = parse_report(
            ClientExecutor::Elixir,
            0,
            "  * test inserts and queries (4.1ms) [L#10]\n",
            "",
        );
        assert_eq!(ex[0].0, "inserts and queries");
        assert_eq!(ex[0].1, TestOutcome::Pass);

        let rs = parse_report(
            ClientExecutor::Rust,
            101,
            "test insert_row ... ok\ntest flight_query ... FAILED\n",
            "",
        );
        assert_eq!(rs.len(), 2);
        assert!(rs[0].1.is_pass());
        assert!(!rs[1].1.is_pass());
    }
}
