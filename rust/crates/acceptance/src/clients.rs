//! Passive client-driver command builders and report parsers for each [`ClientExecutor`] variant
//! (Pass H D4).

use std::path::{Path, PathBuf};

use crate::case::{ClientExecutor, TestOutcome};

/// One network listener of the RTDB service under test.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Endpoint {
    pub host: String,
    pub port: u16,
}

/// Endpoints of the RTDB service a case runs against, injected into client driver programs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceEndpoints {
    pub pgwire: Endpoint,
    pub pgwire_tls: Option<PgwireTls>,
    /// Only a local deployment or fixture can serve plaintext gRPC on a separate loopback socket.
    pub local_grpc: Option<std::net::SocketAddr>,
    pub database: String,
    pub username: String,
}

/// Trust and credentials scoped to one private pgwire fixture.
#[derive(Clone, PartialEq, Eq, serde::Deserialize)]
pub struct PgwireTls {
    pub(crate) certificate: Vec<u8>,
    pub(crate) password: String,
    #[serde(default)]
    pub(crate) server_name: Option<String>,
}

impl std::fmt::Debug for PgwireTls {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("PgwireTls").finish_non_exhaustive()
    }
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
    let mut env = vec![
        ("PG_HOST".to_owned(), endpoints.pgwire.host.clone()),
        ("PG_PORT".to_owned(), endpoints.pgwire.port.to_string()),
        ("PG_DATABASE".to_owned(), endpoints.database.clone()),
        ("PG_USER".to_owned(), endpoints.username.clone()),
    ];
    if let Some(address) = endpoints.local_grpc {
        env.push(("RTDB_LOCAL_GRPC".to_owned(), address.to_string()));
    }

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

/// Runs the selected driver case over the service's wire endpoints, in its own process group.
///
/// The caller bounds the run: dropping the returned future kills the driver's whole process group.
pub async fn run_client(command: ClientCommand, executor: ClientExecutor) -> TestOutcome {
    let mut child = tokio::process::Command::new(&command.program);
    child
        .args(&command.args)
        .current_dir(&command.working_dir)
        .env_remove("RTDB_LOCAL_GRPC")
        .envs(command.env)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .process_group(0)
        .kill_on_drop(true);
    let child = match child.spawn() {
        Ok(child) => child,
        Err(error) => return TestOutcome::Fail(format!("{}: {error}", command.program)),
    };
    let _group = child.id().and_then(|id| i32::try_from(id).ok()).and_then(rustix::process::Pid::from_raw).map(DriverGroup);
    let output = match child.wait_with_output().await {
        Ok(output) => output,
        Err(error) => return TestOutcome::Fail(format!("{}: {error}", command.program)),
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let status = output.status.code().unwrap_or(-1);
    let report = parse_report(executor, status, &stdout, &stderr);
    if let Some((name, TestOutcome::Fail(error))) = report.into_iter().find(|(_, result)| !result.is_pass()) {
        return TestOutcome::Fail(format!("{name}: {error}"));
    }
    TestOutcome::Pass
}

/// A driver program's process group, killed when the run of the driver ends or is abandoned.
struct DriverGroup(rustix::process::Pid);

impl Drop for DriverGroup {
    fn drop(&mut self) {
        let _ = rustix::process::kill_process_group(self.0, rustix::process::Signal::KILL);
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
                    if rest.to_ascii_lowercase().contains("# skip") { continue; }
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
                if let Some(name) = trimmed.split_once(" PASSED").map(|(name, _)| name) {
                    results.push((name.trim().to_owned(), TestOutcome::Pass));
                } else if let Some(name) = trimmed.split_once(" FAILED").map(|(name, _)| name) {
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

    if exit_code != 0 && results.iter().all(|(_, outcome)| outcome.is_pass()) {
        let detail = if stderr.trim().is_empty() { stdout.trim() } else { stderr.trim() };
        results.push((format!("{executor}"), TestOutcome::Fail(format!("exit status {exit_code}: {detail}"))));
    } else if exit_code == 0 && results.is_empty() {
        results.push((format!("{executor}"), TestOutcome::Fail("No completed driver assertions".to_owned())));
    }

    results
}

#[cfg(test)]
mod tests {
    use super::*;

    fn endpoints() -> ServiceEndpoints {
        ServiceEndpoints {
            pgwire: Endpoint { host: "127.0.0.1".to_owned(), port: 15432 },
            pgwire_tls: None,
            local_grpc: Some("[::1]:13000".parse().unwrap()),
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
        assert!(node.env.contains(&("RTDB_LOCAL_GRPC".to_owned(), "[::1]:13000".to_owned())));
        let edge = ServiceEndpoints {
            pgwire: Endpoint { host: "pool-a.cell.test".to_owned(), port: 5432 }, local_grpc: None, ..ep.clone()
        };
        let flight = build_command(ClientExecutor::Rust, root, "lang/rust", "flight_sql_test", &edge);
        assert!(flight.env.contains(&("PG_HOST".to_owned(), "pool-a.cell.test".to_owned())));
        assert!(flight.env.contains(&("PG_PORT".to_owned(), "5432".to_owned())));
        assert!(!flight.env.iter().any(|(name, _)| name == "RTDB_LOCAL_GRPC"));

        let py = build_command(ClientExecutor::Python, root, "lang/python", "test/test_psycopg.py", &ep);
        assert_eq!(py.program, "poetry");
        assert!(py.args.contains(&"pytest".to_owned()));

        let dn = build_command(ClientExecutor::DotNet, root, "lang/dotnet", "RtdbDriverFixtures.csproj", &ep);
        assert_eq!(dn.program, "dotnet");

        let ex = build_command(ClientExecutor::Elixir, root, "lang/elixir", "test/postgrex_test.exs", &ep);
        assert_eq!(ex.program, "mix");

        let rs = build_command(ClientExecutor::Rust, root, "lang/rust", "integration_test", &ep);
        assert_eq!(rs.program, "cargo");
        assert_eq!(rs.args, ["test", "--test", "integration_test"]);
    }

    #[test]
    fn a_successful_exit_requires_a_completed_assertion() {
        let skipped = parse_report(ClientExecutor::Node, 0, "ok 1 pending # SKIP\n", "");
        assert!(!skipped[0].1.is_pass());
        let failed_exit = parse_report(ClientExecutor::Node, 2, "ok 1 assertion\n", "runner failed");
        assert!(failed_exit.iter().any(|(_, outcome)| !outcome.is_pass()));
    }

    #[test]
    fn parses_reports_for_every_toolchain() {
        let tap = parse_report(
            ClientExecutor::Node,
            1,
            "1..2\nok 1 connects to RTDB\nnot ok 2 JSON round-trip\n",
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
