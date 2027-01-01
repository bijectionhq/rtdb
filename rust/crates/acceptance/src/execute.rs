//! Passive [`BlackBoxExecutor`]: the [`CaseExecutor`] that drives every acceptance tier against RTDB over the wire.
//!
//! - SQL/XTQL: at least one statement or query must apply, and every applicable record must pass on one pgwire session.
//! - Client drivers: the case's toolchain runs the driver program against the service's endpoints.
//! - Bitemporal history: the scenario's statements apply in order and its query must return the expected rows.
//! - Recovery: `rtdb run` serves a `Deployment::Local` document, takes the acknowledged writes, is killed with
//!   `SIGKILL`, restarts over the same state, and must still return every acknowledged row.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;

use crate::case::{RecoveryDeployment, RecoveryScenario, ServedInput, TestOutcome};
use crate::clients::{ServiceEndpoints, build_command, run_client};
use crate::pgwire::{BOOL_OID, PgSession, QueryError, ResultSet};
use crate::recovery_fixture::RecoveryFixture;
use crate::runner::CaseExecutor;
use crate::service::{Launch, ReadyProtocol, ServiceProcess, killed_by_sigkill};
use crate::slt::{QueryExpectation, SltRecord, check_query, parse_slt, render_rows, sorted_values, values_digest};

/// How many failing records an SLT case outcome quotes.
const QUOTED_FAILURES: usize = 3;

/// Passive executor of every acceptance tier against RTDB, black-box.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlackBoxExecutor {
    /// The directory SLT script paths are relative to.
    pub corpus_dir: PathBuf,
    /// The repository root client driver working directories are relative to.
    pub repo_root: PathBuf,
    /// The `rtdb` binary recovery cases launch over their `Deployment::Local` documents.
    pub rtdb_binary: PathBuf,
    /// The matching Logkeeper binary that serves throughout the recovery case.
    pub logkeeper_binary: PathBuf,
    /// How long a launched `rtdb` process may take to serve.
    pub ready_timeout: Duration,
}

#[async_trait]
impl CaseExecutor for BlackBoxExecutor {
    async fn execute_served(&self, input: &ServedInput, endpoints: &ServiceEndpoints) -> TestOutcome {
        match input {
            ServedInput::SltScript { relative_path } => {
                let path = self.corpus_dir.join(relative_path);
                match tokio::fs::read_to_string(&path).await {
                    Ok(script) => run_slt_script(&script, endpoints).await,
                    Err(error) => TestOutcome::Fail(format!("read {}: {error}", path.display())),
                }
            }
            ServedInput::ClientProgram { executor, working_dir, entry } => {
                run_client(build_command(*executor, &self.repo_root, working_dir, entry, endpoints), *executor).await
            }
            ServedInput::HistoryScenario { statements, query, system_time_from, expected_rows } => {
                run_history_at(statements, query, system_time_from.as_deref(), expected_rows, endpoints).await
            }
        }
    }

    async fn execute_recovery(&self, scenario: &RecoveryScenario) -> TestOutcome {
        match self.run_recovery(scenario).await {
            Ok(outcome) => outcome,
            Err(error) => TestOutcome::Fail(error),
        }
    }
}

impl BlackBoxExecutor {
    async fn run_recovery(&self, scenario: &RecoveryScenario) -> Result<TestOutcome, String> {
        let case_dir = tempfile::Builder::new()
            .prefix("rtdb-recovery-")
            .tempdir()
            .map_err(|error| format!("create the recovery directory: {error}"))?;
        let state = case_dir.path().join("state");
        let harness = case_dir.path().join("harness");
        for directory in [&state, &harness] {
            std::fs::create_dir(directory).map_err(|error| format!("create {}: {error}", directory.display()))?;
        }
        let (fixture, configs) = match &scenario.deployment {
            RecoveryDeployment::LocalCell => {
                let fixture = RecoveryFixture::provision(
                    &state, &self.rtdb_binary, &self.logkeeper_binary, self.ready_timeout,
                )
                .await?;
                let configs = fixture.configs.clone();
                (Some(fixture), configs)
            }
            RecoveryDeployment::Template(document) => {
                let config = harness.join("deployment.yaml");
                std::fs::write(&config, RecoveryScenario::render_template(document, &state))
                    .map_err(|error| format!("write {}: {error}", config.display()))?;
                (None, [config.clone(), config])
            }
        };
        let launch = |config| Launch {
            binary: self.rtdb_binary.clone(),
            protocol: ReadyProtocol::LocalProcess {
                config,
                database: fixture.as_ref().map(|fixture| fixture.id.simple().to_string()),
                tls: fixture.as_ref().map(|fixture| fixture.tls.clone()),
            },
            ready_timeout: self.ready_timeout,
        };
        let [first_config, second_config] = configs;

        let first = ServiceProcess::launch(&launch(first_config), &harness, 1).await?;
        if let Some(fixture) = &fixture {
            fixture.open_writer(first.endpoints(), self.ready_timeout).await
                .map_err(|error| format!("{error}{}", first.log_tail()))?;
        }
        let mut session = PgSession::connect(first.endpoints())
            .await
            .map_err(|error| format!("connect before the kill: {error}{}", first.log_tail()))?;
        for write in &scenario.pre_kill_writes {
            session
                .simple_query(write)
                .await
                .map_err(|error| format!("write '{write}' was not acknowledged: {error}"))?;
        }
        session.close().await;
        let status = first.kill().await;
        if !killed_by_sigkill(&status) {
            return Ok(TestOutcome::Fail(format!("rtdb exited with {status} before SIGKILL reached it")));
        }

        let second = ServiceProcess::launch(&launch(second_config), &harness, 2).await?;
        if let Some(fixture) = &fixture {
            fixture.open_writer(second.endpoints(), self.ready_timeout).await
                .map_err(|error| format!("{error}{}", second.log_tail()))?;
        }
        let mut session = PgSession::connect(second.endpoints())
            .await
            .map_err(|error| format!("connect after the restart: {error}{}", second.log_tail()))?;
        let observed = session
            .simple_query(&scenario.post_restart_query)
            .await
            .map_err(|error| format!("post-restart query failed: {error}"))?;
        session.close().await;
        Ok(compare_rows(&scenario.expected_rows, &observed))
    }
}

/// Runs every record of an SLT `script` that applies to RTDB on one pgwire session to `endpoints`.
pub async fn run_slt_script(script: &str, endpoints: &ServiceEndpoints) -> TestOutcome {
    let records = match parse_slt(script) {
        Ok(records) => records,
        Err(error) => return TestOutcome::Fail(format!("invalid SLT script: {error}")),
    };
    if matches!(records.as_slice(), [] | [SltRecord::Halt { .. }]) {
        return TestOutcome::Fail("no SLT statements or queries apply to RTDB".into());
    }
    let mut session = match PgSession::connect(endpoints).await {
        Ok(session) => session,
        Err(error) => return TestOutcome::Fail(error.to_string()),
    };
    let mut labels: BTreeMap<String, (usize, String)> = BTreeMap::new();
    let mut commit_times = BTreeMap::new();
    let mut executed = 0usize;
    let mut failures = Vec::new();
    for record in &records {
        let observed = match record {
            SltRecord::Halt { .. } => break,
            SltRecord::StatementOk { sql, commit_time, .. } => match session.simple_query(sql).await {
                Ok(_) => match commit_time {
                    Some(name) => capture_commit_time(&mut session, &mut commit_times, name).await,
                    None => Ok(TestOutcome::Pass),
                },
                Err(error) => Err(error),
            },
            SltRecord::StatementError { sql, expected_error, .. } => match session.simple_query(sql).await {
                Ok(_) => Ok(TestOutcome::Fail("the statement succeeded where an error was expected".to_owned())),
                Err(QueryError::Server { message, .. }) => Ok(match expected_error {
                    Some(pattern) if !message.contains(pattern.as_str()) => {
                        TestOutcome::Fail(format!("expected an error matching '{pattern}', got '{message}'"))
                    }
                    _ => TestOutcome::Pass,
                }),
                Err(error) => Err(error),
            },
            SltRecord::Query { columns, sort, label, sql, expected, .. } => {
                let (sql, expected) = match resolve_slt_query(sql, expected, &commit_times) {
                    Ok(query) => query,
                    Err(error) => {
                        executed += 1;
                        failures.push(format!("line {}: {error}", record.line()));
                        continue;
                    }
                };
                session.simple_query(&sql).await.map(|results| {
                    let rows = render_rows(columns, &final_result(results));
                    match (check_query(columns.len(), *sort, &expected, rows.clone()), label) {
                        (TestOutcome::Pass, Some(label)) => {
                            let values = sorted_values(rows, *sort);
                            let answer = (values.len(), values_digest(&values));
                            let first = labels.entry(label.clone()).or_insert_with(|| answer.clone());
                            if *first == answer {
                                TestOutcome::Pass
                            } else {
                                TestOutcome::Fail(format!(
                                    "label {label} answered {} values hashing to {}, earlier {} values hashing to {}",
                                    answer.0, answer.1, first.0, first.1
                                ))
                            }
                        }
                        (outcome, _) => outcome,
                    }
                })
            }
        };
        executed += 1;
        match observed {
            Ok(TestOutcome::Pass) => {}
            Ok(TestOutcome::Fail(reason)) => failures.push(format!("line {}: {reason}", record.line())),
            Err(QueryError::Server { sqlstate, message }) => {
                failures.push(format!("line {}: {sqlstate}: {message}", record.line()));
            }
            Err(QueryError::Connection(reason)) => {
                failures.push(format!("line {}: connection lost: {reason}", record.line()));
                return slt_outcome(executed, records.len(), &failures);
            }
        }
    }
    session.close().await;
    slt_outcome(executed, records.len(), &failures)
}

async fn capture_commit_time(
    session: &mut PgSession,
    times: &mut BTreeMap<String, String>,
    name: &str,
) -> Result<TestOutcome, QueryError> {
    let result = final_result(session.simple_query("SHOW latest_submitted_tx").await?);
    let [row] = result.rows.as_slice() else {
        return Ok(TestOutcome::Fail("expected one transaction receipt".to_owned()));
    };
    let field = |name| result.columns.iter().position(|column| column.name == name)
        .and_then(|index| row.get(index)).and_then(Option::as_deref);
    match (field("committed"), field("system_time")) {
        (Some("t"), Some(timestamp)) => {
            if times.contains_key(name) {
                return Ok(TestOutcome::Fail(format!("commit time '{name}' is already bound")));
            }
            times.insert(name.to_owned(), timestamp.to_owned());
            Ok(TestOutcome::Pass)
        }
        _ => Ok(TestOutcome::Fail("expected a committed transaction with a system time".to_owned())),
    }
}

fn resolve_slt_query<'a>(
    sql: &'a str,
    expected: &'a QueryExpectation,
    times: &BTreeMap<String, String>,
) -> Result<(Cow<'a, str>, Cow<'a, QueryExpectation>), String> {
    const PREFIX: &str = "{{commit:";
    let sql = if sql.contains(PREFIX) {
        let mut resolved = String::new();
        let mut remaining = sql;
        while let Some((before, reference)) = remaining.split_once(PREFIX) {
            let (name, after) = reference.split_once("}}").ok_or("unfinished commit time reference")?;
            let timestamp = times.get(name).ok_or_else(|| format!("unknown commit time '{name}'"))?;
            resolved.push_str(before);
            resolved.push('\'');
            resolved.push_str(&timestamp.replace('\'', "''"));
            resolved.push('\'');
            remaining = after;
        }
        resolved.push_str(remaining);
        Cow::Owned(resolved)
    } else {
        Cow::Borrowed(sql)
    };
    let expected = match expected {
        QueryExpectation::Values(values) if values.iter().any(|value| value.starts_with(PREFIX)) => {
            let mut observed = Vec::with_capacity(values.len());
            for value in values {
                let timestamp = match value.strip_prefix(PREFIX) {
                    Some(reference) => {
                        let name = reference.strip_suffix("}}").ok_or("unfinished commit time reference")?;
                        times.get(name).ok_or_else(|| format!("unknown commit time '{name}'"))?
                    }
                    None => value,
                };
                observed.push(timestamp.clone());
            }
            Cow::Owned(QueryExpectation::Values(observed))
        }
        _ => Cow::Borrowed(expected),
    };
    Ok((sql, expected))
}

fn slt_outcome(executed: usize, total: usize, failures: &[String]) -> TestOutcome {
    if failures.is_empty() {
        return TestOutcome::Pass;
    }
    let quoted: Vec<&str> = failures.iter().take(QUOTED_FAILURES).map(String::as_str).collect();
    TestOutcome::Fail(format!(
        "{} of {executed} executed records failed ({total} apply to RTDB): {}",
        failures.len(),
        quoted.join("; ")
    ))
}

/// Applies a history scenario's `statements` in order, then requires `query` to return `expected` in order.
pub async fn run_history(
    statements: &[String],
    query: &str,
    expected: &[Vec<String>],
    endpoints: &ServiceEndpoints,
) -> TestOutcome {
    run_history_at(statements, query, None, expected, endpoints).await
}

async fn run_history_at(
    statements: &[String],
    query: &str,
    system_time_from: Option<&str>,
    expected: &[Vec<String>],
    endpoints: &ServiceEndpoints,
) -> TestOutcome {
    let mut session = match PgSession::connect(endpoints).await {
        Ok(session) => session,
        Err(error) => return TestOutcome::Fail(error.to_string()),
    };
    for statement in statements {
        if let Err(error) = session.simple_query(statement).await {
            return TestOutcome::Fail(format!("statement '{statement}' failed: {error}"));
        }
    }
    let ordered_query;
    let query = if let Some(observe) = system_time_from {
        let observed = match session.simple_query(observe).await {
            Ok(results) => final_result(results),
            Err(error) => return TestOutcome::Fail(format!("read the historical system time: {error}")),
        };
        let [row] = observed.rows.as_slice() else {
            return TestOutcome::Fail("the historical system time query must return one row".into());
        };
        let [Some(timestamp)] = row.as_slice() else {
            return TestOutcome::Fail("the historical system time query must return one timestamp".into());
        };
        if let Err(error) = session.simple_query(&format!("PREPARE acceptance_history AS {query}")).await {
            return TestOutcome::Fail(format!("prepare the historical query: {error}"));
        }
        ordered_query = format!("EXECUTE acceptance_history (TIMESTAMP WITH TIME ZONE '{}')", timestamp.replace('\'', "''"));
        &ordered_query
    } else {
        query
    };
    let outcome = match session.simple_query(query).await {
        Ok(observed) => compare_rows(expected, &observed),
        Err(error) => TestOutcome::Fail(format!("query failed: {error}")),
    };
    session.close().await;
    outcome
}

/// The result set a query's answer is: the last one carrying columns.
fn final_result(results: Vec<ResultSet>) -> ResultSet {
    results.into_iter().rev().find(|result| !result.columns.is_empty()).unwrap_or_default()
}

/// Requires the final result set of `observed` to hold exactly `expected`, in order, rendered as text.
fn compare_rows(expected: &[Vec<String>], observed: &[ResultSet]) -> TestOutcome {
    let result = final_result(observed.to_vec());
    let rows: Vec<Vec<String>> = result
        .rows
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(index, value)| {
                    let oid = result.columns.get(index).map_or(0, |column| column.type_oid);
                    match (value.as_deref(), oid) {
                        (None, _) => "NULL".to_owned(),
                        (Some("t"), BOOL_OID) => "true".to_owned(),
                        (Some("f"), BOOL_OID) => "false".to_owned(),
                        (Some(text), _) => text.to_owned(),
                    }
                })
                .collect()
        })
        .collect();
    if rows == expected {
        TestOutcome::Pass
    } else {
        TestOutcome::Fail(format!("expected rows {expected:?}, got {rows:?}"))
    }
}
