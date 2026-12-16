//! Active Object [`AcceptanceRun`] driving the RTDB binary black-box across acceptance cases (Pass H D44).
//!
//! For each served case it provides the RTDB service the case runs against, either a service the caller runs or a
//! fresh launch of the binary under test in its own process group, and runs a `tokio::select!` over cancellation,
//! unexpected service exit, the per-case timeout, and case completion.
//! Recovery cases launch, kill and restart their own `rtdb` processes under the same bounds.

use std::fmt;
use std::future::Future;
use std::time::Duration;

use async_trait::async_trait;
use tokio_util::sync::CancellationToken;

use crate::case::{AcceptanceCase, CaseInput, CaseResult, RecoveryScenario, RunSummary, ServedInput, TestOutcome};
use crate::clients::ServiceEndpoints;
use crate::service::{Launch, ServiceProcess};

/// Where served cases find the RTDB service they run against.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServiceLaunch {
    /// A service the caller runs; every served case runs against it and observes earlier cases' state.
    External(ServiceEndpoints),
    /// [`AcceptanceRun`] launches the binary afresh for every served case, so no case observes another's state.
    PerCase(Launch),
}

/// Configuration of the RTDB service driven black-box by [`AcceptanceRun`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinaryConfig {
    pub service: ServiceLaunch,
    pub case_timeout: Duration,
}

/// Fatal run-level error aborting an [`AcceptanceRun`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunError {
    /// The binary under test could not be launched to serve a case.
    ServiceLaunch { case: String, reason: String },
    /// The run was cancelled via its [`CancellationToken`].
    Cancelled,
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServiceLaunch { case, reason } => write!(f, "could not launch RTDB for case '{case}': {reason}"),
            Self::Cancelled => f.write_str("acceptance run cancelled"),
        }
    }
}

impl std::error::Error for RunError {}

/// Narrow passive executor port invoked by [`AcceptanceRun`] for each [`AcceptanceCase`].
#[async_trait]
pub trait CaseExecutor: Send + Sync {
    /// Executes a served case against the RTDB service at `endpoints`.
    async fn execute_served(&self, input: &ServedInput, endpoints: &ServiceEndpoints) -> TestOutcome;

    /// Executes a recovery case over RTDB processes it launches, kills and restarts itself.
    async fn execute_recovery(&self, scenario: &RecoveryScenario) -> TestOutcome;
}

/// Active Object driving a sequence of [`AcceptanceCase`]s against the RTDB binary under test.
pub struct AcceptanceRun<E> {
    config: BinaryConfig,
    executor: E,
    cancel: CancellationToken,
}

impl<E> AcceptanceRun<E>
where
    E: CaseExecutor,
{
    pub fn new(config: BinaryConfig, executor: E, cancel: CancellationToken) -> Self {
        Self {
            config,
            executor,
            cancel,
        }
    }

    /// Runs `cases` in order, reporting each result to `on_result` as it is recorded.
    pub async fn run(
        &self,
        cases: &[AcceptanceCase],
        mut on_result: impl FnMut(&CaseResult) + Send,
    ) -> Result<RunSummary, RunError> {
        let mut results = Vec::with_capacity(cases.len());
        for case in cases {
            let outcome = match &case.input {
                CaseInput::Recovery(scenario) => {
                    self.bounded(case, self.executor.execute_recovery(scenario), std::future::pending()).await?
                }
                CaseInput::Served(input) => match &self.config.service {
                    ServiceLaunch::External(endpoints) => {
                        self.bounded(case, self.executor.execute_served(input, endpoints), std::future::pending())
                            .await?
                    }
                    ServiceLaunch::PerCase(launch) => self.served_by_launch(case, input, launch).await?,
                },
            };
            let result = CaseResult { case_id: case.id.clone(), tier: case.tier(), outcome };
            on_result(&result);
            results.push(result);
        }
        Ok(RunSummary::from_results(results))
    }

    async fn served_by_launch(
        &self,
        case: &AcceptanceCase,
        input: &ServedInput,
        launch: &Launch,
    ) -> Result<TestOutcome, RunError> {
        let launch_error = |reason: String| RunError::ServiceLaunch { case: case.id.clone(), reason };
        let directory = tempfile::Builder::new()
            .prefix("rtdb-acceptance-")
            .tempdir()
            .map_err(|error| launch_error(format!("create the service directory: {error}")))?;
        let service = tokio::select! {
            biased;
            () = self.cancel.cancelled() => return Err(RunError::Cancelled),
            service = ServiceProcess::launch(launch, directory.path(), 1) => service.map_err(launch_error)?,
        };
        let exited = async {
            let status = service.exited().await;
            format!("the RTDB service exited unexpectedly ({status}){}", service.log_tail())
        };
        let outcome = self.bounded(case, self.executor.execute_served(input, service.endpoints()), exited).await;
        service.kill().await;
        outcome
    }

    /// Bounds one case's `execution` by cancellation, the exit of the service it runs against, and the case timeout.
    async fn bounded(
        &self,
        case: &AcceptanceCase,
        execution: impl Future<Output = TestOutcome>,
        service_exit: impl Future<Output = String>,
    ) -> Result<TestOutcome, RunError> {
        tokio::select! {
            biased;
            () = self.cancel.cancelled() => Err(RunError::Cancelled),
            reason = service_exit => Ok(TestOutcome::Fail(reason)),
            () = tokio::time::sleep(self.config.case_timeout) => Ok(TestOutcome::Fail(format!(
                "case '{}' timed out after {:?}",
                case.id, self.config.case_timeout
            ))),
            outcome = execution => Ok(outcome),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::AcceptanceTier;
    use crate::clients::Endpoint;
    use crate::service::ReadyProtocol;
    use std::path::Path;

    struct StubExecutor {
        delay: Duration,
        fail_id: Option<String>,
    }

    #[async_trait]
    impl CaseExecutor for StubExecutor {
        async fn execute_served(&self, input: &ServedInput, endpoints: &ServiceEndpoints) -> TestOutcome {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            let ServedInput::HistoryScenario { query, .. } = input else {
                return TestOutcome::Fail("unexpected input".to_owned());
            };
            if self.fail_id.as_deref() == Some(query.as_str()) {
                TestOutcome::Fail(format!("observed mismatch on port {}", endpoints.pgwire.port))
            } else {
                TestOutcome::Pass
            }
        }

        async fn execute_recovery(&self, _scenario: &RecoveryScenario) -> TestOutcome {
            tokio::time::sleep(self.delay).await;
            TestOutcome::Pass
        }
    }

    fn endpoints(port: u16) -> ServiceEndpoints {
        ServiceEndpoints {
            pgwire: Endpoint { host: "127.0.0.1".to_owned(), port },
            pgwire_tls: None,
            local_grpc: None,
            database: "rtdb".to_owned(),
            username: "rtdb".to_owned(),
        }
    }

    #[tokio::test]
    async fn scripts_without_applicable_sql_fail_before_connecting() {
        for script in [
            "",
            "# comment\nhash-threshold 8\n",
            "onlyif mysql\nstatement ok\nSELECT 1\n",
            "halt\n\nstatement ok\nSELECT 1\n",
        ] {
            assert_eq!(
                crate::run_slt_script(script, &endpoints(0)).await,
                TestOutcome::Fail("no SLT statements or queries apply to RTDB".into()),
                "{script:?}",
            );
        }
    }

    fn external(timeout: Duration) -> BinaryConfig {
        BinaryConfig { service: ServiceLaunch::External(endpoints(5432)), case_timeout: timeout }
    }

    fn history_case(id: &str) -> AcceptanceCase {
        AcceptanceCase {
            id: id.to_owned(),
            input: CaseInput::Served(ServedInput::HistoryScenario {
                statements: vec!["INSERT INTO t (_id) VALUES (1)".to_owned()],
                query: id.to_owned(),
                system_time_from: None,
                expected_rows: vec![vec!["1".to_owned()]],
            }),
        }
    }

    fn recovery_case(id: &str) -> AcceptanceCase {
        AcceptanceCase {
            id: id.to_owned(),
            input: CaseInput::Recovery(RecoveryScenario {
                deployment: crate::RecoveryDeployment::Template(String::new()),
                pre_kill_writes: Vec::new(),
                post_restart_query: String::new(),
                expected_rows: Vec::new(),
            }),
        }
    }

    /// A fixture-protocol binary: a shell script that publishes `port` as served, then runs `then`.
    fn fixture_script(directory: &Path, port: u16, then: &str) -> Launch {
        use std::os::unix::fs::PermissionsExt;
        let binary = directory.join("fixture.sh");
        std::fs::write(&binary, format!("#!/bin/sh\nprintf {port} > \"$1.tmp\" && mv \"$1.tmp\" \"$1\"\n{then}\n")).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        Launch {
            binary,
            protocol: ReadyProtocol::FixturePort { isolated_databases: 0 },
            ready_timeout: Duration::from_secs(10),
        }
    }

    #[tokio::test]
    async fn runs_cases_and_reports_pass_and_fail_counts() {
        let run = AcceptanceRun::new(
            external(Duration::from_secs(5)),
            StubExecutor { delay: Duration::ZERO, fail_id: Some("case-2".to_owned()) },
            CancellationToken::new(),
        );
        let mut reported = Vec::new();
        let summary = run
            .run(&[history_case("case-1"), history_case("case-2"), recovery_case("case-3")], |result| {
                reported.push(result.case_id.clone())
            })
            .await
            .expect("run finishes");

        assert_eq!(summary.total, 3);
        assert_eq!(summary.passed, 2);
        assert_eq!(summary.failed, 1);
        assert!(!summary.all_passed());
        assert_eq!(reported, ["case-1", "case-2", "case-3"]);
        assert_eq!(summary.results[2].tier, AcceptanceTier::RecoveryLifecycle);
    }

    #[tokio::test]
    async fn records_per_case_timeout_as_case_failure() {
        let run = AcceptanceRun::new(
            external(Duration::from_millis(10)),
            StubExecutor { delay: Duration::from_secs(10), fail_id: None },
            CancellationToken::new(),
        );
        let summary = run.run(&[history_case("slow"), recovery_case("slow-recovery")], |_| {}).await.expect("run finishes");
        assert_eq!(summary.failed, 2);
        assert!(summary.results.iter().all(|result| matches!(
            &result.outcome,
            TestOutcome::Fail(msg) if msg.contains("timed out")
        )));
    }

    #[tokio::test]
    async fn aborts_promptly_on_cancellation() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let run = AcceptanceRun::new(
            external(Duration::from_secs(5)),
            StubExecutor { delay: Duration::from_secs(10), fail_id: None },
            cancel,
        );
        let err = run.run(&[history_case("c1")], |_| {}).await.unwrap_err();
        assert_eq!(err, RunError::Cancelled);
    }

    #[tokio::test]
    async fn serves_each_case_from_a_fresh_launch_of_the_binary() {
        let directory = tempfile::tempdir().unwrap();
        let launch = fixture_script(directory.path(), 40123, "exec sleep 60");
        let run = AcceptanceRun::new(
            BinaryConfig { service: ServiceLaunch::PerCase(launch), case_timeout: Duration::from_secs(10) },
            StubExecutor { delay: Duration::ZERO, fail_id: Some("case-2".to_owned()) },
            CancellationToken::new(),
        );
        let summary = run.run(&[history_case("case-1"), history_case("case-2")], |_| {}).await.expect("run finishes");
        assert_eq!(summary.passed, 1);
        assert_eq!(summary.results[1].outcome, TestOutcome::Fail("observed mismatch on port 40123".to_owned()));
    }

    #[tokio::test]
    async fn fails_the_case_whose_service_exits_unexpectedly() {
        let directory = tempfile::tempdir().unwrap();
        let launch = fixture_script(directory.path(), 40124, "echo crashing >&2\nsleep 0.2\nexit 3");
        let run = AcceptanceRun::new(
            BinaryConfig { service: ServiceLaunch::PerCase(launch), case_timeout: Duration::from_secs(10) },
            StubExecutor { delay: Duration::from_secs(10), fail_id: None },
            CancellationToken::new(),
        );
        let summary = run.run(&[history_case("crash")], |_| {}).await.expect("run finishes");
        assert!(matches!(
            &summary.results[0].outcome,
            TestOutcome::Fail(msg) if msg.contains("exited unexpectedly (exit code 3)") && msg.contains("crashing")
        ), "{:?}", summary.results[0].outcome);
    }

    #[tokio::test]
    async fn aborts_when_the_binary_cannot_serve() {
        let directory = tempfile::tempdir().unwrap();
        let launch = Launch {
            binary: directory.path().join("missing-rtdb"),
            protocol: ReadyProtocol::FixturePort { isolated_databases: 0 },
            ready_timeout: Duration::from_secs(1),
        };
        let run = AcceptanceRun::new(
            BinaryConfig { service: ServiceLaunch::PerCase(launch), case_timeout: Duration::from_secs(10) },
            StubExecutor { delay: Duration::ZERO, fail_id: None },
            CancellationToken::new(),
        );
        let err = run.run(&[history_case("never-served")], |_| {}).await.unwrap_err();
        assert!(matches!(err, RunError::ServiceLaunch { case, .. } if case == "never-served"));
    }
}
