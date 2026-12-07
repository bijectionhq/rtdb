//! Active Object [`AcceptanceRun`] driving one RTDB binary black-box across acceptance cases
//! (Pass H D44).
//!
//! Owns the process-group lifecycle of the binary under test (and any ingest services) and runs a
//! `tokio::select!` over case completion, per-case timeout, child process exit, and cancellation.

use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::case::{AcceptanceCase, CaseResult, RunSummary, TestOutcome};
use crate::clients::ServiceEndpoints;

/// Configuration for the single RTDB binary driven black-box by [`AcceptanceRun`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BinaryConfig {
    pub binary_path: PathBuf,
    pub config_path: PathBuf,
    pub endpoints: ServiceEndpoints,
    pub case_timeout: Duration,
}

/// Fatal run-level error aborting an [`AcceptanceRun`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RunError {
    /// The managed RTDB binary or an ingest service child exited unexpectedly.
    ChildExited { service: String, status: String },
    /// The run was cancelled via its [`CancellationToken`].
    Cancelled,
}

impl fmt::Display for RunError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChildExited { service, status } => {
                write!(f, "managed service '{service}' exited unexpectedly: {status}")
            }
            Self::Cancelled => f.write_str("acceptance run cancelled"),
        }
    }
}

impl std::error::Error for RunError {}

/// Narrow passive executor port invoked by [`AcceptanceRun`] for each [`AcceptanceCase`].
#[async_trait]
pub trait CaseExecutor: Send + Sync {
    async fn execute_case(
        &self,
        case: &AcceptanceCase,
        endpoints: &ServiceEndpoints,
    ) -> TestOutcome;
}

/// Active Object driving a sequence of [`AcceptanceCase`]s against the single RTDB binary under test.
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

    /// Runs `cases` sequentially under the managed process group, selecting on every case over:
    /// 1. cancellation,
    /// 2. unexpected child process exit (`child_exit_rx`),
    /// 3. per-case timeout (`config.case_timeout`), and
    /// 4. case completion.
    pub async fn run(
        &self,
        cases: &[AcceptanceCase],
        mut child_exit_rx: oneshot::Receiver<(String, String)>,
    ) -> Result<RunSummary, RunError> {
        let mut results = Vec::with_capacity(cases.len());

        for case in cases {
            let mut exec_fut: Pin<Box<dyn Future<Output = TestOutcome> + Send + '_>> =
                Box::pin(self.executor.execute_case(case, &self.config.endpoints));
            let timeout = tokio::time::sleep(self.config.case_timeout);
            tokio::pin!(timeout);

            let outcome = tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Err(RunError::Cancelled),
                exit = &mut child_exit_rx => {
                    let (service, status) = exit.unwrap_or_else(|_| {
                        ("rtdb".to_owned(), "process-group channel dropped".to_owned())
                    });
                    return Err(RunError::ChildExited { service, status });
                }
                () = &mut timeout => {
                    TestOutcome::Fail(format!(
                        "case '{}' timed out after {:?}",
                        case.id, self.config.case_timeout
                    ))
                }
                outcome = &mut exec_fut => outcome,
            };

            results.push(CaseResult {
                case_id: case.id.clone(),
                tier: case.tier,
                outcome,
            });
        }

        Ok(RunSummary::from_results(results))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::case::{AcceptanceTier, CaseInput, ExpectedObservation};

    struct StubExecutor {
        delay: Duration,
        fail_id: Option<String>,
    }

    #[async_trait]
    impl CaseExecutor for StubExecutor {
        async fn execute_case(
            &self,
            case: &AcceptanceCase,
            _endpoints: &ServiceEndpoints,
        ) -> TestOutcome {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            if self.fail_id.as_deref() == Some(case.id.as_str()) {
                TestOutcome::Fail("observed mismatch".to_owned())
            } else {
                TestOutcome::Pass
            }
        }
    }

    fn test_config(timeout: Duration) -> BinaryConfig {
        BinaryConfig {
            binary_path: PathBuf::from("/bin/rtdb"),
            config_path: PathBuf::from("/etc/rtdb/local.yaml"),
            endpoints: ServiceEndpoints {
                pg_host: "127.0.0.1".to_owned(),
                pg_port: 5432,
                flight_host: "127.0.0.1".to_owned(),
                flight_port: 3000,
                database: "rtdb".to_owned(),
                username: "rtdb".to_owned(),
            },
            case_timeout: timeout,
        }
    }

    fn sample_case(id: &str) -> AcceptanceCase {
        AcceptanceCase {
            id: id.to_owned(),
            tier: AcceptanceTier::BitemporalHistory,
            input: CaseInput::HistoryScenario {
                statements: vec!["INSERT INTO t (_id) VALUES (1)".to_owned()],
                query: "SELECT _id FROM t".to_owned(),
            },
            expected: ExpectedObservation::QueryRows(vec![vec!["1".to_owned()]]),
        }
    }

    #[tokio::test]
    async fn runs_cases_and_reports_pass_and_fail_counts() {
        let cancel = CancellationToken::new();
        let run = AcceptanceRun::new(
            test_config(Duration::from_secs(5)),
            StubExecutor {
                delay: Duration::ZERO,
                fail_id: Some("case-2".to_owned()),
            },
            cancel,
        );
        let (_tx, rx) = oneshot::channel();
        let summary = run
            .run(&[sample_case("case-1"), sample_case("case-2")], rx)
            .await
            .expect("run finishes");

        assert_eq!(summary.total, 2);
        assert_eq!(summary.passed, 1);
        assert_eq!(summary.failed, 1);
        assert!(!summary.all_passed());
    }

    #[tokio::test]
    async fn records_per_case_timeout_as_case_failure() {
        let cancel = CancellationToken::new();
        let run = AcceptanceRun::new(
            test_config(Duration::from_millis(10)),
            StubExecutor {
                delay: Duration::from_secs(10),
                fail_id: None,
            },
            cancel,
        );
        let (_tx, rx) = oneshot::channel();
        let summary = run.run(&[sample_case("slow")], rx).await.expect("run finishes");
        assert_eq!(summary.failed, 1);
        assert!(matches!(
            &summary.results[0].outcome,
            TestOutcome::Fail(msg) if msg.contains("timed out")
        ));
    }

    #[tokio::test]
    async fn aborts_when_managed_child_exits_unexpectedly() {
        let cancel = CancellationToken::new();
        let run = AcceptanceRun::new(
            test_config(Duration::from_secs(5)),
            StubExecutor {
                delay: Duration::from_secs(10),
                fail_id: None,
            },
            cancel,
        );
        let (tx, rx) = oneshot::channel();
        tx.send(("rtdb".to_owned(), "SIGSEGV".to_owned())).unwrap();
        let err = run.run(&[sample_case("c1")], rx).await.unwrap_err();
        assert_eq!(
            err,
            RunError::ChildExited {
                service: "rtdb".to_owned(),
                status: "SIGSEGV".to_owned(),
            }
        );
    }

    #[tokio::test]
    async fn aborts_promptly_on_cancellation() {
        let cancel = CancellationToken::new();
        cancel.cancel();
        let run = AcceptanceRun::new(
            test_config(Duration::from_secs(5)),
            StubExecutor {
                delay: Duration::from_secs(10),
                fail_id: None,
            },
            cancel,
        );
        let (_tx, rx) = oneshot::channel();
        let err = run.run(&[sample_case("c1")], rx).await.unwrap_err();
        assert_eq!(err, RunError::Cancelled);
    }
}
