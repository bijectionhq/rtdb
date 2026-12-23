//! CLI entry point for `rtdb-acceptance`.
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::env;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use rtdb_acceptance::{
    AcceptanceRun, AcceptanceTier, BinaryConfig, BlackBoxExecutor, CaseResult, Endpoint, Launch, ReadyProtocol,
    ServiceEndpoints, ServiceLaunch, TestOutcome, bitemporal_history_cases, client_driver_cases,
    recovery_lifecycle_cases, sql_cases,
};
use tokio_util::sync::CancellationToken;

const USAGE: &str = "\
Usage: rtdb-acceptance [--list | --run] [--tier TIER]... [--case ID]... [OPTIONS]

Lists, or with --run executes, the RTDB acceptance cases the selection names (every case when none is named).
TIER is one of sql, client-drivers, bitemporal-history, recovery-lifecycle; ID is an exact case id.

Served cases (SQL, client drivers, bitemporal history) run against:
  --fixture PATH             an rtdb-host acceptance fixture (target/debug/examples/acceptance_pgwire) launched afresh
                             for every case, serving --isolated-databases N more databases (default 0)
  --fixture-tls              use TLS and a proved account for SQL and history cases with --fixture
  Without --fixture, use the running service at PG_HOST:PG_PORT (default 127.0.0.1:5432), database PG_DATABASE and user PG_USER (default
  rtdb). Flight SQL uses that same address over TLS with ALPN h2. Set RTDB_CLIENT_CA, RTDB_CLIENT_CERT and
  RTDB_CLIENT_KEY to PEM file paths. Only local plaintext fixtures set RTDB_LOCAL_GRPC to a loopback socket.
Recovery cases launch, SIGKILL and restart `rtdb run` from --rtdb PATH (default target/debug/rtdb).
They run over the matching --logkeeper PATH (default target/debug/logkeeper).

Options:
  --corpus DIR               SLT corpus directory (default rust/crates/acceptance/corpus)
  --repo-root DIR            directory client driver programs are found under (default .)
  --case-timeout SECS        bound on one case (default 600)
  --ready-timeout SECS       bound on a launched process starting to serve (default 60)
";

/// One parsed invocation.
struct Invocation {
    run: bool,
    tiers: Vec<AcceptanceTier>,
    cases: Vec<String>,
    corpus_dir: PathBuf,
    repo_root: PathBuf,
    fixture: Option<PathBuf>,
    fixture_tls: bool,
    isolated_databases: u32,
    rtdb_binary: PathBuf,
    logkeeper_binary: PathBuf,
    case_timeout: Duration,
    ready_timeout: Duration,
}

impl Invocation {
    fn parse(mut args: impl Iterator<Item = String>) -> Result<Self, String> {
        let mut invocation = Self {
            run: false,
            tiers: Vec::new(),
            cases: Vec::new(),
            corpus_dir: PathBuf::from("rust/crates/acceptance/corpus"),
            repo_root: PathBuf::from("."),
            fixture: None,
            fixture_tls: false,
            isolated_databases: 0,
            rtdb_binary: PathBuf::from("target/debug/rtdb"),
            logkeeper_binary: PathBuf::from("target/debug/logkeeper"),
            case_timeout: Duration::from_secs(600),
            ready_timeout: Duration::from_secs(60),
        };
        let mut list = false;
        while let Some(arg) = args.next() {
            let mut value = |name: &str| args.next().ok_or_else(|| format!("{name} requires a value"));
            match arg.as_str() {
                "--run" => invocation.run = true,
                "--list" => list = true,
                "--tier" => {
                    let name = value("--tier")?;
                    invocation.tiers.push(AcceptanceTier::parse(&name).ok_or_else(|| format!("unknown tier '{name}'"))?);
                }
                "--case" => invocation.cases.push(value("--case")?),
                "--corpus" => invocation.corpus_dir = PathBuf::from(value("--corpus")?),
                "--repo-root" => invocation.repo_root = PathBuf::from(value("--repo-root")?),
                "--fixture" => invocation.fixture = Some(PathBuf::from(value("--fixture")?)),
                "--fixture-tls" => invocation.fixture_tls = true,
                "--isolated-databases" => invocation.isolated_databases = number(&value("--isolated-databases")?)?,
                "--rtdb" => invocation.rtdb_binary = PathBuf::from(value("--rtdb")?),
                "--logkeeper" => invocation.logkeeper_binary = PathBuf::from(value("--logkeeper")?),
                "--case-timeout" => invocation.case_timeout = Duration::from_secs(number(&value("--case-timeout")?)?),
                "--ready-timeout" => invocation.ready_timeout = Duration::from_secs(number(&value("--ready-timeout")?)?),
                "--help" | "-h" => return Err(String::new()),
                other => return Err(format!("unknown argument '{other}'")),
            }
        }
        if list && invocation.run {
            return Err("--list and --run are exclusive".to_owned());
        }
        if invocation.fixture.is_none() && invocation.isolated_databases != 0 {
            return Err("--isolated-databases applies to a --fixture launch".to_owned());
        }
        if invocation.fixture_tls && invocation.fixture.is_none() {
            return Err("--fixture-tls applies to a --fixture launch".to_owned());
        }
        Ok(invocation)
    }

    fn service(&self) -> Result<ServiceLaunch, String> {
        if let Some(binary) = &self.fixture {
            return Ok(ServiceLaunch::PerCase(Launch {
                binary: binary.clone(),
                protocol: if self.fixture_tls {
                    ReadyProtocol::FixtureTls { isolated_databases: self.isolated_databases }
                } else {
                    ReadyProtocol::FixturePort { isolated_databases: self.isolated_databases }
                },
                ready_timeout: self.ready_timeout,
            }));
        }
        let read = |key: &str, default: &str| env::var(key).unwrap_or_else(|_| default.to_owned());
        let port = |key: &str, value: String| value.parse::<u16>().map_err(|_| format!("invalid {key} '{value}'"));
        let local_grpc = env::var("RTDB_LOCAL_GRPC").ok().map(|value| {
            value.parse::<std::net::SocketAddr>().ok().filter(|address| address.ip().is_loopback())
                .ok_or_else(|| "RTDB_LOCAL_GRPC must be a loopback socket address".to_owned())
        }).transpose()?;
        Ok(ServiceLaunch::External(ServiceEndpoints {
            pgwire: Endpoint { host: read("PG_HOST", "127.0.0.1"), port: port("PG_PORT", read("PG_PORT", "5432"))? },
            pgwire_tls: None,
            local_grpc,
            database: read("PG_DATABASE", "rtdb"),
            username: read("PG_USER", "rtdb"),
        }))
    }
}

fn number<T: std::str::FromStr>(value: &str) -> Result<T, String> {
    value.parse().map_err(|_| format!("'{value}' is not a valid number"))
}

#[tokio::main]
async fn main() -> ExitCode {
    let invocation = match Invocation::parse(env::args().skip(1)) {
        Ok(invocation) => invocation,
        Err(error) if error.is_empty() => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("{error}\n\n{USAGE}");
            return ExitCode::FAILURE;
        }
    };

    let mut cases = match sql_cases(&invocation.corpus_dir) {
        Ok(cases) => cases,
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::FAILURE;
        }
    };
    cases.extend(client_driver_cases());
    cases.extend(bitemporal_history_cases());
    cases.extend(recovery_lifecycle_cases());
    if !invocation.tiers.is_empty() {
        cases.retain(|case| invocation.tiers.contains(&case.tier()));
    }
    if !invocation.cases.is_empty() {
        if let Some(unknown) = invocation.cases.iter().find(|id| !cases.iter().any(|case| &case.id == *id)) {
            eprintln!("No acceptance case '{unknown}' matches the selection");
            return ExitCode::FAILURE;
        }
        cases.retain(|case| invocation.cases.contains(&case.id));
    }
    if cases.is_empty() {
        eprintln!("No acceptance cases match the selection");
        return ExitCode::FAILURE;
    }
    if !invocation.run {
        for case in &cases {
            println!("[{}] {}", case.tier(), case.id);
        }
        return ExitCode::SUCCESS;
    }

    if invocation.fixture_tls && cases.iter().any(|case| case.tier() == AcceptanceTier::ClientDrivers) {
        eprintln!("--fixture-tls is for the built-in pgwire client used by SQL and history cases");
        return ExitCode::FAILURE;
    }
    let service = match invocation.service() {
        Ok(service) => service,
        Err(error) => {
            eprintln!("{error}");
            return ExitCode::FAILURE;
        }
    };
    let executor = BlackBoxExecutor {
        corpus_dir: invocation.corpus_dir.clone(),
        repo_root: invocation.repo_root.clone(),
        rtdb_binary: invocation.rtdb_binary.clone(),
        logkeeper_binary: invocation.logkeeper_binary.clone(),
        ready_timeout: invocation.ready_timeout,
    };
    let cancel = CancellationToken::new();
    let interrupt = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            interrupt.cancel();
        }
    });
    let run = AcceptanceRun::new(BinaryConfig { service, case_timeout: invocation.case_timeout }, executor, cancel);
    let summary = run.run(&cases, report).await;
    match summary {
        Ok(summary) => {
            let mut tiers: BTreeMap<AcceptanceTier, (usize, usize)> = BTreeMap::new();
            for result in &summary.results {
                let counts = tiers.entry(result.tier).or_default();
                counts.0 += usize::from(result.outcome.is_pass());
                counts.1 += 1;
            }
            for (tier, (passed, total)) in tiers {
                println!("{tier}: {passed}/{total} passed");
            }
            println!("total: {}/{} passed, {} failed", summary.passed, summary.total, summary.failed);
            if summary.all_passed() { ExitCode::SUCCESS } else { ExitCode::FAILURE }
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn report(result: &CaseResult) {
    match &result.outcome {
        TestOutcome::Pass => println!("PASS {}", result.case_id),
        TestOutcome::Fail(error) => println!("FAIL {}: {error}", result.case_id),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(args: &[&str]) -> Result<Invocation, String> {
        Invocation::parse(args.iter().map(|arg| (*arg).to_owned()))
    }

    #[test]
    fn selects_every_tier_and_repeated_cases() {
        let invocation = parsed(&[
            "--run", "--tier", "sql", "--tier", "recovery-lifecycle", "--case", "a", "--case", "b",
        ])
        .unwrap();
        assert!(invocation.run);
        assert_eq!(invocation.tiers, [AcceptanceTier::Sql, AcceptanceTier::RecoveryLifecycle]);
        assert_eq!(invocation.cases, ["a", "b"]);
        for tier in AcceptanceTier::ALL {
            assert_eq!(parsed(&["--tier", &tier.to_string()]).unwrap().tiers, [tier]);
        }
        assert!(parsed(&["--tier", "ingest"]).is_err());
    }

    #[test]
    fn a_fixture_is_launched_afresh_for_every_served_case() {
        let invocation = parsed(&["--run", "--fixture", "/bin/fixture", "--isolated-databases", "8"]).unwrap();
        assert_eq!(
            invocation.service().unwrap(),
            ServiceLaunch::PerCase(Launch {
                binary: PathBuf::from("/bin/fixture"),
                protocol: ReadyProtocol::FixturePort { isolated_databases: 8 },
                ready_timeout: Duration::from_secs(60),
            })
        );
        assert!(parsed(&["--isolated-databases", "8"]).is_err());
        assert!(parsed(&["--list", "--run"]).is_err());
    }
}
