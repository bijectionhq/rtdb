//! CLI entry point for `rtdb-acceptance`.

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use rtdb_acceptance::{
    AcceptanceTier, CaseInput, ServiceEndpoints, TestOutcome, bitemporal_history_cases, build_command, client_driver_cases, ingest_cases,
    recovery_lifecycle_cases, run_client, sql_xtql_cases,
};

#[tokio::main]
async fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    let mut corpus_dir = PathBuf::from("rust/crates/acceptance/corpus");
    let mut selected_tier: Option<AcceptanceTier> = None;
    let mut selected_case = None;
    let mut run = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--corpus" => {
                let Some(val) = args.next() else {
                    eprintln!("--corpus requires a directory path");
                    return ExitCode::FAILURE;
                };
                corpus_dir = PathBuf::from(val);
            }
            "--tier" => {
                let Some(val) = args.next() else {
                    eprintln!("--tier requires a tier name");
                    return ExitCode::FAILURE;
                };
                selected_tier = match val.as_str() {
                    "sql-xtql" => Some(AcceptanceTier::SqlXtql),
                    "client-drivers" => Some(AcceptanceTier::ClientDrivers),
                    "bitemporal-history" => Some(AcceptanceTier::BitemporalHistory),
                    "recovery-lifecycle" => Some(AcceptanceTier::RecoveryLifecycle),
                    "ingest" => Some(AcceptanceTier::Ingest),
                    other => {
                        eprintln!("unknown tier '{other}'");
                        return ExitCode::FAILURE;
                    }
                };
            }
            "--case" => {
                let Some(id) = args.next() else {
                    eprintln!("--case requires an exact case id");
                    return ExitCode::FAILURE;
                };
                selected_case = Some(id);
            }
            "--run" => run = true,
            "--list" => {}
            other => {
                eprintln!("unknown argument '{other}'");
                return ExitCode::FAILURE;
            }
        }
    }

    let mut cases = Vec::new();
    match sql_xtql_cases(&corpus_dir) {
        Ok(c) => cases.extend(c),
        Err(err) => {
            eprintln!("{err}");
            return ExitCode::FAILURE;
        }
    }
    cases.extend(client_driver_cases());
    cases.extend(bitemporal_history_cases());
    cases.extend(recovery_lifecycle_cases());
    cases.extend(ingest_cases());

    if let Some(tier) = selected_tier {
        cases.retain(|c| c.tier == tier);
    }

    if let Some(id) = &selected_case {
        cases.retain(|case| &case.id == id);
    }
    if cases.is_empty() {
        eprintln!("No acceptance cases match the selection");
        return ExitCode::FAILURE;
    }
    if !run {
        for case in &cases {
            println!("[{}] {}", case.tier, case.id);
        }
        return ExitCode::SUCCESS;
    }
    if cases.iter().any(|case| !matches!(&case.input, CaseInput::ClientProgram { .. })) {
        eprintln!("--run requires a client-drivers case or tier");
        return ExitCode::FAILURE;
    }

    let read = |key: &str, default: &str| env::var(key).unwrap_or_else(|_| default.to_owned());
    let (Ok(pg_port), Ok(flight_port)) = (read("PG_PORT", "5432").parse(), read("FLIGHT_SQL_PORT", "3000").parse()) else {
        eprintln!("Invalid fixture port");
        return ExitCode::FAILURE;
    };
    let endpoints = ServiceEndpoints {
        pg_host: read("PG_HOST", "127.0.0.1"),
        pg_port,
        flight_host: read("FLIGHT_SQL_HOST", "127.0.0.1"),
        flight_port,
        database: read("PG_DATABASE", "rtdb"),
        username: read("PG_USER", "rtdb"),
    };
    let root = PathBuf::from(".");
    let mut failed = false;
    for case in cases {
        let CaseInput::ClientProgram { executor, working_dir, entry } = case.input else { unreachable!() };
        let command = build_command(executor, &root, &working_dir, &entry, &endpoints);
        match run_client(command, executor).await {
            TestOutcome::Pass => println!("PASS {}", case.id),
            TestOutcome::Fail(error) => {
                eprintln!("FAIL {}: {error}", case.id);
                failed = true;
            }
        }
    }
    if failed { ExitCode::FAILURE } else { ExitCode::SUCCESS }
}
