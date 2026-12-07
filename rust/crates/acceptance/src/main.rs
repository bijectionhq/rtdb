//! CLI entry point for `rtdb-acceptance`.

use std::env;
use std::path::PathBuf;
use std::process::ExitCode;

use rtdb_acceptance::{
    AcceptanceTier, bitemporal_history_cases, client_driver_cases, ingest_cases,
    recovery_lifecycle_cases, sql_xtql_cases,
};

fn main() -> ExitCode {
    let mut args = env::args().skip(1);
    let mut corpus_dir = PathBuf::from("rust/crates/acceptance/corpus");
    let mut selected_tier: Option<AcceptanceTier> = None;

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

    for case in &cases {
        println!("[{}] {}", case.tier, case.id);
    }
    ExitCode::SUCCESS
}
