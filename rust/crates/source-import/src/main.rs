mod cli;

use std::{env, fs, process::ExitCode};

use rtdb_outbound::TransportSecurity;
use rtdb_source_import::{connect::import_kafka_connect, properties::parse_java_properties};

use crate::cli::{Command, USAGE, parse_args, run_keystore};

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let command = match parse_args(&args) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("{}: {}", error.code, error.message.as_deref().unwrap_or(""));
            eprintln!("\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match command {
        Command::Help => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        Command::Kafka { topic, path } => {
            let raw = match fs::read_to_string(&path) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("Failed to read {}: {e}", path.display());
                    return ExitCode::from(1);
                }
            };
            let props = match parse_java_properties(&raw) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("Failed to parse properties: {e}");
                    return ExitCode::from(1);
                }
            };
            match import_kafka_connect(&topic, &props, TransportSecurity::Plaintext, None) {
                Ok(imported) => {
                    println!("{}", serde_json::to_string_pretty(&imported).unwrap());
                    ExitCode::SUCCESS
                }
                Err(report) => {
                    eprintln!("{}", serde_json::to_string_pretty(&report).unwrap());
                    ExitCode::from(1)
                }
            }
        }
        Command::Keystore(keystore_cmd) => match run_keystore(&keystore_cmd) {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                let code = if error.code == "rtdb.source-import/usage" { 2 } else { 1 };
                eprintln!("{}: {}", error.code, error.message.as_deref().unwrap_or(""));
                ExitCode::from(code)
            }
        },
    }
}
