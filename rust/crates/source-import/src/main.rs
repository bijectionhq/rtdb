use std::{env, fs, process::ExitCode};

use rtdb_outbound::TransportSecurity;
use rtdb_source_import::{
    connect::import_kafka_connect, properties::parse_java_properties,
};

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    if args.len() != 3 || args[0] != "kafka" {
        eprintln!("Usage: rtdb-source-import kafka <topic> <connect.properties>");
        return ExitCode::from(2);
    }
    let topic = &args[1];
    let path = &args[2];
    let raw = match fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("Failed to read {path}: {e}");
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
    match import_kafka_connect(topic, &props, TransportSecurity::Plaintext, None) {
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
