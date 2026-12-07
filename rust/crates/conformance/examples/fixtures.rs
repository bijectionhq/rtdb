use std::{env, path::Path, process::ExitCode};

#[path = "../src/fixtures.rs"]
mod fixtures;

fn run() -> Result<bool, Box<dyn std::error::Error>> {
    let arguments: Vec<_> = env::args().skip(1).collect();
    if arguments.len() == 2 && arguments[0] == "observe" {
        let runtime = tokio::runtime::Builder::new_multi_thread().thread_stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES).enable_all().build()?;
        let execution = runtime.block_on(fixtures::controls::execute(Path::new(&arguments[1])))?;
        println!("{}", serde_json::to_string(&execution)?);
        return Ok(true);
    }
    Err("usage: rtdb-conformance-fixtures observe FIXTURE.json".into())
}

fn main() -> ExitCode {
    let worker = std::thread::Builder::new()
        .name("rtdb-conformance-fixtures".into())
        .stack_size(rtdb_host::process_runtime::WORKER_STACK_BYTES)
        .spawn(|| match run() {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(error) => { eprintln!("{error}"); ExitCode::from(2) }
        });
    match worker {
        Ok(handle) => handle.join().unwrap_or_else(|_| {
            eprintln!("rtdb-conformance-fixtures worker thread panicked");
            ExitCode::from(2)
        }),
        Err(error) => {
            eprintln!("failed to spawn rtdb-conformance-fixtures worker thread: {error}");
            ExitCode::from(2)
        }
    }
}
