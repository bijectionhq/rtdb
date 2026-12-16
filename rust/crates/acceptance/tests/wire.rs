//! End-to-end runs of [`AcceptanceRun`] and [`BlackBoxExecutor`] against launched service processes speaking the
//! pgwire simple query protocol.
//!
//! The service is this test binary re-executed as `fake_rtdb_service`, behind a launcher script that speaks either the
//! acceptance fixture protocol or the `rtdb run` protocol. Its engine keeps one table of text rows:
//! `INSERT a,b` appends a row (fsynced before the acknowledgement when its deployment names a durable directory),
//! `SELECT` answers every row, `SELECT BOOL` answers `true` as a boolean, `FAIL ...` is refused, and `CRASH` exits.

use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rtdb_acceptance::{
    AcceptanceCase, AcceptanceRun, BinaryConfig, BlackBoxExecutor, CaseInput, Launch, ReadyProtocol, RecoveryScenario,
    RunSummary, ServedInput, ServiceLaunch, TestOutcome,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

const FAKE_ARGS: &str = "RTDB_ACCEPTANCE_FAKE_ARGS";

/// A launcher script that re-executes this test binary as `fake_rtdb_service` with the launch's arguments.
fn launcher(directory: &Path) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    let script = directory.join("fake-rtdb");
    let exe = std::env::current_exe().expect("the test binary");
    std::fs::write(
        &script,
        format!(
            "#!/bin/sh\n{FAKE_ARGS}=\"$(printf '%s\\n' \"$@\")\" exec '{}' fake_rtdb_service --exact --ignored --nocapture --test-threads 1\n",
            exe.display()
        ),
    )
    .unwrap();
    std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();
    script
}

fn executor(corpus: &Path, rtdb: PathBuf) -> BlackBoxExecutor {
    BlackBoxExecutor {
        corpus_dir: corpus.to_owned(),
        repo_root: corpus.to_owned(),
        rtdb_binary: rtdb,
        logkeeper_binary: PathBuf::from("unused-logkeeper"),
        ready_timeout: Duration::from_secs(30),
    }
}

fn fixture(binary: PathBuf) -> BinaryConfig {
    BinaryConfig {
        service: ServiceLaunch::PerCase(Launch {
            binary,
            protocol: ReadyProtocol::FixturePort { isolated_databases: 0 },
            ready_timeout: Duration::from_secs(30),
        }),
        case_timeout: Duration::from_secs(30),
    }
}

fn slt_case(name: &str) -> AcceptanceCase {
    AcceptanceCase {
        id: format!("sql/{name}"),
        input: CaseInput::Served(ServedInput::SltScript { relative_path: name.to_owned() }),
    }
}

fn rows(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter().map(|row| row.iter().map(|value| (*value).to_owned()).collect()).collect()
}

async fn run(config: BinaryConfig, executor: BlackBoxExecutor, cases: &[AcceptanceCase]) -> RunSummary {
    AcceptanceRun::new(config, executor, CancellationToken::new()).run(cases, |_| {}).await.expect("the run completes")
}

fn outcome(summary: &RunSummary, id: &str) -> TestOutcome {
    summary.results.iter().find(|result| result.case_id == id).expect("a recorded case").outcome.clone()
}

const PASSING_SCRIPT: &str = "\
hash-threshold 100

statement ok
INSERT 1,alpha

statement ok
INSERT 2,

query IT rowsort
SELECT
----
1
alpha
2
(empty)

query T nosort
SELECT BOOL
----
true

statement error refused
FAIL now

query IT valuesort label-all
SELECT
----
4 values hashing to de59cb5a287194de10ab10f414604a22

onlyif mysql
statement ok
CRASH

skipif xtdb
statement ok
CRASH
";

#[tokio::test]
async fn slt_scripts_run_on_a_fresh_service_per_case_and_report_failing_records() {
    let directory = tempfile::tempdir().unwrap();
    let corpus = directory.path().join("corpus");
    std::fs::create_dir(&corpus).unwrap();
    std::fs::write(corpus.join("passing.test"), PASSING_SCRIPT).unwrap();
    std::fs::write(corpus.join("passing-again.test"), PASSING_SCRIPT).unwrap();
    std::fs::write(
        corpus.join("failing.test"),
        "statement ok\nINSERT 1,alpha\n\nquery IT nosort\nSELECT\n----\n1\nbeta\n\nstatement ok\nFAIL here\n",
    )
    .unwrap();
    let binary = launcher(directory.path());

    let summary = run(
        fixture(binary.clone()),
        executor(&corpus, binary),
        &[slt_case("passing.test"), slt_case("passing-again.test"), slt_case("failing.test")],
    )
    .await;

    assert_eq!(outcome(&summary, "sql/passing.test"), TestOutcome::Pass);
    assert_eq!(outcome(&summary, "sql/passing-again.test"), TestOutcome::Pass, "each case sees a fresh service");
    let TestOutcome::Fail(reason) = outcome(&summary, "sql/failing.test") else { panic!("the script fails") };
    assert!(reason.starts_with("2 of 3 executed records failed"), "{reason}");
    assert!(reason.contains("line 4: expected [\"1\", \"beta\"], got [\"1\", \"alpha\"]"), "{reason}");
    assert!(reason.contains("line 10: 42000: refused: FAIL here"), "{reason}");
}

#[tokio::test]
async fn a_history_scenario_compares_its_rows_in_order() {
    let directory = tempfile::tempdir().unwrap();
    let binary = launcher(directory.path());
    let history = |id: &str, expected: Vec<Vec<String>>| AcceptanceCase {
        id: id.to_owned(),
        input: CaseInput::Served(ServedInput::HistoryScenario {
            statements: vec!["INSERT 1,100".to_owned(), "INSERT 2,200".to_owned()],
            query: "SELECT".to_owned(),
            system_time_from: None,
            expected_rows: expected,
        }),
    };
    let summary = run(
        fixture(binary.clone()),
        executor(directory.path(), binary),
        &[
            history("history/in-order", rows(&[&["1", "100"], &["2", "200"]])),
            history("history/reordered", rows(&[&["2", "200"], &["1", "100"]])),
        ],
    )
    .await;
    assert_eq!(outcome(&summary, "history/in-order"), TestOutcome::Pass);
    assert!(!outcome(&summary, "history/reordered").is_pass());
}

#[tokio::test]
async fn a_service_crash_fails_only_the_case_it_ran() {
    let directory = tempfile::tempdir().unwrap();
    let corpus = directory.path().join("corpus");
    std::fs::create_dir(&corpus).unwrap();
    std::fs::write(corpus.join("crash.test"), "statement ok\nCRASH\n").unwrap();
    std::fs::write(corpus.join("after.test"), "statement ok\nINSERT 1,a\n").unwrap();
    let binary = launcher(directory.path());
    let summary =
        run(fixture(binary.clone()), executor(&corpus, binary), &[slt_case("crash.test"), slt_case("after.test")]).await;
    assert!(!outcome(&summary, "sql/crash.test").is_pass());
    assert_eq!(outcome(&summary, "sql/after.test"), TestOutcome::Pass);
}

fn recovery(id: &str, document: &str) -> AcceptanceCase {
    AcceptanceCase {
        id: id.to_owned(),
        input: CaseInput::Recovery(RecoveryScenario {
            deployment: rtdb_acceptance::RecoveryDeployment::Template(document.to_owned()),
            pre_kill_writes: vec!["INSERT 1,100".to_owned(), "INSERT 2,200".to_owned()],
            post_restart_query: "SELECT".to_owned(),
            expected_rows: rows(&[&["1", "100"], &["2", "200"]]),
        }),
    }
}

#[tokio::test]
async fn recovery_kills_the_process_group_and_restarts_over_the_same_state() {
    let directory = tempfile::tempdir().unwrap();
    let binary = launcher(directory.path());
    let summary = run(
        fixture(directory.path().join("no-fixture-is-launched-for-recovery")),
        executor(directory.path(), binary),
        &[
            recovery("recovery/durable", "directory: {state}/cell\n"),
            recovery("recovery/volatile", "volatile: {state}/cell\n"),
        ],
    )
    .await;
    assert_eq!(outcome(&summary, "recovery/durable"), TestOutcome::Pass);
    let TestOutcome::Fail(reason) = outcome(&summary, "recovery/volatile") else { panic!("a volatile service loses rows") };
    assert!(reason.contains("expected rows [[\"1\", \"100\"], [\"2\", \"200\"]], got []"), "{reason}");
}

#[tokio::test]
async fn a_recovery_binary_that_never_serves_fails_the_case() {
    let directory = tempfile::tempdir().unwrap();
    let summary = run(
        fixture(directory.path().join("unused")),
        executor(directory.path(), directory.path().join("missing-rtdb")),
        &[recovery("recovery/missing", "directory: {state}\n")],
    )
    .await;
    assert!(matches!(outcome(&summary, "recovery/missing"), TestOutcome::Fail(reason) if reason.contains("missing-rtdb")));
}

/// The fake RTDB service; a no-op unless a launcher script started it.
#[test]
#[ignore = "runs only as the service a launcher script starts"]
fn fake_rtdb_service() {
    let Ok(arguments) = std::env::var(FAKE_ARGS) else { return };
    let arguments: Vec<String> = arguments.lines().map(str::to_owned).collect();
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(serve(arguments));
}

async fn serve(arguments: Vec<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (journal, ready, receipt) = match arguments.as_slice() {
        [ready, _isolated] => (None, PathBuf::from(ready), port.to_string()),
        [run, flag, config, ready_flag, ready, stdin_flag]
            if run == "run" && flag == "--config" && ready_flag == "--ready-file" && stdin_flag == "--parent-stdin" =>
        {
            std::thread::spawn(|| {
                let _ = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
                std::process::exit(0);
            });
            let document = std::fs::read_to_string(config).unwrap();
            let journal = document.lines().find_map(|line| line.strip_prefix("directory: ")).map(|directory| {
                std::fs::create_dir_all(directory).unwrap();
                Path::new(directory).join("journal")
            });
            (journal, PathBuf::from(ready), format!("{{\"format\":3,\"localPgwire\":\"127.0.0.1:{port}\",\"localGrpc\":null}}\n"))
        }
        other => panic!("unexpected launch arguments {other:?}"),
    };
    let rows: Vec<Vec<String>> = journal
        .as_ref()
        .and_then(|journal| std::fs::read_to_string(journal).ok())
        .map(|text| text.lines().map(|line| line.split(',').map(str::to_owned).collect()).collect())
        .unwrap_or_default();
    let staged = ready.with_extension("staged");
    std::fs::write(&staged, receipt).unwrap();
    std::fs::rename(&staged, &ready).unwrap();

    let state = std::sync::Arc::new(tokio::sync::Mutex::new((rows, journal)));
    loop {
        let (stream, _) = listener.accept().await.unwrap();
        let state = state.clone();
        tokio::spawn(async move {
            let _ = session(stream, state).await;
        });
    }
}

type State = std::sync::Arc<tokio::sync::Mutex<(Vec<Vec<String>>, Option<PathBuf>)>>;

async fn session(mut stream: TcpStream, state: State) -> std::io::Result<()> {
    let length = stream.read_i32().await?;
    let mut startup = vec![0; usize::try_from(length).unwrap() - 4];
    stream.read_exact(&mut startup).await?;
    let mut out = Vec::new();
    message(&mut out, b'R', &0i32.to_be_bytes());
    message(&mut out, b'Z', b"I");
    stream.write_all(&out).await?;
    loop {
        let tag = stream.read_u8().await?;
        let length = stream.read_i32().await?;
        let mut body = vec![0; usize::try_from(length).unwrap() - 4];
        stream.read_exact(&mut body).await?;
        if tag == b'X' {
            return Ok(());
        }
        let sql = String::from_utf8(body[..body.len() - 1].to_vec()).unwrap();
        let mut out = Vec::new();
        answer(&sql, &state, &mut out).await;
        message(&mut out, b'Z', b"I");
        stream.write_all(&out).await?;
    }
}

async fn answer(sql: &str, state: &State, out: &mut Vec<u8>) {
    let mut state = state.lock().await;
    let (rows, journal) = &mut *state;
    if let Some(values) = sql.strip_prefix("INSERT ") {
        if let Some(journal) = journal {
            let mut file = std::fs::OpenOptions::new().create(true).append(true).open(journal).unwrap();
            writeln!(file, "{values}").unwrap();
            file.sync_all().unwrap();
        }
        rows.push(values.split(',').map(str::to_owned).collect());
        message(out, b'C', b"INSERT 0 1\0");
    } else if sql == "SELECT BOOL" {
        description(out, &[16]);
        data_row(out, &[Some("t")]);
        message(out, b'C', b"SELECT 1\0");
    } else if sql == "SELECT" {
        let width = rows.first().map_or(0, Vec::len);
        description(out, &vec![25; width]);
        for row in rows.iter() {
            data_row(out, &row.iter().map(|value| Some(value.as_str())).collect::<Vec<_>>());
        }
        message(out, b'C', format!("SELECT {}\0", rows.len()).as_bytes());
    } else if sql == "CRASH" {
        std::process::exit(7);
    } else {
        let mut error = Vec::new();
        for (field, value) in [(b'S', "ERROR"), (b'C', "42000"), (b'M', &format!("refused: {sql}"))] {
            error.push(field);
            error.extend_from_slice(value.as_bytes());
            error.push(0);
        }
        error.push(0);
        message(out, b'E', &error);
    }
}

fn description(out: &mut Vec<u8>, oids: &[u32]) {
    let mut body = i16::try_from(oids.len()).unwrap().to_be_bytes().to_vec();
    for (index, oid) in oids.iter().enumerate() {
        body.extend_from_slice(format!("c{index}\0").as_bytes());
        body.extend_from_slice(&0i32.to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
        body.extend_from_slice(&oid.to_be_bytes());
        body.extend_from_slice(&(-1i16).to_be_bytes());
        body.extend_from_slice(&(-1i32).to_be_bytes());
        body.extend_from_slice(&0i16.to_be_bytes());
    }
    message(out, b'T', &body);
}

fn data_row(out: &mut Vec<u8>, values: &[Option<&str>]) {
    let mut body = i16::try_from(values.len()).unwrap().to_be_bytes().to_vec();
    for value in values {
        match value {
            Some(value) => {
                body.extend_from_slice(&i32::try_from(value.len()).unwrap().to_be_bytes());
                body.extend_from_slice(value.as_bytes());
            }
            None => body.extend_from_slice(&(-1i32).to_be_bytes()),
        }
    }
    message(out, b'D', &body);
}

fn message(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
    out.push(tag);
    out.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
    out.extend_from_slice(body);
}
