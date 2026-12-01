use std::{path::Path, sync::OnceLock};

use crate::point_trace::now_ns;

pub fn start(database: &str) -> Option<u64> {
    static DATABASES: OnceLock<Option<String>> = OnceLock::new();
    DATABASES.get_or_init(|| std::env::var("RTDB_WRITE_PATH_DATABASES").ok())
        .as_deref().filter(|names| names.split(',').any(|name| name == database)).map(|_| now_ns())
}

pub fn record(database: &str, source: i64, stage: &str, at: Option<u64>) {
    if let Some(at) = at {
        eprintln!("RTDB_WRITE_PATH {database} {source} {stage} {at}");
    }
}

pub fn replica_read(database: &str, source: i64, offset: i64, started: Option<u64>) {
    if let Some(started) = started {
        eprintln!("RTDB_WRITE_PATH_REPLICA {database} {source} {offset} {started} {}", now_ns());
    }
}

pub fn journal(path: &Path) -> Option<(&str, &str)> {
    let role = match path.file_name()?.to_str()? {
        "LOG" => "source",
        "REPLICA_LOG" => "replica",
        _ => return None,
    };
    let log_dir = path.parent()?;
    if log_dir.file_name()?.to_str()? != "log" { return None; }
    let database = log_dir.parent()?.file_name()?.to_str()?;
    Some((database, role))
}

#[cfg(test)]
#[test]
fn write_path_trace_classifies_paired_journals_at_their_database() {
    assert_eq!(journal(Path::new("/data/bench_01/log/LOG")), Some(("bench_01", "source")));
    assert_eq!(journal(Path::new("/data/bench_01/log/REPLICA_LOG")), Some(("bench_01", "replica")));
    assert_eq!(journal(Path::new("/data/bench_01/storage/LOG")), None);
}
