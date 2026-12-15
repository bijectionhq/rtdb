//! This binary owns its tracing subscriber so parallel wire tests cannot register its callsites first.
#![recursion_limit = "256"]

mod fixtures;
#[path = "wire_support/mod.rs"]
mod support;
#[path = "wire_support/commit_metrics.rs"]
mod commit_metrics;

use rtdb_pgwire::ServerConfig;
use support::{Client, Running, rows, tags};

#[tokio::test]
async fn commit_timings_cover_session_and_writer_without_recording_user_data() {
    let metrics = commit_metrics::CommitMetrics::install();
    let running = Running::start(ServerConfig::default(), None).await;
    let mut client = Client::connect(&running.server, None).await;
    assert_eq!(tags(&client.query("INSERT INTO confidential_table (_id, v) VALUES (1, 'secret')").await), b"CZ");
    assert_eq!(rows(&client.query("SELECT v FROM confidential_table").await), [vec![Some(b"secret".to_vec())]]);
    let report = metrics.take();
    for field in ["admission_us", "submit_us", "resolve_us", "decide_us", "write_cut_us", "residency_us",
                  "queue_us", "offer_to_reply_us", "fresh_cut_us", "head_barrier_us"] {
        assert!(report[field]["count"].as_u64().unwrap_or_default() >= 1, "{field} missing from {report}");
    }
    assert!(!report.to_string().contains("secret"));
    assert!(!report.to_string().contains("confidential_table"));
    drop(client);
    running.stop().await;
}
