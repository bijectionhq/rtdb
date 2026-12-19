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
    let snapshot = metrics.take().report();
    let report = &snapshot["fields"];
    for field in ["admission_us", "submit_us", "resolve_us", "decide_us", "write_cut_us", "residency_us",
                  "queue_us", "offer_to_reply_us", "fresh_cut_us", "head_barrier_us"] {
        assert!(report[field]["count"].as_u64().unwrap_or_default() >= 1, "{field} missing from {report}");
    }
    assert!(!report.to_string().contains("secret"));
    assert!(!report.to_string().contains("confidential_table"));
    drop(client);
    running.stop().await;
}

#[test]
fn fixed_table_weights_bursts_by_elapsed_time_and_counts_each_landing_once() {
    let metrics = commit_metrics::CommitMetrics::default();
    let mut round = commit_metrics::Fields::default();
    tracing::subscriber::with_default(metrics.clone(), || {
        tracing::debug!(target: "rtdb::writer::burst", group_size = 99u64, pipeline_depth = 8u64, prepare_us = 5u64);
        tracing::debug!(target: "rtdb::writer::burst", group_size = 99u64, pipeline_depth = 8u64);
        tracing::debug!(target: "rtdb::writer::burst", group_size = 4u64, pipeline_depth = 2u64,
            batches_in_flight = 0u64, send_to_land_us = 9.5f64);
        tracing::debug!(target: "rtdb::writer::burst", group_size = 99u64, publish_us = 1u64);
        tracing::debug!(target: "rtdb::writer::burst", burst_us = 10u64, staging_us = 4u64, quorum_wait_us = 5u64,
            capacity_wait_us = 1u64, peak_in_flight = 1u64, pipeline_depth = 2u64, blocked_us = 4u64,
            groups_sent = 1u64, writes_sent = 4u64, flight_us = 6u64, admitted = 5u64, secret = 99u64);
        tracing::debug!(target: "rtdb::writer::commit", refresh_block_us = 17u64);
        tracing::debug!(target: "rtdb::writer::commit", prepared_witnesses = 1u64);
        tracing::debug!(target: "rtdb::writer::commit", consumed_witnesses = 1u64);
        tracing::debug!(target: "rtdb::writer::commit", deferred_writes = 4u64, repaired_preparations = 1u64,
            retained_preparations = 3u64, refresh_stamp_requests = 1u64, missing_read_keys = 2u64);
        let first = metrics.take();
        round.merge(&first);
        assert_eq!(first.report()["writer"]["writes_per_group"], 4.0);
        tracing::debug!(target: "rtdb::writer::burst", pipeline_depth = 4u64, burst_us = 30u64,
            staging_us = 6u64, quorum_wait_us = 19u64, capacity_wait_us = 3u64, peak_in_flight = 3u64,
            blocked_us = 5u64, groups_sent = 3u64, writes_sent = 6u64, flight_us = 64u64, admitted = 7u64);
        round.merge(&metrics.take());
    });
    let report = round.report();
    let fields = &report["fields"];
    assert_eq!(fields["group_size"]["count"], 1);
    assert_eq!(fields["group_size"]["mean"], 4.0);
    assert_eq!(fields["pipeline_depth"]["count"], 1);
    assert_eq!(fields["burst_pipeline_depth"]["count"], 2);
    assert_eq!(fields["admitted"]["sum"], 12.0);
    assert_eq!(fields["prepared_witnesses"]["sum"], 1.0);
    assert_eq!(fields["consumed_witnesses"]["sum"], 1.0);
    assert_eq!(fields["deferred_writes"]["sum"], 4.0);
    assert_eq!(fields["retained_preparations"]["sum"], 3.0);
    assert_eq!(fields["repaired_preparations"]["sum"], 1.0);
    assert_eq!(fields["refresh_stamp_requests"]["sum"], 1.0);
    assert_eq!(fields["missing_read_keys"]["sum"], 2.0);
    assert!(fields.get("secret").is_none());
    assert_eq!(report["writer"], serde_json::json!({
        "writes_per_group": 2.5, "mean_in_flight": 1.75, "pipeline_occupancy": 0.5,
        "peak_in_flight": 3.0, "staging_fraction": 0.25, "quorum_wait_fraction": 0.6,
        "refresh_waits": 1, "longest_refresh_wait_us": 17.0,
        "capacity_wait_fraction": 0.1, "longest_stage_us": 5.0,
    }));
    assert!(report["keeper"]["groups_per_sync"].is_null());
    assert_eq!(metrics.take().report()["fields"], serde_json::json!({}));
}

#[test]
fn fixed_table_distinguishes_unbounded_depth_and_missing_denominators_from_zero() {
    let metrics = commit_metrics::CommitMetrics::default();
    tracing::subscriber::with_default(metrics.clone(), || {
        tracing::debug!(target: "rtdb::writer::burst", burst_us = 0u64, pipeline_depth = 2u64,
            groups_sent = 0u64, writes_sent = 0u64, flight_us = 0u64);
        let empty = metrics.take().report();
        for key in ["writes_per_group", "mean_in_flight", "pipeline_occupancy"] {
            assert!(empty["writer"][key].is_null());
        }
        for depth in [1u64, 0] {
            tracing::debug!(target: "rtdb::writer::burst", burst_us = 10u64, pipeline_depth = depth, flight_us = 0u64);
        }
        let mixed = metrics.take().report();
        assert_eq!(mixed["writer"]["mean_in_flight"], 0.0);
        assert!(mixed["writer"]["pipeline_occupancy"].is_null());
    });
}

#[test]
fn wal_intervals_weight_sync_time_and_exclude_maintenance_from_append_grouping() {
    let mut round = commit_metrics::Fields::default();
    let mut maintenance = commit_metrics::Fields::default();
    maintenance.wal(rtdb_log::memory::WalSyncTotals { syncs: 2, elapsed_ns: 8_000, ..Default::default() });
    assert!(maintenance.report()["keeper"]["groups_per_sync"].is_null());
    round.merge(&maintenance);
    let mut writes = commit_metrics::Fields::default();
    writes.wal(rtdb_log::memory::WalSyncTotals {
        syncs: 1, elapsed_ns: 1_000, groups: 3, records: 5, append_syncs: 1, failures: 0,
    });
    round.merge(&writes);
    assert_eq!(round.report()["keeper"], serde_json::json!({
        "physical_syncs": 3.0, "sync_us": 3.0, "append_syncs": 1.0,
        "groups_per_sync": 3.0, "records_per_sync": 5.0, "failures": 0.0,
    }));
}

#[tokio::test]
async fn placed_profile_uses_a_shared_adaptive_window_at_the_actual_keeper_depth() {
    let cell = fixtures::hosted_cell::HostedCell::placed(rtdb_effects::system::wall());
    let logs = cell.logs();
    let a = logs.observer(uuid::Uuid::from_u128(1));
    let b = logs.observer(uuid::Uuid::from_u128(2));
    let controller = a.append_capacity().unwrap();
    assert!(std::sync::Arc::ptr_eq(controller, b.append_capacity().unwrap()));
    assert_eq!(controller.pipeline_depth().get(), logs.handle(1).config().pipeline_depth);
    assert_eq!(controller.in_flight_byte_budget(), rtdb_log::append_capacity::MIN_INFLIGHT_BYTES);
}
