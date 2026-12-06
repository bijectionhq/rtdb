//! SHARD-v1 §10 "Differential replay": at N = 1, today's frames, keyring unit names and store units equal those of the
//! build before the SHARD changes, captured as golden fixtures by `rust/crates/testkit/differential/capture_n1.rs` on a
//! checkout of `9ee473557f` (VERIFY-DEBT, SHARD-v1 F11).

use rtdb_testkit::shard::differential::{self, WORKLOADS};

#[tokio::test]
async fn n1_frames_keyring_names_and_units_equal_the_pre_shard_build() {
    let mut differences = Vec::new();
    for workload in WORKLOADS {
        let golden = differential::load(workload.name).unwrap_or_else(|error| {
            panic!("{}: {error}; capture the golden fixtures on {} first (VERIFY-DEBT, SHARD-v1 F11)", workload.name, differential::BASELINE)
        });
        let current = differential::capture(workload).await.unwrap();
        differences.extend(differential::compare(&golden, &current).into_iter().map(|difference| format!("{}: {difference}", workload.name)));
    }
    assert!(differences.is_empty(), "N = 1 differs from {}:\n{}", differential::BASELINE, differences.join("\n"));
}

/// Two captures of one workload by one build agree, so a difference against the baseline is the build's, not noise.
#[tokio::test]
async fn a_capture_is_deterministic() {
    for workload in WORKLOADS {
        let first = differential::capture(workload).await.unwrap();
        let second = differential::capture(workload).await.unwrap();
        let differences = differential::compare(&first, &second);
        assert!(differences.is_empty(), "{}: two captures differ:\n{}", workload.name, differences.join("\n"));
    }
}

#[test]
fn a_pre_shard_frame_unit_name_maps_to_stream_0_ordinal_0_at_its_log_position() {
    let database = "5ea7000000004000800000000000001";
    assert_eq!(
        differential::normalize_unit(&format!("log-records/{database}/{:016x}", 42)),
        differential::normalize_unit(&format!("log-records/{database}/{:08x}/{:016x}/{:08x}", 0, 42, 0)),
    );
    assert_ne!(
        differential::normalize_unit(&format!("log-records/{database}/{:016x}", 42)),
        differential::normalize_unit(&format!("log-records/{database}/{:08x}/{:016x}/{:08x}", 1, 42, 0)),
        "another stream's frame is another unit",
    );
    assert_eq!(differential::normalize_unit("pages/abc"), "pages/abc");
}

/// Writes today's captures to `$RTDB_N1_CURRENT`, to diff by hand against the golden fixtures.
#[tokio::test]
#[ignore = "a diagnostic: run with RTDB_N1_CURRENT set"]
async fn dump_current_captures() {
    let directory = std::env::var("RTDB_N1_CURRENT").expect("RTDB_N1_CURRENT names a directory");
    for workload in WORKLOADS {
        let current = differential::capture(workload).await.unwrap();
        let path = std::path::Path::new(&directory).join(format!("{}.json", workload.name));
        std::fs::write(&path, serde_json::to_string_pretty(&current).unwrap()).unwrap();
    }
}
