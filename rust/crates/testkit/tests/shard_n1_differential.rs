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

/// Home's catalog id is the database's own, so at N = 1 every store unit keeps its name; another shard's catalog id
/// is another, so its units never collide with home's.
#[test]
fn home_s_catalog_id_is_the_database_s_own_so_n1_unit_names_keep_their_bytes() {
    use rtdb_budget::kernel::DatabaseId;
    use rtdb_fold_persisted::pages::{catalog_id, database_id, shard_catalog_id};
    use rtdb_format::log_record::shard::ShardId;

    let id = DatabaseId([3; 32]);
    assert_eq!(shard_catalog_id(id, ShardId::HOME), id);
    assert_ne!(shard_catalog_id(id, ShardId(1)), id);
    assert_ne!(shard_catalog_id(id, ShardId(1)), shard_catalog_id(id, ShardId(2)));
    assert_eq!(catalog_id(differential::DATABASE, ShardId::HOME), database_id(differential::DATABASE));
}

/// A `FormatFloor` the baseline wrote at its format version agrees with today's at the current one, and no other
/// change of its bytes does.
#[test]
fn a_format_version_bump_is_not_a_plaintext_difference() {
    use rtdb_format::log_record::Record;

    let before = differential::BASELINE_FORMAT_VERSION;
    let now = u64::from(rtdb_format::FORMAT_VERSION);
    let floor = |version| differential::hex(&Record::FormatFloor { version }.encode().unwrap());
    assert!(differential::same_but_format_version(&floor(before), &floor(now), before, now));
    assert!(!differential::same_but_format_version(&floor(before), &floor(now + 1), before, now));
    assert!(!differential::same_but_format_version(&floor(before + 1), &floor(now), before, now));
    let unit = |version: u64| differential::hex(&[b"page".as_slice(), version.to_be_bytes().as_slice(), b"tail".as_slice()].concat());
    assert!(differential::same_but_format_version(&unit(before), &unit(now), before, now));
}

/// At N = 1 a current frame off home's stream or away from its log position is a difference, whatever the baseline.
#[test]
fn compare_flags_a_frame_that_is_not_home_s_at_its_log_position() {
    use serde_json::json;

    let frame = |offset: i64, stream: u32| json!({
        "lsn": 1, "kind": "Batch", "recorded_micros": 7, "plaintext": "00", "unit": "log-records/db/0000000000000001",
        "stream": stream, "offset": offset, "ordinal": 0,
    });
    let capture = |frame: serde_json::Value| json!({ "baseline": differential::BASELINE, "requests": [], "frames": [frame], "units": [] });
    assert!(differential::compare(&capture(frame(0, 0)), &capture(frame(0, 0))).is_empty());
    let shifted = differential::compare(&capture(frame(0, 0)), &capture(frame(-1, 0)));
    assert!(shifted.iter().any(|difference| difference.contains("offset is -1")), "{shifted:?}");
    let other = differential::compare(&capture(frame(0, 0)), &capture(frame(0, 1)));
    assert!(other.iter().any(|difference| difference.contains("stream is 1")), "{other:?}");
}
