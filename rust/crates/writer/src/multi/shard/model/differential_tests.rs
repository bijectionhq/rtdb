//! SHARD-v1 §10 "Differential replay": the N = 1 frames, keyring unit names and store units, held against golden fixtures
//! (`rust/crates/writer/tests/fixtures/shard-n1`), and the structural N = 1 law, which needs no fixture.
//!
//! The fixtures are a FROZEN GOLDEN of N = 1 bytes (SHARD design ruling on Q2, 2026-12-08). Verify-n1b established
//! pre-SHARD equality on 2026-12-07 (`5571cbfb42`), against `1a6f6bab45` with the ports of the two later non-SHARD
//! commits that change N = 1 bytes (`differential::BASELINE_PORTS`). Since then, Pass B's section families and the
//! per-family `SchemaId` have changed the bytes on purpose. Capturing them means running a build, which waits for the
//! final build pass. In that pass the fixtures are re-captured from main at N = 1 (VERIFY-DEBT: `RTDB_N1_CURRENT=<dir>
//! cargo test --locked -p rtdb-writer --lib multi::shard::model::differential_tests::dump_current_captures -- --ignored`,
//! then copy them in). From then on they change only in an explicit commit that names the format change it absorbs, for
//! example "re-capture: pass B sections".

use super::differential::{self, WORKLOADS};

#[tokio::test]
async fn n1_frames_keyring_names_and_units_equal_the_pre_shard_build() {
    let mut differences = Vec::new();
    for workload in WORKLOADS {
        let golden = differential::load(workload.name).unwrap_or_else(|error| {
            panic!("{}: {error}; capture the golden fixtures on {} first (VERIFY-DEBT, SHARD-v1 F11)", workload.name, differential::BASELINE)
        });
        let current = differential::capture_stable(workload).await.unwrap();
        differences.extend(differential::compare(&golden, &current).into_iter().map(|difference| format!("{}: {difference}", workload.name)));
    }
    assert!(differences.is_empty(), "N = 1 differs from {}:\n{}", differential::BASELINE, differences.join("\n"));
}

/// The structural N = 1 law: at N = 1 no frame carries a stream tag, a version offset, an ordinal or a shard epoch; no
/// frame is a marker on another shard's stream; no record is one of the multi-shard protocol's (`Slot`, `Settle`, `Apply`,
/// `Void`, `Place`, `Prepare`, `Stream`, `VersionLease`, `Adopted`); no root lists shard roots; no frame carries an
/// `IdleMarker` section, so no A7 idle marker is written on any stream (`is_idle_marker` reads that section alone, so
/// the park and seal-tip beacons and every `TxBatch` entry are never taken for one), and no frame admits the
/// `IdleMarker` schema (it is admitted at a database's first shard, never at an open); and every `Beacon` is a genesis
/// frame, a sections entry's carrier, or an untimed control beacon on home's stream (see `differential::n1_structure`).
/// It holds for every workload, the parked one whose root is published among them, whatever the bytes.
#[tokio::test]
async fn n1_writes_nothing_of_the_multi_shard_protocol() {
    let mut broken = Vec::new();
    for workload in WORKLOADS {
        broken.extend(differential::n1_structure(workload).await.unwrap().into_iter().map(|law| format!("{}: {law}", workload.name)));
    }
    assert!(broken.is_empty(), "N = 1 writes the multi-shard protocol:\n{}", broken.join("\n"));
}

/// Two stable captures of one workload by one build agree, so a difference against the baseline is the build's, not
/// noise; a workload that never parks draws nothing at random, so nothing of it is masked.
#[tokio::test]
async fn a_capture_is_deterministic() {
    for workload in WORKLOADS {
        let first = differential::capture_stable(workload).await.unwrap();
        let second = differential::capture_stable(workload).await.unwrap();
        let differences = differential::compare(&first, &second);
        assert!(differences.is_empty(), "{}: two captures differ:\n{}", workload.name, differences.join("\n"));
        if !workload.writes.iter().any(|write| matches!(write, differential::Write::Park)) {
            assert_eq!(first, differential::capture(workload).await.unwrap(), "{}: a capture masked a byte", workload.name);
        }
    }
}

/// The parked workload leaves store units, so the unit comparison has something to compare.
#[tokio::test]
async fn the_parked_workload_leaves_data_files_and_catalog_pages() {
    let workload = WORKLOADS.iter().find(|workload| workload.name == "parked-store-units").unwrap();
    let capture = differential::capture_stable(workload).await.unwrap();
    let names: Vec<&str> = capture["units"].as_array().unwrap().iter().map(|unit| unit["name"].as_str().unwrap()).collect();
    assert!(names.iter().any(|name| name.starts_with("~objects/*/")), "{names:?}");
    assert!(names.iter().any(|name| name.starts_with("catalog/")), "{names:?}");
}

/// Masking takes exactly the bytes that differ between runs, and a random name part only.
#[test]
fn stabilise_masks_what_differs_between_runs_and_nothing_else() {
    use serde_json::json;

    let run = |plaintext: &str, object: &str| json!({
        "baseline": differential::BASELINE, "requests": [], "units": [{ "name": format!("~objects/{object}/00"), "plaintext": "aabb" }],
        "frames": [{ "lsn": 1, "kind": "Control", "plaintext": plaintext }],
    });
    let stable = differential::stabilise(&[
        run("0011ff", "57a741a50b0640c4b955fbbcbcb538f9"), run("0012ff", "ad54da75772b453dbb9f6b90557a3dfc"),
    ]).unwrap();
    assert_eq!(stable["frames"][0]["plaintext"], json!("00xxff"));
    assert_eq!(stable["units"][0], json!({ "name": "~objects/*/00", "plaintext": "aabb" }));
    assert!(differential::stabilise(&[run("0011", "57a741a50b0640c4b955fbbcbcb538f9"), run("001122", "57a741a50b0640c4b955fbbcbcb538f9")]).is_err());
    assert_eq!(differential::stable_name("catalog/db/c000000000000006-b5f9dc94402a7be02848d07f3c5461ce2ab52b99fe774cc81dba0f12d670185b"),
        "catalog/db/c000000000000006-*");
    assert_eq!(differential::stable_name("catalog/db/8000000000000002"), "catalog/db/8000000000000002");
    // A masked byte agrees only with a masked byte.
    let capture = |plaintext: &str| json!({ "baseline": differential::BASELINE, "ports": differential::BASELINE_PORTS, "requests": [],
        "frames": [{ "lsn": 1, "kind": "Control", "plaintext": plaintext, "stream": 0, "offset": 0, "ordinal": 0 }], "units": [] });
    assert!(differential::compare(&capture("00xxff"), &capture("00xxff")).is_empty());
    assert!(!differential::compare(&capture("00xxff"), &capture("0011ff")).is_empty());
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
        let current = differential::capture_stable(workload).await.unwrap();
        let path = std::path::Path::new(&directory).join(format!("{}.json", workload.name));
        std::fs::write(&path, serde_json::to_string_pretty(&current).unwrap()).unwrap();
    }
}

/// Home's catalog id is the database's own, so at N = 1 every store unit keeps its name; another shard's catalog id
/// is another, so its units never collide with home's.
#[test]
fn home_s_catalog_id_is_the_database_s_own_so_n1_unit_names_keep_their_bytes() {
    use rtdb_budget::kernel::DatabaseId;
    use rtdb_fold_persisted::catalog::{catalog_id, database_id, shard_catalog_id};
    use rtdb_format::log_record::shard::ShardId;

    let id = DatabaseId([3; 32]);
    assert_eq!(shard_catalog_id(id, ShardId::HOME), id);
    assert_ne!(shard_catalog_id(id, ShardId(1)), id);
    assert_ne!(shard_catalog_id(id, ShardId(1)), shard_catalog_id(id, ShardId(2)));
    assert_eq!(catalog_id(differential::DATABASE, ShardId::HOME), database_id(differential::DATABASE));
}

/// At N = 1 a current frame off home's stream or away from its log position is a difference, whatever the baseline.
#[test]
fn compare_flags_a_frame_that_is_not_home_s_at_its_log_position() {
    use serde_json::json;

    let frame = |offset: i64, stream: u32| json!({
        "lsn": 1, "kind": "Batch", "recorded_micros": 7, "plaintext": "00", "unit": "log-records/db/0000000000000001",
        "stream": stream, "offset": offset, "ordinal": 0,
    });
    let capture = |frame: serde_json::Value| json!({
        "baseline": differential::BASELINE, "ports": differential::BASELINE_PORTS, "requests": [], "frames": [frame], "units": [],
    });
    assert!(differential::compare(&capture(frame(0, 0)), &capture(frame(0, 0))).is_empty());
    let shifted = differential::compare(&capture(frame(0, 0)), &capture(frame(-1, 0)));
    assert!(shifted.iter().any(|difference| difference.contains("offset is -1")), "{shifted:?}");
    let other = differential::compare(&capture(frame(0, 0)), &capture(frame(0, 1)));
    assert!(other.iter().any(|difference| difference.contains("stream is 1")), "{other:?}");
}
