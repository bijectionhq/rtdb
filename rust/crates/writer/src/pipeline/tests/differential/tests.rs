//! SHARD-v1 §10 "Differential replay": the N = 1 frames, keyring unit names and store units, held against golden fixtures
//! (`rust/crates/writer/tests/fixtures/shard-n1`), and the structural N = 1 law, which needs no fixture.
//!
//! The fixtures record `differential::BASELINE`.
//! Use `RTDB_N1_CURRENT=<dir> cargo test --locked -p rtdb-writer --lib a_capture_is_deterministic` for an authorized capture.
//! It stores no capture whose bytes differ from the fixture's under the same fold encoder.
//! The recapture commit records the format changes it incorporates.

use rtdb_storage_encoding::coord::HOME_OWNER;
use crate::pipeline::tests::differential::{self, WIDER, WORKLOADS, Workload};

#[tokio::test]
async fn n1_frames_keyring_names_and_units_equal_the_qualified_golden() { equal_their_golden(WORKLOADS).await; }

#[tokio::test]
async fn typed_erased_and_restored_n1_frames_equal_their_golden() { equal_their_golden(WIDER).await; }

async fn equal_their_golden(workloads: &[Workload]) {
    let mut differences = Vec::new();
    for workload in workloads {
        let golden = differential::load(workload.name).unwrap_or_else(|error| {
            panic!("{}: {error}; capture the golden fixtures on {} first (VERIFY-DEBT, SHARD-v1 F11)", workload.name, differential::BASELINE)
        });
        let current = differential::capture_stable(workload).await.unwrap();
        assert!(current["frames"].as_array().unwrap().iter().all(|frame| frame["kind"] != "Idle"));
        differences.extend(differential::compare(&golden, &current).into_iter().map(|difference| format!("{}: {difference}", workload.name)));
    }
    assert!(differences.is_empty(), "N = 1 differs from {}:\n{}", differential::BASELINE, differences.join("\n"));
}

/// The structural N = 1 law: at N = 1 no frame carries a stream tag, a version offset, an ordinal or a shard epoch; no
/// frame is a marker on another shard's stream; no record is one of the multi-shard protocol's (`Xact`, `Copy`,
/// `Place`, `Prepare`, `Stream`, `Mark`, `Adopted`); no root lists shard roots; no frame admits the placement map's
/// schema (it is admitted at a database's first shard, never at an open); and every `Beacon` is a genesis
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
/// noise; a plain workload that never parks draws nothing at random, so nothing of it is masked.
#[tokio::test]
async fn a_capture_is_deterministic() {
    captures_agree(WORKLOADS).await;
    for workload in WORKLOADS {
        if !workload.writes.iter().any(|write| matches!(write, differential::Write::Park)) {
            let (stable, plain) = (differential::capture_stable(workload).await.unwrap(), differential::capture(workload).await.unwrap());
            assert_eq!(stable, plain, "{}: a capture masked a byte", workload.name);
        }
    }
}

#[tokio::test]
async fn a_capture_is_deterministic_for_typed_erased_and_restored_rows() { captures_agree(WIDER).await; }

/// Compares two captures of each workload, and stores one where `RTDB_N1_CURRENT` asks for it and the fixture may be replaced.
async fn captures_agree(workloads: &[Workload]) {
    let output = std::env::var_os("RTDB_N1_CURRENT").map(std::path::PathBuf::from);
    for workload in workloads {
        let first = differential::capture_stable(workload).await.unwrap();
        let second = differential::capture_stable(workload).await.unwrap();
        let differences = differential::compare(&first, &second);
        assert!(differences.is_empty(), "{}: two captures differ:\n{}", workload.name, differences.join("\n"));
        if let Some(output) = &output {
            if let Ok(golden) = differential::load(workload.name) {
                differential::may_replace(&golden, &first).unwrap_or_else(|refused| panic!("{}: {refused}", workload.name));
            }
            let path = output.join(format!("{}.json", workload.name));
            std::fs::write(path, serde_json::to_string_pretty(&first).unwrap()).unwrap();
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
    let capture = |plaintext: &str| json!({ "baseline": differential::BASELINE, "encoder": 1, "ports": differential::BASELINE_PORTS, "requests": [],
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

/// At N = 1 a current frame off home's stream or away from its log position is a difference, whatever the baseline.
#[test]
fn compare_flags_a_frame_that_is_not_home_s_at_its_log_position() {
    use serde_json::json;

    let frame = |offset: i64, stream: u32| json!({
        "lsn": 1, "kind": "Batch", "recorded_micros": 7, "plaintext": "00", "unit": "log-records/db/0000000000000001",
        "stream": stream, "offset": offset, "ordinal": 0,
    });
    let capture = |frame: serde_json::Value| json!({
        "baseline": differential::BASELINE, "encoder": 1, "ports": differential::BASELINE_PORTS, "requests": [], "frames": [frame], "units": [],
    });
    assert!(differential::compare(&capture(frame(0, 0)), &capture(frame(0, 0))).is_empty());
    let shifted = differential::compare(&capture(frame(0, 0)), &capture(frame(-1, 0)));
    assert!(shifted.iter().any(|difference| difference.contains("offset is -1")), "{shifted:?}");
    let other = differential::compare(&capture(frame(0, 0)), &capture(frame(0, 1)));
    assert!(other.iter().any(|difference| difference.contains("stream is 1")), "{other:?}");
}

/// A fold that writes other bytes needs another number, or a node would open a log that it folds otherwise.
#[test]
fn other_bytes_under_the_number_of_the_fixture_are_refused() {
    use serde_json::json;

    let capture = |encoder: u64, plaintext: &str| json!({
        "baseline": differential::BASELINE, "encoder": encoder, "ports": differential::BASELINE_PORTS, "requests": [], "units": [],
        "frames": [{ "lsn": 1, "kind": "Control", "plaintext": plaintext, "stream": 0, "offset": 0, "ordinal": 0 }],
    });
    let golden = capture(4, "00");
    assert!(differential::compare(&golden, &capture(4, "00")).is_empty() && differential::may_replace(&golden, &capture(4, "00")).is_ok());

    assert!(differential::may_replace(&golden, &capture(4, "01")).unwrap_err().contains("advance FOLD_ENCODER"));
    assert!(differential::compare(&golden, &capture(4, "01")).iter().any(|said| said.contains("advance FOLD_ENCODER")));

    let advanced = differential::compare(&golden, &capture(5, "01"));
    assert!(advanced.iter().any(|said| said.contains("capture it again")) && !advanced.iter().any(|said| said.contains("advance FOLD_ENCODER")));
    assert!(differential::may_replace(&golden, &capture(5, "01")).is_ok());
    assert!(!differential::compare(&golden, &capture(5, "00")).is_empty(), "the fixture names the number of this build");
}
