//! The N = 1 golden-fixture capture tool (SHARD-v1 §10 "Differential replay", F11).
//!
//! It is written against the crate layout of `1a6f6bab45`, the parent of the first SHARD commit `f5fd092042`, so it is
//! not compiled in this tree. That checkout does not build as it stands: `baseline-1a6f6bab45.patch` here is the
//! compile-only repair it needs (the library halves of the later `fix(build)` commits 6847e9dfdc, f16e64d67d, 386c13ee4e
//! and 067e093180, plus a handful of imports and visibilities), and `logkeeper-827288c9.patch` the two imports its
//! Logkeeper pin lacks (`FeedKey` and `Cut` in `contract/src/verify.rs`) and the `FaultLog::retire_unborn` pass-through.
//! Neither touches a frame, a unit or a request.
//!
//! `baseline-ports-490599fcea-9199ae8352.patch`, applied after the repair, ports the two later commits that are not
//! SHARD's but change N = 1 bytes, so that the differential isolates SHARD:
//!
//! - `490599fcea`: a created database's first wake writes a `Created { database, history, writer_epoch }` birth record
//!   (wire tag 52) as its log's first frame, which moves every later log position up by one. The port writes the record
//!   and folds it as a no-op; it leaves out the header's birth tag, the scoped birth register and the adapter evidence,
//!   which no captured byte shows (the comparison reads a frame header's kind and recorded time only).
//! - `9199ae8352`: each resolved transaction records its batch's keeper-witnessed `commit_ts` after `admitted_at`; an
//!   ordered decision takes it from the keepers' witnessed time (`keeper_time().upper`). The baseline has no census
//!   moments, so the port leaves out the `max` with the census moment time, and the paths this capture never takes
//!   (store, adapter, scan) record the cut's system time.
//!
//! To capture:
//!
//! ```text
//! git -C <rtdb> worktree add --detach /tmp/rtdb-n1-baseline 1a6f6bab45
//! git -C /tmp/rtdb-n1-baseline apply <this tree>/rust/crates/writer/differential/baseline-1a6f6bab45.patch
//! git -C /tmp/rtdb-n1-baseline apply <this tree>/rust/crates/writer/differential/baseline-ports-490599fcea-9199ae8352.patch
//! git clone <logkeeper> /tmp/lk-n1-baseline && git -C /tmp/lk-n1-baseline checkout 827288c9
//! git -C /tmp/lk-n1-baseline apply <this tree>/rust/crates/writer/differential/logkeeper-827288c9.patch
//! # add a [patch."https://github.com/bijectionhq/logkeeper.git"] section pointing every logkeeper crate at /tmp/lk-n1-baseline
//! mkdir -p /tmp/rtdb-n1-baseline/rust/crates/testkit/tests
//! cp rust/crates/writer/differential/capture_n1.rs /tmp/rtdb-n1-baseline/rust/crates/testkit/tests/capture_n1.rs
//! cd /tmp/rtdb-n1-baseline/rust
//! RTDB_N1_FIXTURES=<this tree>/rust/crates/writer/tests/fixtures/shard-n1 \
//!     cargo test -p rtdb-testkit --test capture_n1 -- --ignored --nocapture
//! ```
//!
//! The workloads below are a copy of `rtdb_writer::multi::shard::model::differential::WORKLOADS`; the comparison checks that the
//! recorded request streams agree, so a drift between the copies fails it. Each fixture records, per workload: the
//! request stream; every committed frame's log position, kind, recorded time, opened plaintext and keyring unit name
//! (`log-records/{db}/{lsn:016x}` in this build); every store unit's name and opened plaintext; and the build's
//! `FORMAT_VERSION` (171 at the baseline), so the comparison can tell a format-version bump from any other change.
//! A workload runs `RUNS` times and is recorded `stabilise`d: what a run draws at random (a flush cut's producer id, a
//! salted catalog page digest, and the bytes that hold or hash them) is masked, the same way on both builds.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use logkeeper_contract::Lsn;
use rtdb_store::ObjectStore as _;
use rtdb_testkit::placed::TestCell;
use rtdb_tx::transact::{Cell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_log::frame_header::FrameKind;
use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use serde_json::{Value as Json, json};
use uuid::Uuid;

const BASELINE: &str = "1a6f6bab45";
/// The later non-SHARD commits ported onto the baseline by `baseline-ports-490599fcea-9199ae8352.patch`.
const PORTS: &[&str] = &["490599fcea", "9199ae8352"];
const DATABASE: Uuid = Uuid::from_u128(0x5ea7_0000_0000_4000_8000_0000_0000_0001);
const START_MICROS: i64 = 1_700_000_000_000_000;

#[derive(Clone, Copy, Debug)]
enum Write {
    Put(&'static str, i64, &'static str),
    PutMany(&'static str, &'static [i64], &'static str),
    Delete(&'static str, i64),
    Flush,
    /// Parks the database: its writer publishes the parked root, so the store holds data files and catalog pages.
    Park,
}

struct Workload {
    name: &'static str,
    writes: &'static [Write],
}

const WORKLOADS: &[Workload] = &[
    Workload {
        name: "puts-deletes-flush",
        writes: &[
            Write::Put("docs", 1, "one"), Write::Put("docs", 2, "two"), Write::Put("docs", 3, "three"),
            Write::Delete("docs", 2), Write::Put("docs", 1, "one again"), Write::Flush,
            Write::Put("docs", 4, "four"), Write::Delete("docs", 3), Write::Flush,
        ],
    },
    Workload {
        name: "many-tables",
        writes: &[
            Write::PutMany("docs", &[1, 2, 3, 4], "first"), Write::PutMany("notes", &[1, 2], "note"), Write::Put("tags", 7, "seven"),
            Write::Flush, Write::PutMany("docs", &[2, 4, 6, 8], "second"), Write::Delete("notes", 1), Write::Put("tags", 7, "again"),
            Write::Flush,
        ],
    },
    Workload {
        name: "unflushed-tail",
        writes: &[
            Write::Put("docs", 10, "ten"), Write::Flush, Write::Put("docs", 11, "eleven"), Write::Delete("docs", 10),
            Write::PutMany("docs", &[12, 13], "tail"),
        ],
    },
    Workload {
        name: "parked-store-units",
        writes: &[
            Write::PutMany("docs", &[1, 2, 3], "first"), Write::Put("notes", 5, "five"), Write::Delete("docs", 2), Write::Flush,
            Write::Put("docs", 1, "again"), Write::Park,
        ],
    },
];

fn at(index: usize) -> i64 {
    START_MICROS + 1_000 * (index as i64 + 1)
}

fn request(write: Write, index: usize) -> Option<GuardedWrite> {
    let row = |id: i64, text: &str| Row {
        id: EntityId::Integer(id), valid: None, custody_group: None, protected_columns: Vec::new(), custody_payload: None,
        cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(text.into())))]),
    };
    let op = match write {
        Write::Put(table, id, text) => RowEffect::Put { table: TableRef::new("public", table), rows: vec![row(id, text)], if_absent: false },
        Write::PutMany(table, ids, text) => RowEffect::Put {
            table: TableRef::new("public", table), rows: ids.iter().map(|&id| row(id, text)).collect(), if_absent: false,
        },
        Write::Delete(table, id) => RowEffect::Delete { table: TableRef::new("public", table), ids: vec![EntityId::Integer(id)], valid: None },
        Write::Flush | Write::Park => return None,
    };
    Some(GuardedWrite {
        custody_request_digest: None, request_memory: None, key: vec![index as u8 + 1; 16], require: vec![],
        window: Window::default(), guards: vec![], then: op.into(), otherwise: Effects::default(), requires: vec![],
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn kind_name(kind: FrameKind) -> String {
    match kind {
        FrameKind::Control => "Control".into(),
        FrameKind::Batch => "Batch".into(),
        FrameKind::Pending => "Pending".into(),
        FrameKind::Terminal(original) => format!("Terminal:{original}"),
    }
}

async fn capture(workload: &Workload) -> Json {
    let time = Arc::new(AtomicI64::new(START_MICROS));
    let clock = Arc::clone(&time);
    let cell = TestCell::new(Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))));
    // The keepers' clock drives each append's witness and so the batch times: pin it, as the writer's, to the workload's.
    let keepers = |micros: i64| cell.logs().log().lock().unwrap_or_else(|poisoned| poisoned.into_inner()).set_time(micros);
    keepers(START_MICROS);
    cell.create(DATABASE).await;
    let writer = cell.writer(DATABASE, 1).await;
    let pipeline = rtdb_writer::WritePipeline::new(writer);
    let mut requests = Vec::new();
    for (index, write) in workload.writes.iter().enumerate() {
        time.store(at(index), Ordering::SeqCst);
        keepers(at(index));
        match (request(*write, index), write) {
            (Some(request), _) => {
                requests.push(serde_json::to_value(&request).unwrap());
                pipeline.transact(request).await.unwrap();
            }
            (None, Write::Park) => {
                requests.push(json!("park"));
                pipeline.park().await.unwrap();
            }
            (None, _) => {
                requests.push(json!("flush"));
                pipeline.flush().await.unwrap();
            }
        }
    }

    let logs = cell.logs();
    let committed = logs.committed(DATABASE).await.unwrap();
    let keys = rtdb_unit_store::record_payload::RecordKeys::new(
        Arc::clone(cell.storage().units().keys()), rtdb_budget::kernel::LineageId(DATABASE.into_bytes()), DATABASE,
    );
    let mut frames = Vec::new();
    for position in 1..=committed.0 {
        let Some(record) = logs.record(DATABASE, Lsn(position)).await.unwrap() else { continue };
        let stored = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes).unwrap();
        let header = &stored.opening.header;
        let plaintext = keys.open(position, header, &record.plain_commit, stored.ciphertext).await.unwrap()
            .map(|payload| hex(payload.plaintext()));
        frames.push(json!({
            "lsn": position,
            "kind": kind_name(header.kind),
            "recorded_micros": header.recorded_micros,
            "plaintext": plaintext,
            // The name this build seals a frame's payload as (`RecordKeys::record_object`, private here).
            "unit": format!("log-records/{}/{position:016x}", DATABASE.simple()),
        }));
    }

    let units_store = cell.storage().units();
    let mut units = BTreeMap::new();
    for object in units_store.list(None).await.unwrap() {
        if !rtdb_unit_store::unit_name::is_unit(&object.key) { continue; }
        let plaintext = units_store.read_object(&object.key, rtdb_store::ObjectRead::Whole).await.unwrap();
        units.insert(object.key.as_str().to_owned(), hex(&plaintext));
    }
    let units: Vec<Json> = units.into_iter().map(|(name, plaintext)| json!({ "name": name, "plaintext": plaintext })).collect();

    json!({
        "baseline": BASELINE,
        "ports": PORTS,
        "format_version": rtdb_format::FORMAT_VERSION,
        "workload": workload.name,
        "database": DATABASE.to_string(),
        "requests": requests,
        "frames": frames,
        "units": units,
    })
}

/// How many times a stable capture runs a workload: a byte that differs between any two runs is drawn at random, and
/// one that is random but agrees in all four by chance is a 1 in 2^24 event.
pub const RUNS: usize = 4;

/// A unit name with its random parts replaced by `*`: the producer id a flush cut draws for its data files
/// (`~objects/{id}/{n}`, `FreshNames` in `writer/src/flush_cut.rs`) and the salted digest a catalog page is named by
/// (`catalog/{db}/{n}-{digest}`, `PageWrites::SaltedDigest` in `fold-persisted/src/cow_tree.rs`).
pub fn stable_name(name: &str) -> String {
    let random = |part: &str, length: usize| part.len() == length && part.bytes().all(|byte| byte.is_ascii_hexdigit());
    let mut parts: Vec<String> = name.split('/').map(str::to_owned).collect();
    match parts.first().map(String::as_str) {
        Some("~objects") if parts.len() == 3 && random(&parts[1], 32) => parts[1] = "*".into(),
        Some("catalog") if parts.len() == 3 => {
            if let Some((page, digest)) = parts[2].split_once('-')
                && random(digest, 64)
            {
                parts[2] = format!("{page}-*");
            }
        }
        _ => {}
    }
    parts.join("/")
}

/// One plaintext of `runs`, with every byte that differs between them written `xx`; refuses runs that disagree on
/// whether there is a plaintext or on its length.
fn masked(runs: &[Option<&str>]) -> std::result::Result<Json, String> {
    let Some(first) = runs[0] else {
        return if runs.iter().all(Option::is_none) { Ok(Json::Null) } else { Err("a plaintext opens in one run only".into()) };
    };
    let texts: Vec<&str> = runs.iter().map(|run| run.ok_or("a plaintext opens in one run only")).collect::<std::result::Result<_, _>>()?;
    if texts.iter().any(|text| text.len() != first.len() || text.len() % 2 != 0) {
        return Err("a plaintext's length differs between runs".into());
    }
    let mut out = String::with_capacity(first.len());
    for at in (0..first.len()).step_by(2) {
        let byte = &first[at..at + 2];
        out.push_str(if texts.iter().all(|text| &text[at..at + 2] == byte) { byte } else { "xx" });
    }
    Ok(Json::String(out))
}

/// One capture of `runs` of one workload by one build, with what the runs drew at random masked: unit names through
/// `stable_name`, and every frame or unit plaintext byte that differs between runs written `xx`. Every other field
/// must agree between the runs. Kept identical to `rtdb_writer::multi::shard::model::differential::stabilise`.
pub fn stabilise(runs: &[Json]) -> std::result::Result<Json, String> {
    let first = runs.first().ok_or("no run")?;
    for run in runs {
        for name in ["baseline", "ports", "format_version", "workload", "database", "requests"] {
            if run.get(name) != first.get(name) {
                return Err(format!("{name} differs between runs"));
            }
        }
    }
    let frames: Vec<&Vec<Json>> = runs.iter().map(|run| run["frames"].as_array().ok_or("a run has no frames"))
        .collect::<std::result::Result<_, _>>()?;
    if frames.iter().any(|run| run.len() != frames[0].len()) {
        return Err("the frame count differs between runs".into());
    }
    let mut stable_frames = Vec::with_capacity(frames[0].len());
    for (at, frame) in frames[0].iter().enumerate() {
        let mut stable = frame.clone();
        let object = stable.as_object_mut().ok_or("a frame is not an object")?;
        for run in &frames[1..] {
            let other = run[at].as_object().ok_or("a frame is not an object")?;
            if object.keys().ne(other.keys()) || object.iter().any(|(key, value)| key != "plaintext" && other.get(key) != Some(value)) {
                return Err(format!("frame {at} differs between runs beyond its plaintext"));
            }
        }
        let plaintexts: Vec<Option<&str>> = frames.iter().map(|run| run[at]["plaintext"].as_str()).collect();
        object.insert("plaintext".into(), masked(&plaintexts).map_err(|error| format!("frame {at}: {error}"))?);
        stable_frames.push(stable);
    }
    let mut units: Vec<BTreeMap<String, String>> = Vec::with_capacity(runs.len());
    for run in runs {
        let mut named = BTreeMap::new();
        for unit in run["units"].as_array().ok_or("a run has no units")? {
            let (Some(name), Some(plaintext)) = (unit["name"].as_str(), unit["plaintext"].as_str()) else {
                return Err("a unit has no name or plaintext".into());
            };
            if named.insert(stable_name(name), plaintext.to_owned()).is_some() {
                return Err(format!("two units are named {} once their random parts are masked", stable_name(name)));
            }
        }
        units.push(named);
    }
    if units.iter().any(|run| run.keys().ne(units[0].keys())) {
        return Err("the unit names differ between runs".into());
    }
    let mut stable_units = Vec::with_capacity(units[0].len());
    for name in units[0].keys() {
        let plaintexts: Vec<Option<&str>> = units.iter().map(|run| run.get(name).map(String::as_str)).collect();
        stable_units.push(json!({ "name": name, "plaintext": masked(&plaintexts).map_err(|error| format!("unit {name}: {error}"))? }));
    }
    let mut stable = first.clone();
    stable["frames"] = Json::Array(stable_frames);
    stable["units"] = Json::Array(stable_units);
    Ok(stable)
}

#[tokio::test]
#[ignore = "captures the N = 1 golden fixtures on the baseline checkout"]
async fn capture_n1_fixtures() {
    let directory = std::env::var("RTDB_N1_FIXTURES").expect("RTDB_N1_FIXTURES names the fixture directory of the SHARD tree");
    std::fs::create_dir_all(&directory).unwrap();
    for workload in WORKLOADS {
        let mut runs = Vec::with_capacity(RUNS);
        for _ in 0..RUNS {
            runs.push(capture(workload).await);
        }
        let stable = stabilise(&runs).unwrap_or_else(|error| panic!("{}: {error}", workload.name));
        let path = std::path::Path::new(&directory).join(format!("{}.json", workload.name));
        std::fs::write(&path, serde_json::to_string_pretty(&stable).unwrap()).unwrap();
        eprintln!("captured {}", path.display());
    }
}
