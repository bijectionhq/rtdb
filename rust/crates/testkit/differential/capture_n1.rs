//! The N = 1 golden-fixture capture tool (SHARD-v1 §10 "Differential replay", F11).
//!
//! It is written against the crate layout of `1a6f6bab45`, the parent of the first SHARD commit `f5fd092042`, so it is
//! not compiled in this tree. That checkout does not build as it stands: `baseline-1a6f6bab45.patch` here is the
//! compile-only repair it needs (the library halves of the later `fix(build)` commits 6847e9dfdc, f16e64d67d, 386c13ee4e
//! and 067e093180, plus a handful of imports and visibilities), and `logkeeper-827288c9.patch` the two imports its
//! Logkeeper pin lacks (`FeedKey` and `Cut` in `contract/src/verify.rs`) and the `FaultLog::retire_unborn` pass-through.
//! Neither touches a frame, a unit or a request. To capture:
//!
//! ```text
//! git -C <rtdb> worktree add --detach /tmp/rtdb-n1-baseline 1a6f6bab45
//! git -C /tmp/rtdb-n1-baseline apply <this tree>/rust/crates/testkit/differential/baseline-1a6f6bab45.patch
//! git clone <logkeeper> /tmp/lk-n1-baseline && git -C /tmp/lk-n1-baseline checkout 827288c9
//! git -C /tmp/lk-n1-baseline apply <this tree>/rust/crates/testkit/differential/logkeeper-827288c9.patch
//! # add a [patch."https://github.com/bijectionhq/logkeeper.git"] section pointing every logkeeper crate at /tmp/lk-n1-baseline
//! mkdir -p /tmp/rtdb-n1-baseline/rust/crates/testkit/tests
//! cp rust/crates/testkit/differential/capture_n1.rs /tmp/rtdb-n1-baseline/rust/crates/testkit/tests/capture_n1.rs
//! cd /tmp/rtdb-n1-baseline/rust
//! RTDB_N1_FIXTURES=<this tree>/rust/crates/testkit/tests/fixtures/shard-n1 \
//!     cargo test -p rtdb-testkit --test capture_n1 -- --ignored --nocapture
//! ```
//!
//! The workloads below are a copy of `rtdb_testkit::shard::differential::WORKLOADS`; the comparison checks that the
//! recorded request streams agree, so a drift between the copies fails it. Each fixture records, per workload: the
//! request stream; every committed frame's log position, kind, recorded time, opened plaintext and keyring unit name
//! (`log-records/{db}/{lsn:016x}` in this build); every store unit's name and opened plaintext; and the build's
//! `FORMAT_VERSION` (171 at the baseline), so the comparison can tell a format-version bump from any other change.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use logkeeper_contract::Lsn;
use rtdb_store::ObjectStore as _;
use rtdb_testkit::placed::TestCell;
use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
use rtdb_log::frame_header::FrameKind;
use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use serde_json::{Value as Json, json};
use uuid::Uuid;

const BASELINE: &str = "1a6f6bab45";
const DATABASE: Uuid = Uuid::from_u128(0x5ea7_0000_0000_4000_8000_0000_0000_0001);
const START_MICROS: i64 = 1_700_000_000_000_000;

#[derive(Clone, Copy, Debug)]
enum Write {
    Put(&'static str, i64, &'static str),
    PutMany(&'static str, &'static [i64], &'static str),
    Delete(&'static str, i64),
    Flush,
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
];

fn at(index: usize) -> i64 {
    START_MICROS + 1_000 * (index as i64 + 1)
}

fn request(write: Write, index: usize) -> Option<Transact> {
    let row = |id: i64, text: &str| Row {
        id: EntityId::Integer(id), valid: None, custody_group: None, protected_columns: Vec::new(), custody_payload: None,
        cells: StructFields::from([("text".into(), Cell::Value(Value::Utf8(text.into())))]),
    };
    let op = match write {
        Write::Put(table, id, text) => Op::Put { table: TableRef::new("public", table), rows: vec![row(id, text)], if_absent: false },
        Write::PutMany(table, ids, text) => Op::Put {
            table: TableRef::new("public", table), rows: ids.iter().map(|&id| row(id, text)).collect(), if_absent: false,
        },
        Write::Delete(table, id) => Op::Delete { table: TableRef::new("public", table), ids: vec![EntityId::Integer(id)], valid: None },
        Write::Flush => return None,
    };
    Some(Transact {
        custody_request_digest: None, request_memory: None, key: vec![index as u8 + 1; 16], require: vec![],
        window: Window::default(), guards: vec![], ops: vec![op], otherwise: vec![], requires: vec![],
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
        match request(*write, index) {
            Some(request) => {
                requests.push(serde_json::to_value(&request).unwrap());
                pipeline.transact(request).await.unwrap();
            }
            None => {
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
        "format_version": rtdb_format::FORMAT_VERSION,
        "workload": workload.name,
        "database": DATABASE.to_string(),
        "requests": requests,
        "frames": frames,
        "units": units,
    })
}

#[tokio::test]
#[ignore = "captures the N = 1 golden fixtures on the baseline checkout"]
async fn capture_n1_fixtures() {
    let directory = std::env::var("RTDB_N1_FIXTURES").expect("RTDB_N1_FIXTURES names the fixture directory of the SHARD tree");
    std::fs::create_dir_all(&directory).unwrap();
    for workload in WORKLOADS {
        let first = capture(workload).await;
        assert_eq!(first, capture(workload).await, "{}: two captures of one build differ", workload.name);
        let path = std::path::Path::new(&directory).join(format!("{}.json", workload.name));
        std::fs::write(&path, serde_json::to_string_pretty(&first).unwrap()).unwrap();
        eprintln!("captured {}", path.display());
    }
}
