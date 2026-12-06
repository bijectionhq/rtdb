//! The N = 1 differential (SHARD-v1 §10 "Differential replay"): recorded workloads, run at N = 1 through today's build
//! and through a build from before the SHARD changes, must leave
//!
//! - the same **plaintext** frames, apart from the header's version flag (the header is not part of the plaintext, so
//!   only its kind and recorded time are compared);
//! - the same keyring unit names, modulo the naming scheme: a frame's payload was sealed as
//!   `log-records/{db}/{lsn:016x}` and is now sealed as `log-records/{db}/{stream:08x}/{version:016x}/{ordinal:08x}`,
//!   and at N = 1 the stream and ordinal are 0 and the version is the log position (F3);
//! - byte-identical store units, the root top pages among them, which at N = 1 elide every empty optional field (F6).
//!
//! A workload is a request stream of `Transact`s and flushes at fixed clock readings. [`capture`] runs one through
//! today's writer on a [`crate::placed::TestCell`] and records it as JSON; [`compare`] diffs that against the golden
//! fixture the capture tool (`rust/crates/testkit/differential/capture_n1.rs`) records on a checkout of [`BASELINE`].
//! The fixtures live in [`fixture_dir`]; capturing them is a final-pass step (VERIFY-DEBT, SHARD-v1 F11).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use logkeeper_contract::Lsn;
use rtdb_log::frame_header::FrameKind;
use rtdb_store::ObjectStore as _;
use rtdb_tx::transact::{Cell, Op, Row, Transact, Window};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::id::{EntityId, TableRef};
use rtdb_value::ordered::StructFields;
use rtdb_value::timestamp::Timestamp;
use rtdb_value::value::Value;
use serde_json::{Value as Json, json};
use uuid::Uuid;

/// The last build before the SHARD changes (the parent line of `f5fd092042`, SHARD-v1 F1): golden fixtures are captured
/// on a checkout of this commit.
pub const BASELINE: &str = "9ee473557f";

/// The one database every workload writes.
pub const DATABASE: Uuid = Uuid::from_u128(0x5ea7_0000_0000_4000_8000_0000_0000_0001);

/// The clock reading of the workload's first write; each later write reads 1 ms more.
pub const START_MICROS: i64 = 1_700_000_000_000_000;

/// One step of a workload. The capture tool on the baseline checkout carries an identical copy of these workloads,
/// and the recorded request streams are compared, so a drift between the copies fails the comparison.
#[derive(Clone, Copy, Debug)]
pub enum Write {
    Put(&'static str, i64, &'static str),
    PutMany(&'static str, &'static [i64], &'static str),
    Delete(&'static str, i64),
    Flush,
}

#[derive(Clone, Copy, Debug)]
pub struct Workload {
    pub name: &'static str,
    pub writes: &'static [Write],
}

/// The recorded workloads.
pub const WORKLOADS: &[Workload] = &[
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

/// The clock reading of a workload's `index`-th step.
pub fn at(index: usize) -> i64 {
    START_MICROS + 1_000 * (index as i64 + 1)
}

/// The request a write sends, `None` for a flush.
pub fn request(write: Write, index: usize) -> Option<Transact> {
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
        custody_request_digest: None, request_memory: None, anchor: rtdb_value::id::Place::Home, key: vec![index as u8 + 1; 16], require: vec![],
        window: Window::default(), guards: vec![], ops: vec![op], otherwise: vec![], requires: vec![],
    })
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn kind_name(kind: FrameKind) -> String {
    match kind {
        FrameKind::Control => "Control".into(),
        FrameKind::Batch => "Batch".into(),
        FrameKind::Pending => "Pending".into(),
        FrameKind::Terminal(original) => format!("Terminal:{}", original.0),
    }
}

/// A frame's keyring unit name, in one scheme: `log-records/{db}/{stream}/{version}/{ordinal}` in decimal. The
/// pre-SHARD name `log-records/{db}/{lsn:016x}` maps to stream 0, version `lsn`, ordinal 0; every other name is kept.
pub fn normalize_unit(name: &str) -> String {
    let Some(rest) = name.strip_prefix("log-records/") else { return name.to_owned() };
    let parts: Vec<&str> = rest.split('/').collect();
    match parts.as_slice() {
        [database, position] => match u64::from_str_radix(position, 16) {
            Ok(position) => format!("log-records/{database}/0/{position}/0"),
            Err(_) => name.to_owned(),
        },
        [database, stream, version, ordinal] => {
            match (u32::from_str_radix(stream, 16), u64::from_str_radix(version, 16), u32::from_str_radix(ordinal, 16)) {
                (Ok(stream), Ok(version), Ok(ordinal)) => format!("log-records/{database}/{stream}/{version}/{ordinal}"),
                _ => name.to_owned(),
            }
        }
        _ => name.to_owned(),
    }
}

/// Where the golden fixtures live: `rust/crates/testkit/tests/fixtures/shard-n1`, one `<workload>.json` each.
pub fn fixture_dir() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/shard-n1"))
}

/// The golden fixture of `workload`.
pub fn load(workload: &str) -> Result<Json> {
    let path = fixture_dir().join(format!("{workload}.json"));
    let text = std::fs::read_to_string(&path)
        .map_err(|error| Anomaly::fault("rtdb.shard-testkit/fixture-missing", format!("{}: {error}", path.display())))?;
    serde_json::from_str(&text).map_err(|error| Anomaly::fault("rtdb.shard-testkit/fixture-malformed", format!("{}: {error}", path.display())))
}

fn json_error(error: serde_json::Error) -> Anomaly {
    Anomaly::fault("rtdb.shard-testkit/json", error.to_string())
}

/// Runs `workload` at N = 1 through today's writer and records its request stream, every committed frame's kind,
/// recorded time, plaintext and keyring unit name, and every store unit's name and plaintext.
pub async fn capture(workload: &Workload) -> Result<Json> {
    use rtdb_unit_store::record_payload::{RecordKeys, record_object};

    let time = Arc::new(AtomicI64::new(START_MICROS));
    let clock = Arc::clone(&time);
    let cell = crate::placed::TestCell::new(Arc::new(move || Timestamp(clock.load(Ordering::SeqCst))));
    cell.create(DATABASE).await;
    let pipeline = rtdb_writer::WritePipeline::new(cell.writer(DATABASE, 1).await);
    let mut requests = Vec::new();
    for (index, write) in workload.writes.iter().enumerate() {
        time.store(at(index), Ordering::SeqCst);
        match request(*write, index) {
            Some(request) => {
                requests.push(serde_json::to_value(&request).map_err(json_error)?);
                pipeline.transact(request).await?;
            }
            None => {
                requests.push(json!("flush"));
                pipeline.flush().await?;
            }
        }
    }

    let logs = cell.logs();
    let committed = logs.committed(DATABASE).await?;
    let keys = RecordKeys::new(Arc::clone(cell.storage().units().keys()), rtdb_budget::kernel::LineageId(DATABASE.into_bytes()), DATABASE);
    let mut frames = Vec::new();
    for position in 1..=committed.0 {
        let lsn = Lsn(position);
        let Some(record) = logs.record(DATABASE, lsn).await? else { continue };
        let stored = rtdb_log::segment_log::commitment::StoredFrame::decode(&record.bytes)?;
        let header = &stored.opening.header;
        let address = header.address(lsn)?;
        let plaintext = keys.open(address, header, &record.plain_commit, stored.ciphertext).await?.map(|payload| hex(payload.plaintext()));
        frames.push(json!({
            "lsn": position,
            "kind": kind_name(header.kind),
            "recorded_micros": header.recorded_micros,
            "plaintext": plaintext,
            "unit": record_object(DATABASE, address)?.as_str(),
        }));
    }

    let units_store = cell.storage().units();
    let mut units = BTreeMap::new();
    for object in units_store.list(None).await? {
        if !rtdb_unit_store::unit_name::is_unit(&object.key) { continue; }
        let plaintext = units_store.read_object(&object.key, rtdb_store::ObjectRead::Whole).await?;
        units.insert(object.key.as_str().to_owned(), hex(&plaintext));
    }
    let units: Vec<Json> = units.into_iter().map(|(name, plaintext)| json!({ "name": name, "plaintext": plaintext })).collect();

    Ok(json!({
        "baseline": BASELINE,
        "workload": workload.name,
        "database": DATABASE.to_string(),
        "requests": requests,
        "frames": frames,
        "units": units,
    }))
}

fn field<'a>(value: &'a Json, name: &str) -> &'a Json {
    value.get(name).unwrap_or(&Json::Null)
}

fn entries(value: &Json, name: &str) -> Vec<Json> {
    field(value, name).as_array().cloned().unwrap_or_default()
}

/// The differences between a golden capture and a current one, empty when they agree.
pub fn compare(golden: &Json, current: &Json) -> Vec<String> {
    let mut differences = Vec::new();
    if field(golden, "baseline") != &json!(BASELINE) {
        differences.push(format!("the golden fixture was captured on {}, not on {BASELINE}", field(golden, "baseline")));
    }
    if field(golden, "requests") != field(current, "requests") {
        differences.push("the recorded request streams differ: the capture tool's workloads drifted from these".into());
    }

    let (golden_frames, current_frames) = (entries(golden, "frames"), entries(current, "frames"));
    if golden_frames.len() != current_frames.len() {
        differences.push(format!("{} frames before, {} now", golden_frames.len(), current_frames.len()));
    }
    for (before, now) in golden_frames.iter().zip(&current_frames) {
        let lsn = field(before, "lsn");
        for name in ["lsn", "kind", "recorded_micros", "plaintext"] {
            if field(before, name) != field(now, name) {
                differences.push(format!("frame at {lsn}: {name} was {}, is {}", field(before, name), field(now, name)));
            }
        }
        let unit = |frame: &Json| field(frame, "unit").as_str().map(normalize_unit);
        if unit(before) != unit(now) {
            differences.push(format!("frame at {lsn}: keyring unit {:?} does not name {:?} under the new scheme", unit(now), unit(before)));
        }
    }

    let units = |capture: &Json| -> BTreeMap<String, Json> {
        entries(capture, "units").iter()
            .filter_map(|unit| Some((normalize_unit(field(unit, "name").as_str()?), field(unit, "plaintext").clone())))
            .collect()
    };
    let (golden_units, current_units) = (units(golden), units(current));
    for (name, plaintext) in &golden_units {
        match current_units.get(name) {
            None => differences.push(format!("unit {name} is gone")),
            Some(now) if now != plaintext => differences.push(format!("unit {name} has other bytes")),
            Some(_) => {}
        }
    }
    for name in current_units.keys().filter(|name| !golden_units.contains_key(*name)) {
        differences.push(format!("unit {name} is new"));
    }
    differences
}
