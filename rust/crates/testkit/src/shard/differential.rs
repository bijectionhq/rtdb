//! The N = 1 differential (SHARD-v1 §10 "Differential replay"): recorded workloads, run at N = 1 through today's build
//! and through a build from before the SHARD changes, must leave
//!
//! - the same **plaintext** frames, apart from the header's version flag (the header is not part of the plaintext, so
//!   only its kind and recorded time are compared);
//! - the same keyring unit names, modulo the naming scheme: a frame's payload was sealed as
//!   `log-records/{db}/{lsn:016x}` and is now sealed as `log-records/{db}/{stream:08x}/{version:016x}/{ordinal:08x}`,
//!   and at N = 1 the stream and ordinal are 0 and the version is the log position (F3);
//! - byte-identical store units, the root top pages among them, which at N = 1 elide every empty optional field (F6),
//!   and keep their names: home's catalog id is the database's own (`shard_catalog_id(id, HOME) == id`);
//! - every frame on home's stream at its log position: offset 0, ordinal 0 (the header's offset is signed since F2, and
//!   an aligned frame keeps its pre-SHARD bytes).
//!
//! The format version moved on since the baseline (142 there, [`rtdb_format::FORMAT_VERSION`] here), and a
//! `FormatFloor` frame and any unit that records it carry it: a plaintext difference that vanishes once the baseline's
//! version, encoded as a protobuf varint or a big-endian `u32` or `u64`, is replaced by today's is not a difference.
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

/// `FORMAT_VERSION` at [`BASELINE`], for a golden fixture that does not record its own.
pub const BASELINE_FORMAT_VERSION: u64 = 142;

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
    // The keepers' clock drives each append's witness and so the batch times: pin it, as the writer's, to the workload's.
    let keepers = |micros: i64| cell.logs().log().lock().unwrap_or_else(|poisoned| poisoned.into_inner()).set_time(micros);
    keepers(START_MICROS);
    cell.create(DATABASE).await;
    let pipeline = rtdb_writer::WritePipeline::new(cell.writer(DATABASE, 1).await);
    let mut requests = Vec::new();
    for (index, write) in workload.writes.iter().enumerate() {
        time.store(at(index), Ordering::SeqCst);
        keepers(at(index));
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
        let opened = keys.open(address, header, &record.plain_commit, stored.ciphertext).await?;
        let format_floor = opened.as_ref().and_then(|payload| match rtdb_format::log_record::Record::decode(payload.plaintext()) {
            Ok(rtdb_format::log_record::Record::FormatFloor { version }) => Some(version),
            _ => None,
        });
        let coordinates = header.coordinates;
        frames.push(json!({
            "lsn": position,
            "kind": kind_name(header.kind),
            "recorded_micros": header.recorded_micros,
            "plaintext": opened.map(|payload| hex(payload.plaintext())),
            "unit": record_object(DATABASE, address)?.as_str(),
            "stream": coordinates.stream.ordinal(),
            "offset": coordinates.offset,
            "ordinal": coordinates.ordinal,
            "format_floor": format_floor,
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
        "format_version": rtdb_format::FORMAT_VERSION,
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

fn unhex(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 { return None; }
    (0..text.len()).step_by(2).map(|at| u8::from_str_radix(text.get(at..at + 2)?, 16).ok()).collect()
}

fn varint(mut value: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        if value == 0 {
            bytes.push(byte);
            return bytes;
        }
        bytes.push(byte | 0x80);
    }
}

fn replace_all(bytes: &[u8], from: &[u8], to: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        if !from.is_empty() && bytes[at..].starts_with(from) {
            out.extend_from_slice(to);
            at += from.len();
        } else {
            out.push(bytes[at]);
            at += 1;
        }
    }
    out
}

/// Whether two hex plaintexts agree once format version `before`, in each of its encodings, is replaced by `now` in
/// the golden one: the encodings a protobuf field (a `FormatFloor` record), a big-endian `u32` and a big-endian `u64`
/// write.
pub fn same_but_format_version(golden: &str, current: &str, before: u64, now: u64) -> bool {
    let (Some(golden), Some(current)) = (unhex(golden), unhex(current)) else { return false };
    if golden == current { return true; }
    let encodings: [(Vec<u8>, Vec<u8>); 3] = [
        (varint(before), varint(now)),
        (u32::try_from(before).unwrap_or(u32::MAX).to_be_bytes().to_vec(), u32::try_from(now).unwrap_or(u32::MAX).to_be_bytes().to_vec()),
        (before.to_be_bytes().to_vec(), now.to_be_bytes().to_vec()),
    ];
    encodings.iter().any(|(from, to)| replace_all(&golden, from, to) == current)
}

/// The differences between a golden capture and a current one, empty when they agree.
pub fn compare(golden: &Json, current: &Json) -> Vec<String> {
    let mut differences = Vec::new();
    let before = field(golden, "format_version").as_u64().unwrap_or(BASELINE_FORMAT_VERSION);
    let now = field(current, "format_version").as_u64().unwrap_or(u64::from(rtdb_format::FORMAT_VERSION));
    let plaintexts_agree = |golden: &Json, current: &Json| golden == current || match (golden.as_str(), current.as_str()) {
        (Some(golden), Some(current)) => same_but_format_version(golden, current, before, now),
        _ => false,
    };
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
        for name in ["lsn", "kind", "recorded_micros"] {
            if field(before, name) != field(now, name) {
                differences.push(format!("frame at {lsn}: {name} was {}, is {}", field(before, name), field(now, name)));
            }
        }
        if !plaintexts_agree(field(before, "plaintext"), field(now, "plaintext")) {
            differences.push(format!("frame at {lsn}: plaintext was {}, is {}", field(before, "plaintext"), field(now, "plaintext")));
        }
        let unit = |frame: &Json| field(frame, "unit").as_str().map(normalize_unit);
        if unit(before) != unit(now) {
            differences.push(format!("frame at {lsn}: keyring unit {:?} does not name {:?} under the new scheme", unit(now), unit(before)));
        }
    }

    // At N = 1 every frame of today's build is home's, at its log position (F2, F3).
    for frame in &current_frames {
        let aligned = [("stream", json!(0)), ("offset", json!(0)), ("ordinal", json!(0))];
        if let Some((name, _)) = aligned.iter().find(|(name, value)| field(frame, name) != value) {
            differences.push(format!("frame at {}: {name} is {} at N = 1", field(frame, "lsn"), field(frame, name)));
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
            Some(current) if !plaintexts_agree(plaintext, current) => differences.push(format!("unit {name} has other bytes")),
            Some(_) => {}
        }
    }
    for name in current_units.keys().filter(|name| !golden_units.contains_key(*name)) {
        differences.push(format!("unit {name} is new"));
    }
    differences
}
