//! Logical erasure decisions shared by durable and embedded writers.

use std::{borrow::Cow, collections::BTreeSet};

use rtdb_value::{error::{Anomaly, Result}, id::TableRef, unit_digest::GenerationUnit};

use crate::model::{Row, TableName, Value};

pub const HELD_IMAGE: &str = "image";
pub const HOLD_ID: &str = "hold";
pub const HELD_POSTING_UNITS: &str = "erasure_unit_digests";

pub fn is_held_row(table: &TableRef) -> bool { table.schema == "sys" && table.table == "held" }

/// The columns required to match a stored put against a closure.
pub fn unit_columns(table: &TableRef) -> &'static [&'static str] {
    if is_held_row(table) { &[HOLD_ID, HELD_IMAGE] }
    else if crate::seek::is_held_units(table) { &[HELD_POSTING_UNITS] }
    else { &[crate::model::UNITS] }
}

/// Every copy under a hold has the same independently erasable attachment.
pub fn hold_unit(hold: &[u8]) -> Vec<u8> {
    use sha2::Digest as _;
    let digest = sha2::Sha256::new_with_prefix(b"bijection/store/hold-unit/v1\0").chain_update(hold).finalize();
    [b"hold:".as_slice(), digest.as_slice()].concat()
}

/// The public unit membership of a row. A held copy belongs to its hold.
pub fn row_units<'a>(table: &TableName, row: &'a Row) -> Cow<'a, BTreeSet<Vec<u8>>> {
    if !table.is_held() { return Cow::Borrowed(&row.units); }
    let Some(Value::Id(hold)) = row.columns.get(HOLD_ID) else { return Cow::Owned(BTreeSet::new()) };
    Cow::Owned([hold_unit(hold)].into())
}

/// Exact generation closures also remove a held image wrapped by that generation.
pub fn held_erasure_units(hold: &[u8], image: &[u8]) -> Option<BTreeSet<Vec<u8>>> {
    let image = serde_json::from_slice::<ImageUnits>(image).ok()?;
    let mut units = image.units;
    units.retain(|unit| GenerationUnit::from_unit(unit).is_some());
    units.insert(hold_unit(hold));
    Some(units)
}

/// The attachment set used by the index, erase judge and family mask.
pub fn erasure_units<'a>(table: &TableName, row: &'a Row) -> Cow<'a, BTreeSet<Vec<u8>>> {
    if table.is_held()
        && let (Some(Value::Id(hold)), Some(Value::Binary(image))) = (row.columns.get(HOLD_ID), row.columns.get(HELD_IMAGE))
        && let Some(units) = held_erasure_units(hold, image)
    {
        return Cow::Owned(units);
    }
    row_units(table, row)
}

#[derive(serde::Deserialize)]
struct ImageUnits {
    units: BTreeSet<Vec<u8>>,
}

/// The port the erased-unit rule reads: whether an erase ordered at or before the decision closed `unit`. A port that
/// cannot answer for `unit` (a read beyond what it holds) fails, and the decision fails with it.
pub trait ErasedUnits {
    fn is_erased(&self, unit: &[u8]) -> Result<bool>;
}

/// Refuses `Erased{unit}` for the first of `units` that `ledger` names closed; a port failure passes through.
pub fn check_units<'u, L: ErasedUnits + ?Sized>(ledger: &L, units: impl IntoIterator<Item = &'u [u8]>) -> Result<()> {
    for unit in units {
        if ledger.is_erased(unit)? {
            return Err(Anomaly::erased(unit.to_vec()));
        }
    }
    Ok(())
}

/// The canonical JSON of an erased row version that a held copy keeps: RTDB's canonical row JSON, with byte strings
/// as arrays of numbers, valid time as `[from, to]` and each value tagged by its type.
pub fn held_image(row: &Row) -> Vec<u8> {
    use serde_json::{Value as Json, json};
    fn bytes(bytes: &[u8]) -> Json { Json::Array(bytes.iter().map(|byte| json!(byte)).collect()) }
    fn tagged(value: &Value) -> Json {
        let (kind, content) = match value {
            Value::Null => return json!({ "type": "null" }),
            Value::Bool(value) => ("bool", json!(value)),
            Value::Int64(value) => ("int64", json!(value)),
            Value::Float64(value) => ("float64", json!(value.0)),
            Value::Decimal { scale, unscaled } => ("decimal", json!({ "scale": scale, "unscaled": unscaled.to_string() })),
            Value::Utf8(value) => ("utf8", json!(value)),
            Value::Binary(value) => ("binary", bytes(value)),
            Value::Timestamp(value) => ("timestamp", json!(value)),
            Value::Id(value) => ("id", bytes(value)),
            Value::Vector(values) => ("vector", Json::Array(values.iter().map(|value| json!(value.0)).collect())),
            Value::Point { lon, lat } => ("point", json!({ "lon": lon.0, "lat": lat.0 })),
            Value::List(values) => ("list", Json::Array(values.iter().map(tagged).collect())),
            Value::Struct(fields) => ("struct", Json::Object(fields.iter().map(|(name, value)| (name.clone(), tagged(value))).collect())),
        };
        json!({ "type": kind, "value": content })
    }
    let image = json!({
        "id": bytes(&row.id),
        "place": bytes(&row.place),
        "units": Json::Array(row.units.iter().map(|unit| bytes(unit)).collect()),
        "valid": [row.valid.from, row.valid.to],
        "expires": row.expires,
        "columns": Json::Object(row.columns.iter().map(|(name, value)| (name.clone(), tagged(value))).collect()),
    });
    serde_json::to_vec(&image).expect("A JSON value always encodes")
}
