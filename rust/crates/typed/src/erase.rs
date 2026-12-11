//! Logical erasure decisions shared by durable and embedded writers.

use rtdb_value::error::{Anomaly, Result};

use crate::model::{Row, TableName, Value};

/// Readable membership of a row in the member unit index.
/// A held copy additionally names the units in its image. Its own attachments still control erasure.
pub fn indexed_units<'a>(table: &TableName, row: &'a Row) -> std::borrow::Cow<'a, std::collections::BTreeSet<Vec<u8>>> {
    if table.is_held()
        && let Some(Value::Binary(image)) = row.columns.get("image")
        && let Ok(image) = serde_json::from_slice::<ImageUnits>(image)
    {
        return std::borrow::Cow::Owned(row.units.iter().cloned().chain(image.units).collect());
    }
    std::borrow::Cow::Borrowed(&row.units)
}

#[derive(serde::Deserialize)]
struct ImageUnits {
    units: Vec<Vec<u8>>,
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
