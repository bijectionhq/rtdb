//! Pure mapping seam (`ChangeMapper`, `MapperRegistry`) and the built-in kind-agnostic `Mirror`
//! with its closed set of `RowTransform`s (Pass F §1.2, §2, §3.1, D3, I10-24, I10-38).
//!
//! `MapperRegistry` is the ONLY ingest extension seam for applications (Pass A).

use std::{collections::BTreeMap, sync::Arc};

use rtdb_record_decode::{
    DecodeContext, DecodedRow, Refusal, TimestampFormat,
    admit::{
        admit_decimal_str, admit_f64_to_f32, admit_f64_to_i64, admit_i8, admit_i16, admit_i32,
        admit_utc_timestamp_value, admit_uuid_str,
    },
};
use rtdb_source_state::{MapperSpec, RefusalCode};
use rtdb_tx::ingest::SourceWrite;
use rtdb_value::{
    id::{EntityId, TableRef},
    ordered::StructFields,
    timestamp::Timestamp,
    value::Value,
};
use serde::{Deserialize, Serialize};

/// Pure passive mapper turning one [`DecodedRow`] into zero or more [`SourceWrite`]s, or a
/// [`Refusal`]. Returning `Ok(vec![])` filters the record while still advancing the cursor (D3).
pub trait ChangeMapper: Send + Sync {
    fn map(&self, row: &DecodedRow) -> Result<Vec<SourceWrite>, Refusal>;
}

/// Passive factory registered in [`MapperRegistry`] by `mapper_id` (Pass A's sole ingest seam).
pub trait MapperFactory: Send + Sync {
    fn id(&self) -> &str;
    fn build(&self, config: &[u8], ctx: &DecodeContext) -> Result<Box<dyn ChangeMapper>, Refusal>;
}

/// Process-level mapper registry; always includes the built-in `"rtdb.mirror"` mapper.
pub struct MapperRegistry {
    factories: BTreeMap<String, Arc<dyn MapperFactory>>,
}

impl Default for MapperRegistry {
    fn default() -> Self {
        Self::new(std::iter::empty())
    }
}

impl MapperRegistry {
    pub fn new(extensions: impl IntoIterator<Item = Arc<dyn MapperFactory>>) -> Self {
        let mut factories: BTreeMap<String, Arc<dyn MapperFactory>> = BTreeMap::new();
        factories.insert(MapperSpec::MIRROR_ID.into(), Arc::new(MirrorFactory));
        for ext in extensions {
            factories.insert(ext.id().to_owned(), ext);
        }
        Self { factories }
    }

    pub fn build(
        &self,
        spec: &MapperSpec,
        ctx: &DecodeContext,
    ) -> Result<Box<dyn ChangeMapper>, Refusal> {
        let factory = self.factories.get(&spec.mapper_id).ok_or_else(|| {
            Refusal::new(
                RefusalCode::InvalidField,
                format!("No ingest mapper {:?} is registered", spec.mapper_id),
            )
        })?;
        factory.build(&spec.config, ctx)
    }
}

struct MirrorFactory;

impl MapperFactory for MirrorFactory {
    fn id(&self) -> &str {
        MapperSpec::MIRROR_ID
    }

    fn build(&self, config: &[u8], ctx: &DecodeContext) -> Result<Box<dyn ChangeMapper>, Refusal> {
        let cfg: MirrorConfig = if config.is_empty() {
            MirrorConfig::default()
        } else {
            serde_json::from_slice(config).map_err(|e| {
                Refusal::new(
                    RefusalCode::InvalidField,
                    format!("Invalid Mirror configuration: {e}"),
                )
            })?
        };
        Ok(Box::new(Mirror::new(cfg, ctx.clone())?))
    }
}

/// One origin-to-table route in [`TableRule::Routes`] (I10-38).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableRoute {
    /// Exact origin match (`"schema.table"` for Postgres, topic name for Kafka).
    pub origin: String,
    pub target: TableRef,
}

/// Target table selection rule on [`Mirror`] (D3, I10-38).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TableRule {
    /// Route every record to one fixed target table.
    Fixed { target: TableRef },
    /// Route by row origin (`schema.table` or topic), with optional default table (or mirror origin).
    Routes {
        routes: Vec<TableRoute>,
        default: Option<TableRef>,
    },
    /// Mirror Postgres `schema.table` directly (or Kafka topic into `public.<topic>`).
    MirrorOrigin,
}

impl Default for TableRule {
    fn default() -> Self {
        Self::MirrorOrigin
    }
}

impl TableRule {
    pub fn resolve(&self, origin: &rtdb_record_decode::RecordOrigin) -> Option<TableRef> {
        match self {
            Self::Fixed { target } => Some(target.clone()),
            Self::Routes { routes, default } => {
                let key = origin.origin_key();
                routes
                    .iter()
                    .find(|r| r.origin == key)
                    .map(|r| r.target.clone())
                    .or_else(|| default.clone())
            }
            Self::MirrorOrigin => Some(match origin {
                rtdb_record_decode::RecordOrigin::Postgres { schema, table } => {
                    TableRef::new(schema.clone(), table.clone())
                }
                rtdb_record_decode::RecordOrigin::Kafka { topic, .. } => {
                    TableRef::new("public", topic.clone())
                }
            }),
        }
    }
}

/// `_id` derivation rule on [`Mirror`] — missing or null id ALWAYS produces `RefusalCode::MissingId`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum IdRule {
    /// Use the decoded record key (`DecodedRow::key`).
    FromKey,
    /// Use a named field in `DecodedRow::fields` (default `"_id"`).
    FromField { field: String },
    /// Composite key built from an ordered list of field values.
    FromFields { fields: Vec<String> },
}

impl Default for IdRule {
    fn default() -> Self {
        Self::FromField {
            field: "_id".into(),
        }
    }
}

/// Valid-time derivation rule on [`Mirror`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum ValidTimeRule {
    /// Use the upstream commit/record timestamp (`DecodedRow::timestamp`).
    RecordTimestamp,
    /// Read valid-from from a named field (and optional valid-to field).
    FromFields {
        valid_from: String,
        valid_to: Option<String>,
    },
}

impl Default for ValidTimeRule {
    fn default() -> Self {
        Self::RecordTimestamp
    }
}

/// Closed cast targets for [`RowTransform::Cast`], evaluated strictly via `rtdb-record-decode::admit`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CastTarget {
    Bool,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Utf8,
    Decimal,
    Uuid,
}

/// Closed set of kind-agnostic row transforms replacing the Connect transform runtime (Pass F D3).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum RowTransform {
    Rename { from: String, to: String },
    Drop { field: String },
    Cast { field: String, target: CastTarget },
    Flatten { field: String, delimiter: String },
    TimestampConvert { field: String, pattern: String },
    Filter { field: String, equals: Value, keep_matching: bool },
}

/// Declarative configuration of the built-in [`Mirror`] mapper.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MirrorConfig {
    #[serde(default)]
    pub table: TableRule,
    #[serde(default)]
    pub id: IdRule,
    #[serde(default)]
    pub valid_time: ValidTimeRule,
    #[serde(default)]
    pub transforms: Vec<RowTransform>,
}

/// Built-in kind-agnostic [`ChangeMapper`] replacing `DirectMirror` and `DocsIndexer` (D3, I10-24).
pub struct Mirror {
    config: MirrorConfig,
    ctx: DecodeContext,
    compiled_formats: Vec<Option<TimestampFormat>>,
}

impl Mirror {
    pub fn new(config: MirrorConfig, ctx: DecodeContext) -> Result<Self, Refusal> {
        let mut compiled_formats = Vec::with_capacity(config.transforms.len());
        for transform in &config.transforms {
            if let RowTransform::TimestampConvert { pattern, .. } = transform {
                compiled_formats.push(Some(TimestampFormat::parse(pattern)?));
            } else {
                compiled_formats.push(None);
            }
        }
        Ok(Self {
            config,
            ctx,
            compiled_formats,
        })
    }

    pub fn resolve_table(&self, origin: &rtdb_record_decode::RecordOrigin) -> Option<TableRef> {
        self.config.table.resolve(origin)
    }
}

impl ChangeMapper for Mirror {
    fn map(&self, row: &DecodedRow) -> Result<Vec<SourceWrite>, Refusal> {
        let Some(table) = self.config.table.resolve(&row.origin) else {
            // Unrouted origin is filtered out while still advancing the cursor.
            return Ok(Vec::new());
        };
        let mut fields = row.fields.clone();

        // Apply kind-agnostic transforms in order.
        for (idx, transform) in self.config.transforms.iter().enumerate() {
            match transform {
                RowTransform::Rename { from, to } => {
                    if let Some(val) = fields.remove(from) {
                        fields.insert(to.clone(), val);
                    }
                }
                RowTransform::Drop { field } => {
                    fields.remove(field);
                }
                RowTransform::Cast { field, target } => {
                    if let Some(val) = fields.get(field).cloned()
                        && val != Value::Null
                    {
                        let cast = strict_cast(&val, *target)
                            .map_err(|r| r.with_field(field.clone()).with_position(row.position.clone()))?;
                        fields.insert(field.clone(), cast);
                    }
                }
                RowTransform::Flatten { field, delimiter } => {
                    if let Some(Value::Struct(nested)) = fields.remove(field) {
                        flatten_into(&mut fields, field, delimiter, nested);
                    }
                }
                RowTransform::TimestampConvert { field, .. } => {
                    if let Some(val) = fields.get(field).cloned()
                        && val != Value::Null
                    {
                        let fmt = self.compiled_formats[idx].as_ref().expect("compiled");
                        let text = match val {
                            Value::Utf8(s) => s,
                            _ => {
                                return Err(Refusal::new(
                                    RefusalCode::InvalidTimestamp,
                                    "TimestampConvert requires a string field",
                                )
                                .with_field(field.clone())
                                .with_position(row.position.clone()));
                            }
                        };
                        let ts = fmt
                            .parse_timestamp(&text, self.ctx.tz())
                            .map_err(|r| r.with_field(field.clone()).with_position(row.position.clone()))?;
                        fields.insert(field.clone(), admit_utc_timestamp_value(ts));
                    }
                }
                RowTransform::Filter {
                    field,
                    equals,
                    keep_matching,
                } => {
                    let matched = fields.get(field).is_some_and(|v| v == equals);
                    if matched != *keep_matching {
                        // Filtered record produces no writes; supervisor still advances the cursor!
                        return Ok(Vec::new());
                    }
                }
            }
        }

        // Extract `_id` under the single refusal code `RefusalCode::MissingId`.
        let id_value = match &self.config.id {
            IdRule::FromKey => row.key.clone(),
            IdRule::FromField { field } => fields.remove(field),
            IdRule::FromFields { fields: names } => {
                let mut parts = Vec::with_capacity(names.len());
                for name in names {
                    let Some(val) = fields.get(name) else {
                        return Err(Refusal::new(
                            RefusalCode::MissingId,
                            format!("Missing composite _id field {name:?}"),
                        )
                        .with_field(name.clone())
                        .with_position(row.position.clone()));
                    };
                    if *val == Value::Null {
                        return Err(Refusal::new(
                            RefusalCode::MissingId,
                            format!("Null composite _id field {name:?}"),
                        )
                        .with_field(name.clone())
                        .with_position(row.position.clone()));
                    }
                    parts.push(format!("{val:?}"));
                }
                Some(Value::Utf8(parts.join("|")))
            }
        };
        let id = match id_value {
            Some(v) if v != Value::Null => value_to_entity_id(&v)
                .map_err(|r| r.with_field("_id").with_position(row.position.clone()))?,
            _ => {
                return Err(Refusal::new(
                    RefusalCode::MissingId,
                    "Row is missing required _id",
                )
                .with_field("_id")
                .with_position(row.position.clone()));
            }
        };

        // Extract valid time.
        let (valid_from, valid_to) = match &self.config.valid_time {
            ValidTimeRule::RecordTimestamp => {
                let ts = row.timestamp.ok_or_else(|| {
                    Refusal::new(
                        RefusalCode::MissingTimestamp,
                        "Record has no upstream timestamp for valid_from",
                    )
                    .with_position(row.position.clone())
                })?;
                (ts, None)
            }
            ValidTimeRule::FromFields {
                valid_from,
                valid_to,
            } => {
                let from_val = fields.remove(valid_from).ok_or_else(|| {
                    Refusal::new(
                        RefusalCode::MissingTimestamp,
                        format!("Missing valid_from field {valid_from:?}"),
                    )
                    .with_field(valid_from.clone())
                    .with_position(row.position.clone())
                })?;
                let from = value_to_timestamp(&from_val)
                    .map_err(|r| r.with_field(valid_from.clone()).with_position(row.position.clone()))?;
                let to = match valid_to {
                    Some(name) => match fields.remove(name) {
                        Some(Value::Null) | None => None,
                        Some(v) => Some(
                            value_to_timestamp(&v)
                                .map_err(|r| r.with_field(name.clone()).with_position(row.position.clone()))?,
                        ),
                    },
                    None => None,
                };
                (from, to)
            }
        };

        let write = if row.is_delete {
            SourceWrite::Delete {
                table,
                id,
                valid_from,
                valid_to,
            }
        } else {
            SourceWrite::Put {
                table,
                id,
                doc: fields,
                valid_from,
                valid_to,
            }
        };
        Ok(vec![write])
    }
}

fn flatten_into(
    target: &mut StructFields<Value>,
    prefix: &str,
    delimiter: &str,
    nested: StructFields<Value>,
) {
    for (k, v) in nested {
        let key = format!("{prefix}{delimiter}{k}");
        match v {
            Value::Struct(inner) => flatten_into(target, &key, delimiter, inner),
            other => {
                target.insert(key, other);
            }
        }
    }
}

fn value_to_entity_id(value: &Value) -> Result<EntityId, Refusal> {
    match value {
        Value::I64(v) => Ok(EntityId::I64(*v)),
        Value::I32(v) => Ok(EntityId::I64(i64::from(*v))),
        Value::I16(v) => Ok(EntityId::I64(i64::from(*v))),
        Value::I8(v) => Ok(EntityId::I64(i64::from(*v))),
        Value::Utf8(s) => Ok(EntityId::Utf8(s.clone())),
        Value::Uuid(u) => Ok(EntityId::Uuid(*u)),
        Value::Keyword(k) => Ok(EntityId::Keyword(k.clone())),
        Value::Uri(u) => Ok(EntityId::Uri(u.clone())),
        other => Err(Refusal::new(
            RefusalCode::MissingId,
            format!("Unsupported _id value type {other:?}"),
        )),
    }
}

fn value_to_timestamp(value: &Value) -> Result<Timestamp, Refusal> {
    match value {
        Value::Timestamp { value, unit, .. } => {
            let micros = unit
                .rescale_ticks(*value, rtdb_value::logical::TimeUnit::Microsecond)
                .map_err(|_| Refusal::new(RefusalCode::Overflow, "Timestamp rescale overflow"))?;
            rtdb_record_decode::admit::admit_epoch_micros(micros)
        }
        other => Err(Refusal::new(
            RefusalCode::InvalidTimestamp,
            format!("Expected timestamp value, got {other:?}"),
        )),
    }
}

fn strict_cast(value: &Value, target: CastTarget) -> Result<Value, Refusal> {
    match (value, target) {
        (Value::Bool(b), CastTarget::Bool) => Ok(Value::Bool(*b)),
        (Value::Utf8(s), CastTarget::Bool) => match s.as_str() {
            "true" => Ok(Value::Bool(true)),
            "false" => Ok(Value::Bool(false)),
            _ => Err(Refusal::new(RefusalCode::CastFailed, format!("Cannot cast {s:?} to bool"))),
        },
        (v, CastTarget::I8) => Ok(Value::I8(admit_i8(extract_i64(v)?)?)),
        (v, CastTarget::I16) => Ok(Value::I16(admit_i16(extract_i64(v)?)?)),
        (v, CastTarget::I32) => Ok(Value::I32(admit_i32(extract_i64(v)?)?)),
        (v, CastTarget::I64) => Ok(Value::I64(extract_i64(v)?)),
        (Value::F32(f), CastTarget::F32) => Ok(Value::F32(*f)),
        (Value::F64(f), CastTarget::F32) => Ok(Value::F32(admit_f64_to_f32(*f)?)),
        (Value::I32(i), CastTarget::F64) => Ok(Value::F64(f64::from(*i))),
        (Value::I64(i), CastTarget::F64) => Ok(Value::F64(*i as f64)),
        (Value::F32(f), CastTarget::F64) => Ok(Value::F64(f64::from(*f))),
        (Value::F64(f), CastTarget::F64) => Ok(Value::F64(*f)),
        (Value::Utf8(s), CastTarget::F64) => {
            let f: f64 = s.parse().map_err(|_| Refusal::new(RefusalCode::CastFailed, format!("Invalid f64 {s:?}")))?;
            if !f.is_finite() {
                return Err(Refusal::new(RefusalCode::Overflow, format!("Non-finite float {s:?}")));
            }
            Ok(Value::F64(f))
        }
        (Value::Utf8(s), CastTarget::Utf8) => Ok(Value::Utf8(s.clone())),
        (Value::I64(i), CastTarget::Utf8) => Ok(Value::Utf8(i.to_string())),
        (Value::I32(i), CastTarget::Utf8) => Ok(Value::Utf8(i.to_string())),
        (Value::Bool(b), CastTarget::Utf8) => Ok(Value::Utf8(b.to_string())),
        (Value::Utf8(s), CastTarget::Decimal) => Ok(Value::Decimal(admit_decimal_str(s, None)?)),
        (Value::I64(i), CastTarget::Decimal) => Ok(Value::Decimal(admit_decimal_str(&i.to_string(), None)?)),
        (Value::Utf8(s), CastTarget::Uuid) => Ok(Value::Uuid(admit_uuid_str(s)?)),
        (Value::Uuid(u), CastTarget::Uuid) => Ok(Value::Uuid(*u)),
        (other, target) => Err(Refusal::new(
            RefusalCode::CastFailed,
            format!("Cannot cast {other:?} to {target:?}"),
        )),
    }
}

fn extract_i64(value: &Value) -> Result<i64, Refusal> {
    match value {
        Value::I8(v) => Ok(i64::from(*v)),
        Value::I16(v) => Ok(i64::from(*v)),
        Value::I32(v) => Ok(i64::from(*v)),
        Value::I64(v) => Ok(*v),
        Value::U8(v) => Ok(i64::from(*v)),
        Value::U16(v) => Ok(i64::from(*v)),
        Value::U32(v) => Ok(i64::from(*v)),
        Value::U64(v) => rtdb_record_decode::admit::admit_i64_from_u64(*v),
        Value::F64(v) => admit_f64_to_i64(*v),
        Value::Utf8(s) => s
            .parse::<i64>()
            .map_err(|_| Refusal::new(RefusalCode::CastFailed, format!("Cannot parse {s:?} as i64"))),
        other => Err(Refusal::new(
            RefusalCode::CastFailed,
            format!("Cannot cast {other:?} to integer"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_record_decode::RecordOrigin;
    use rtdb_source_state::{DecodeEnvironment, Lane, Mark, Position, UpstreamId};

    use super::*;

    fn row(fields: StructFields<Value>) -> DecodedRow {
        DecodedRow {
            position: Position {
                upstream: UpstreamId::kafka("c1", "t1").unwrap(),
                lane: Lane::Partition(0),
                mark: Mark::stream(10),
            },
            origin: RecordOrigin::Kafka {
                topic: "orders".into(),
                partition: 0,
            },
            timestamp: Some(Timestamp(1_000_000)),
            key: Some(Value::Utf8("k-1".into())),
            fields,
            is_delete: false,
        }
    }

    #[test]
    fn mirror_routes_transforms_and_filters_under_strict_admission() {
        let ctx = DecodeContext::from_environment(&DecodeEnvironment::default()).unwrap();
        let mirror = Mirror::new(
            MirrorConfig {
                table: TableRule::Routes {
                    routes: vec![TableRoute {
                        origin: "orders".into(),
                        target: TableRef::new("sales", "orders_v2"),
                    }],
                    default: None,
                },
                id: IdRule::FromKey,
                valid_time: ValidTimeRule::RecordTimestamp,
                transforms: vec![
                    RowTransform::Rename { from: "qty".into(), to: "quantity".into() },
                    RowTransform::Cast { field: "quantity".into(), target: CastTarget::I16 },
                    RowTransform::Drop { field: "scratch".into() },
                    RowTransform::Filter {
                        field: "active".into(),
                        equals: Value::Bool(true),
                        keep_matching: true,
                    },
                ],
            },
            ctx,
        )
        .unwrap();

        let mut fields = StructFields::default();
        fields.insert("qty".into(), Value::I64(7));
        fields.insert("scratch".into(), Value::Utf8("drop-me".into()));
        fields.insert("active".into(), Value::Bool(true));

        let writes = mirror.map(&row(fields)).unwrap();
        assert_eq!(writes.len(), 1);
        let SourceWrite::Put { table, id, doc, .. } = &writes[0] else {
            panic!("expected put");
        };
        assert_eq!(table, &TableRef::new("sales", "orders_v2"));
        assert_eq!(id, &EntityId::Utf8("k-1".into()));
        assert_eq!(doc.get("quantity"), Some(&Value::I16(7)));
        assert!(doc.get("scratch").is_none());

        // Filtered record emits no writes (cursor still advances in supervisor).
        let mut inactive = StructFields::default();
        inactive.insert("qty".into(), Value::I64(7));
        inactive.insert("active".into(), Value::Bool(false));
        assert!(mirror.map(&row(inactive)).unwrap().is_empty());

        // Overflow in strict Cast is refused with RefusalCode::Overflow.
        let mut overflow = StructFields::default();
        overflow.insert("qty".into(), Value::I64(100_000));
        overflow.insert("active".into(), Value::Bool(true));
        let err = mirror.map(&row(overflow)).unwrap_err();
        assert_eq!(err.code, RefusalCode::Overflow);
        assert_eq!(err.field_path, vec!["quantity"]);
    }
}
