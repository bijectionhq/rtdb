use std::{collections::BTreeMap, sync::Arc};

use arrow_array::{
    ArrayRef,
    builder::{ArrayBuilder, BooleanBuilder, Date32Builder, DurationNanosecondBuilder, Float64Builder, Int32Builder,
        Int64Builder, MapBuilder, StringBuilder, StructBuilder, TimestampMicrosecondBuilder},
};
use arrow_schema::Field;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_plan::{Scan, TableBinding};
use rtdb_query_columnar::{Column, ColumnBatch};
use {rtdb_value::{error::{Anomaly, Result}, logical::LogicalType}, rtdb_columnar::object_keys::TrieKey};

type Tags = MapBuilder<StringBuilder, StringBuilder>;

pub enum Cell<'a> {
    Str(&'a str), Strings(&'a [String]), Type(&'a LogicalType), TrieKey(&'a TrieKey), Char(char), I32(i32), I64(i64), F64(f64), Bool(bool), Date(i32), Duration(i64),
    Tags(&'a BTreeMap<String, String>), Temporal(&'a rtdb_format::log::proto::TemporalMetadata), Null,
}

pub struct CatalogColumns {
    fields: Vec<(Arc<Field>, LogicalType, Option<Box<dyn ArrayBuilder>>)>,
    rows: usize,
    reservation: Arc<MemoryReservation>,
    bound: usize,
}

impl CatalogColumns {
    pub fn new(scan: &Scan, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bound = scan.columns.iter().try_fold(256, |bytes, field| {
            let layout = checked(scale(field.name.len(), 4)?, scale(field.data_type.retained_bytes()?, 8)?)?;
            checked(bytes, checked(1024, layout)?)
        })?;
        let reservation = memory.reserve(bound)?;
        let fields = scan.columns.iter().map(|field| {
            let logical = runtime_scan_type(&scan.table, field);
            let field = rtdb_columnar::to_field(&field.name, &logical)?;
            let builder: Option<Box<dyn ArrayBuilder>> = match field.data_type() {
                arrow_schema::DataType::Map(entries, _) => {
                    let arrow_schema::DataType::Struct(fields) = entries.data_type() else { unreachable!() };
                    let names = arrow_array::builder::MapFieldNames { entry: entries.name().clone(), key: fields[0].name().clone(), value: fields[1].name().clone() };
                    Some(Box::new(Tags::new(Some(names), StringBuilder::with_capacity(0, 0), StringBuilder::with_capacity(0, 0))
                        .with_keys_field(Arc::clone(&fields[0])).with_values_field(Arc::clone(&fields[1]))))
                }
                arrow_schema::DataType::Null => None,
                ty => Some(arrow_array::builder::make_builder(ty, 0)),
            };
            Ok((Arc::new(field), logical, builder))
        }).collect::<Result<_>>()?;
        Ok(Self { fields, rows: 0, reservation, bound })
    }

    pub fn push<'a>(&mut self, mut cell: impl FnMut(&str) -> Result<Cell<'a>>) -> Result<()> {
        for (field, _, builder) in &mut self.fields {
            let Some(builder) = builder else { continue; };
            let value = cell(field.name())?;
            let _text_scratch = match &value {
                Cell::Type(ty) => Some(self.reservation.budget().reserve(type_scratch_bound(ty)?)?),
                Cell::TrieKey(key) => Some(self.reservation.budget().reserve(checked(512, scale(key.part().len(), 4)?)?)?),
                _ => None,
            };
            let rendered = match &value {
                Cell::Type(ty) => Some(ty.to_edn()?),
                Cell::TrieKey(key) => Some(key.to_string()),
                _ => None,
            };
            let value = match rendered.as_deref() {
                Some(text) => Cell::Str(text),
                None => value,
            };
            let buffer_bytes = match &value {
                Cell::Str(value) => checked(5, value.len())?,
                Cell::Strings(values) => values.iter().try_fold(5, |bytes, item| checked(bytes, checked(5, item.len())?))?,
                Cell::Char(value) => 5 + value.len_utf8(),
                Cell::I32(_) | Cell::Date(_) => 5,
                Cell::I64(_) | Cell::F64(_) | Cell::Duration(_) => 9,
                Cell::Bool(_) => 2,
                Cell::Tags(tags) => tags.iter().try_fold(5, |bytes, (key, value)| {
                    checked(bytes, checked(10, checked(key.len(), value.len())?)?)
                })?,
                Cell::Temporal(_) => 55,
                Cell::Null => match field.data_type() {
                    arrow_schema::DataType::Struct(children) => checked(1, scale(children.len(), 9)?)?,
                    _ => 9,
                },
                Cell::Type(_) | Cell::TrieKey(_) => unreachable!(),
            };
            // Buffer growth can briefly keep both the old and new capacities live.
            self.bound = checked(self.bound, scale(buffer_bytes, 4)?)?;
            Arc::get_mut(&mut self.reservation).expect("A catalog page owns its allocation").grow_to(self.bound)?;
            let builder = builder.as_any_mut();
            macro_rules! primitive {
                ($builder:ty, $value:expr) => {{
                    builder.downcast_mut::<$builder>().ok_or_else(catalog_layout)?.append_value($value);
                }};
            }
            match value {
                Cell::Str(value) => primitive!(StringBuilder, value),
                Cell::Strings(values) => {
                    let list = builder.downcast_mut::<arrow_array::builder::ListBuilder<Box<dyn ArrayBuilder>>>().ok_or_else(catalog_layout)?;
                    let items = list.values().as_any_mut().downcast_mut::<StringBuilder>().ok_or_else(catalog_layout)?;
                    for item in values { items.append_value(item); }
                    list.append(true);
                }
                Cell::Char(value) => primitive!(StringBuilder, value.encode_utf8(&mut [0; 4])),
                Cell::I32(value) => primitive!(Int32Builder, value),
                Cell::I64(value) => primitive!(Int64Builder, value),
                Cell::F64(value) => primitive!(Float64Builder, value),
                Cell::Bool(value) => primitive!(BooleanBuilder, value),
                Cell::Date(value) => primitive!(Date32Builder, value),
                Cell::Duration(value) => primitive!(DurationNanosecondBuilder, value),
                Cell::Tags(tags) => {
                    let map = builder.downcast_mut::<Tags>().ok_or_else(catalog_layout)?;
                    for (key, value) in tags { map.keys().append_value(key); map.values().append_value(value); }
                    map.append(true).map_err(catalog_arrow)?;
                }
                Cell::Temporal(metadata) => {
                    let structure = builder.downcast_mut::<StructBuilder>().ok_or_else(catalog_layout)?;
                    let arrow_schema::DataType::Struct(fields) = field.data_type() else { return Err(catalog_layout()); };
                    for (index, child) in fields.iter().enumerate() {
                        let value = match child.name().as_str() {
                            "min_valid_from" => metadata.min_valid_from.unwrap_or(i64::MAX),
                            "max_valid_from" => metadata.max_valid_from.unwrap_or(i64::MIN),
                            "min_valid_to" => metadata.min_valid_to.unwrap_or(i64::MAX),
                            "max_valid_to" => metadata.max_valid_to.unwrap_or(i64::MIN),
                            "min_system_from" => metadata.min_system_from.unwrap_or(i64::MAX),
                            "max_system_from" => metadata.max_system_from.unwrap_or(i64::MIN),
                            _ => return Err(catalog_layout()),
                        };
                        structure.field_builder::<TimestampMicrosecondBuilder>(index).ok_or_else(catalog_layout)?.append_value(value);
                    }
                    structure.append(true);
                }
                Cell::Null => {
                    if let Some(builder) = builder.downcast_mut::<StringBuilder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<Int32Builder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<Int64Builder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<Float64Builder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<BooleanBuilder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<Date32Builder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<DurationNanosecondBuilder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<TimestampMicrosecondBuilder>() { builder.append_null(); }
                    else if let Some(builder) = builder.downcast_mut::<StructBuilder>() {
                        for index in 0..builder.num_fields() {
                            builder.field_builder::<TimestampMicrosecondBuilder>(index).ok_or_else(catalog_layout)?.append_null();
                        }
                        builder.append(false);
                    }
                    else if let Some(builder) = builder.downcast_mut::<arrow_array::builder::ListBuilder<Box<dyn ArrayBuilder>>>() { builder.append(false); }
                    else { return Err(catalog_layout()); }
                }
                Cell::Type(_) | Cell::TrieKey(_) => unreachable!(),
            }
        }
        self.rows += 1;
        Ok(())
    }

    pub fn row_count(&self) -> usize { self.rows }

    pub fn finish(self) -> Result<ColumnBatch> {
        let Self { fields, rows, mut reservation, .. } = self;
        let mut columns = Vec::with_capacity(fields.len());
        let mut retained = checked(256, scale(columns.capacity(), std::mem::size_of::<Column>())?)?;
        for (field, logical, builder) in fields {
            let array: ArrayRef = builder.map_or_else(|| arrow_array::new_null_array(field.data_type(), rows), |mut builder| builder.finish());
            let actual = Arc::new(field.as_ref().clone().with_data_type(array.data_type().clone())
                .with_nullable(field.is_nullable() || array.null_count() != 0));
            let logical = (field.data_type() == actual.data_type() && logical != LogicalType::Nothing)
                .then(|| if actual.is_nullable() && !field.is_nullable() { logical.maybe() } else { logical });
            retained = checked(retained, checked(array.get_array_memory_size(), actual.size())?)?;
            retained = checked(retained, logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?)?;
            columns.push(Column::Arrow { array, field: actual, logical });
        }
        if retained > reservation.bytes() { return Err(Anomaly::fault("rtdb.query/catalog-allocation-bound", "System catalog rows exceed their reserved allocation")); }
        Arc::get_mut(&mut reservation).expect("A catalog batch owns its allocation").shrink_to(retained)?;
        Ok(ColumnBatch::sharing(columns, rows, reservation))
    }
}

fn catalog_layout() -> Anomaly { invalid("catalog-layout", "Catalog value differs from its Arrow field") }
fn catalog_arrow(error: arrow_schema::ArrowError) -> Anomaly { invalid("catalog-layout", error) }

pub fn checked(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(size_error) }
pub fn scale(bytes: usize, factor: usize) -> Result<usize> { bytes.checked_mul(factor).ok_or_else(size_error) }
pub fn size_error() -> Anomaly { invalid("catalog-size", "Catalog allocation size exceeds usize") }

pub fn type_scratch_bound(ty: &LogicalType) -> Result<usize> { checked(512, scale(ty.retained_bytes()?, 32)?) }

pub fn runtime_scan_type(table: &TableBinding, field: &rtdb_plan::Field) -> LogicalType {
    if super::definition(&table.name.table).is_some() && !table.columns.contains_key(&field.name) { LogicalType::Null }
    else { rtdb_columnar::execution_type(&field.data_type) }
}

fn invalid(code: &str, message: impl std::fmt::Display) -> Anomaly {
    Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}
