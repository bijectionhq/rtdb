//! The typed messages of `rtdb.data.v1` and the typed model of `rtdb_tx::typed` they carry.

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_tx::typed::{
    filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey, Predicate, ValidSelect},
    model::{ColumnDef, ColumnType, F32, F64, FieldType, IndexDef, IndexKind, MAX_KEY_BYTES, TableDef, TableName, ValidTime, Value},
    query::{Group, Measure, Projection, Query, RankedCursor, Shape, SpatialArea},
};
use rtdb_value::coord::Cut;
use tonic::Status;

use crate::protocol::{proto, status::invalid_request_status};

fn invalid(message: &'static str) -> Status {
    invalid_request_status(message)
}

pub fn table(table: Option<&proto::Table>) -> Result<TableName, Status> {
    let table = table.ok_or_else(|| invalid("missing typed table"))?;
    TableName::new(&table.schema, &table.name).ok_or_else(|| invalid("a typed table is app.<name> or sys.<name>"))
}

pub fn table_to_wire(table: &TableName) -> proto::Table {
    proto::Table { schema: table.schema.clone(), name: table.name.clone() }
}

pub fn value(wire: Option<&proto::TypedValue>) -> Result<Value, Status> {
    use proto::typed_value::Value as Wire;
    Ok(match wire.and_then(|value| value.value.as_ref()).ok_or_else(|| invalid("missing typed value"))? {
        Wire::Null(_) => Value::Null,
        Wire::Bool(value) => Value::Bool(*value),
        Wire::Int64(value) => Value::Int64(*value),
        Wire::Float64(value) => Value::Float64(F64(*value)),
        Wire::Utf8(value) => Value::Utf8(value.clone()),
        Wire::Binary(value) => Value::Binary(value.to_vec()),
        Wire::TimestampMicros(value) => Value::Timestamp(*value),
        Wire::Id(value) => Value::Id(value.to_vec()),
        Wire::Vector(vector) => Value::Vector(vector.values.iter().map(|item| F32(*item)).collect()),
        Wire::Point(point) => Value::Point { lon: F64(point.lon), lat: F64(point.lat) },
        Wire::List(list) => Value::List(list.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?),
        Wire::Struct(fields) => Value::Struct(
            fields.fields.iter().map(|field| Ok((field.name.clone(), value(field.value.as_ref())?))).collect::<Result<_, Status>>()?,
        ),
    })
}

pub fn value_to_wire(value: &Value) -> proto::TypedValue {
    use proto::typed_value::{self as wire, Value as Wire};
    let value = match value {
        Value::Null => Wire::Null(proto::Empty {}),
        Value::Bool(value) => Wire::Bool(*value),
        Value::Int64(value) => Wire::Int64(*value),
        Value::Float64(F64(value)) => Wire::Float64(*value),
        Value::Utf8(value) => Wire::Utf8(value.clone()),
        Value::Binary(value) => Wire::Binary(Bytes::copy_from_slice(value)),
        Value::Timestamp(value) => Wire::TimestampMicros(*value),
        Value::Id(value) => Wire::Id(Bytes::copy_from_slice(value)),
        Value::Vector(vector) => Wire::Vector(wire::Vector { values: vector.iter().map(|F32(item)| *item).collect() }),
        Value::Point { lon: F64(lon), lat: F64(lat) } => Wire::Point(wire::Point { lon: *lon, lat: *lat }),
        Value::List(values) => Wire::List(wire::Values { values: values.iter().map(value_to_wire).collect() }),
        Value::Struct(fields) => Wire::Struct(wire::Fields {
            fields: fields.iter().map(|(name, value)| wire::Field { name: name.clone(), value: Some(value_to_wire(value)) }).collect(),
        }),
    };
    proto::TypedValue { value: Some(value) }
}

pub fn column_type(ty: Option<&proto::ColumnType>) -> Result<ColumnType, Status> {
    use proto::column_type::Type;
    Ok(match ty.and_then(|ty| ty.r#type.as_ref()).ok_or_else(|| invalid("missing typed column type"))? {
        Type::Bool(_) => ColumnType::Bool,
        Type::Int64(_) => ColumnType::Int64,
        Type::Float64(_) => ColumnType::Float64,
        Type::Utf8(_) => ColumnType::Utf8,
        Type::Binary(_) => ColumnType::Binary,
        Type::Timestamp(_) => ColumnType::Timestamp,
        Type::Id(_) => ColumnType::Id,
        Type::Vector(vector) => ColumnType::Vector { dims: u16::try_from(vector.dims).map_err(|_| invalid("a vector is too wide"))? },
        Type::Point(_) => ColumnType::Point,
        Type::List(element) => ColumnType::List(Box::new(column_type(Some(element))?)),
        Type::Struct(fields) => ColumnType::Struct(fields.fields.iter().map(|field| Ok(FieldType {
            name: field.name.clone(),
            ty: column_type(field.r#type.as_ref())?,
            nullable: field.nullable,
        })).collect::<Result<_, Status>>()?),
    })
}

pub fn definition(def: &proto::TableDef) -> Result<TableDef, Status> {
    use proto::index_def::Kind;
    let def = TableDef {
        table: table(def.table.as_ref())?,
        columns: def.columns.iter().map(|column| {
            let ty = column_type(column.r#type.as_ref())?;
            let backfill = column.backfill.as_ref().map(|backfill| value(Some(backfill))).transpose()?
                .filter(|backfill| *backfill != Value::Null);
            if backfill.as_ref().is_some_and(|backfill| !ty.admits(backfill)) {
                return Err(invalid("a column backfill does not fit its column"));
            }
            Ok(ColumnDef { name: column.name.clone(), ty, nullable: column.nullable, backfill })
        }).collect::<Result<_, Status>>()?,
        indexes: def.indexes.iter().map(|index| Ok(IndexDef {
            name: index.name.clone(),
            kind: match index.kind.as_ref().ok_or_else(|| invalid("missing typed index kind"))? {
                Kind::Ordered(ordered) => IndexKind::Ordered { columns: ordered.columns.clone() },
                Kind::Total(total) => IndexKind::Total { group_by: total.group_by.clone(), sums: total.sums.clone() },
                Kind::Text(column) => IndexKind::Text {
                    column: column.clone(),
                    analyzer: index.text_analyzer.clone().map(TryInto::try_into).transpose()
                        .map_err(|_: String| invalid("unknown typed text analyzer"))?.unwrap_or_default(),
                },
                Kind::Vector(column) => IndexKind::Vector { column: column.clone() },
                Kind::Spatial(column) => IndexKind::Spatial { column: column.clone() },
            },
        })).collect::<Result<_, Status>>()?,
        valid_time: def.valid_time,
        expires: def.expires,
    };
    def.validate().map_err(|_| invalid("an invalid typed table definition"))?;
    Ok(def)
}

pub fn definition_to_wire(def: &TableDef) -> proto::TableDef {
    use proto::index_def::{Kind, Ordered, Total};
    proto::TableDef {
        table: Some(table_to_wire(&def.table)),
        columns: def.columns.iter().map(|column| proto::ColumnDef {
            name: column.name.clone(),
            r#type: Some(column_type_to_wire(&column.ty)),
            nullable: column.nullable,
            backfill: column.backfill.as_ref().map(value_to_wire),
        }).collect(),
        indexes: def.indexes.iter().map(|index| proto::IndexDef {
            name: index.name.clone(),
            kind: Some(match &index.kind {
                IndexKind::Ordered { columns } => Kind::Ordered(Ordered { columns: columns.clone() }),
                IndexKind::Total { group_by, sums } => Kind::Total(Total { group_by: group_by.clone(), sums: sums.clone() }),
                IndexKind::Text { column, .. } => Kind::Text(column.clone()),
                IndexKind::Vector { column } => Kind::Vector(column.clone()),
                IndexKind::Spatial { column } => Kind::Spatial(column.clone()),
            }),
            text_analyzer: match &index.kind {
                IndexKind::Text { analyzer, .. } if *analyzer != Default::default() => Some((*analyzer).into()),
                _ => None,
            },
        }).collect(),
        valid_time: def.valid_time,
        expires: def.expires,
    }
}

fn column_type_to_wire(ty: &ColumnType) -> proto::ColumnType {
    use proto::column_type::{Fields, Type, Vector};
    let ty = match ty {
        ColumnType::Bool => Type::Bool(proto::Empty {}),
        ColumnType::Int64 => Type::Int64(proto::Empty {}),
        ColumnType::Float64 => Type::Float64(proto::Empty {}),
        ColumnType::Utf8 => Type::Utf8(proto::Empty {}),
        ColumnType::Binary => Type::Binary(proto::Empty {}),
        ColumnType::Timestamp => Type::Timestamp(proto::Empty {}),
        ColumnType::Id => Type::Id(proto::Empty {}),
        ColumnType::Vector { dims } => Type::Vector(Vector { dims: u32::from(*dims) }),
        ColumnType::Point => Type::Point(proto::Empty {}),
        ColumnType::List(element) => Type::List(Box::new(column_type_to_wire(element))),
        ColumnType::Struct(fields) => Type::Struct(Fields {
            fields: fields.iter().map(|field| proto::FieldType {
                name: field.name.clone(),
                r#type: Some(column_type_to_wire(&field.ty)),
                nullable: field.nullable,
            }).collect(),
        }),
    };
    proto::ColumnType { r#type: Some(ty) }
}

fn column(column: Option<&proto::Column>) -> Result<Column, Status> {
    use proto::column::Column as Wire;
    Ok(match column.and_then(|column| column.column.as_ref()).ok_or_else(|| invalid("missing typed column"))? {
        Wire::Id(_) => Column::Id,
        Wire::Units(_) => Column::Units,
        Wire::ValidFrom(_) => Column::ValidFrom,
        Wire::ValidTo(_) => Column::ValidTo,
        Wire::Expires(_) => Column::Expires,
        Wire::Field(name) => Column::Field(name.clone()),
    })
}

fn order(order: &[proto::OrderKey]) -> Result<Vec<OrderKey>, Status> {
    order.iter().map(|key| Ok(OrderKey { column: column(key.column.as_ref())?, descending: key.descending })).collect()
}

pub fn keyset(keyset: &proto::Keyset) -> Result<Keyset, Status> {
    Ok(Keyset(keyset.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?))
}

pub fn keyset_to_wire(keyset: &Keyset) -> proto::Keyset {
    proto::Keyset { values: keyset.0.iter().map(value_to_wire).collect() }
}

pub fn filter(filter: &proto::Filter) -> Result<Filter, Status> {
    use proto::filter::Filter as Wire;
    let filters = |filters: &proto::filter::Filters| filters.filters.iter().map(self::filter).collect::<Result<Vec<_>, _>>();
    Ok(match filter.filter.as_ref().ok_or_else(|| invalid("missing typed filter"))? {
        Wire::Compare(compare) => Filter::Compare {
            column: column(compare.column.as_ref())?,
            op: match compare.op() {
                proto::CompareOp::Eq => Compare::Eq,
                proto::CompareOp::Ne => Compare::Ne,
                proto::CompareOp::Lt => Compare::Lt,
                proto::CompareOp::Le => Compare::Le,
                proto::CompareOp::Gt => Compare::Gt,
                proto::CompareOp::Ge => Compare::Ge,
            },
            value: value(compare.value.as_ref())?,
        },
        Wire::In(set) => Filter::In {
            column: column(set.column.as_ref())?,
            values: set.values.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?,
        },
        Wire::Prefix(prefix) => Filter::Prefix { column: column(prefix.column.as_ref())?, prefix: value(prefix.prefix.as_ref())? },
        Wire::IsNull(null) => Filter::IsNull(column(Some(null))?),
        Wire::Contains(contains) => Filter::Contains { column: column(contains.column.as_ref())?, value: value(contains.value.as_ref())? },
        Wire::Keyset(bound) => Filter::Keyset {
            order: order(&bound.order)?,
            key: keyset(bound.key.as_ref().ok_or_else(|| invalid("missing keyset"))?)?,
            side: match bound.side() {
                proto::KeysetSide::After => KeysetSide::After,
                proto::KeysetSide::Through => KeysetSide::Through,
            },
        },
        Wire::And(all) => Filter::And(filters(all)?),
        Wire::Or(any) => Filter::Or(filters(any)?),
        Wire::Not(inner) => Filter::Not(Box::new(self::filter(inner)?)),
    })
}

fn valid_select(select: Option<&proto::ValidSelect>) -> Result<ValidSelect, Status> {
    use proto::valid_select::Select;
    Ok(match select.and_then(|select| select.select.as_ref()) {
        None | Some(Select::All(_)) => ValidSelect::All,
        Some(Select::AtMicros(at)) => ValidSelect::At(*at),
        Some(Select::Overlaps(range)) => ValidSelect::Overlaps(
            ValidTime::new(range.from_micros, range.to_micros).ok_or_else(|| invalid("an empty valid-time range"))?,
        ),
    })
}

pub fn predicate(predicate: Option<&proto::Predicate>) -> Result<Predicate, Status> {
    let predicate = predicate.ok_or_else(|| invalid("missing typed predicate"))?;
    let places: BTreeSet<Vec<u8>> = predicate.places.iter().map(|place| place.to_vec()).collect();
    let families: BTreeSet<Vec<u8>> = predicate.families.iter().map(|family| family.to_vec()).collect();
    // Neither places nor families selects every place, which admission grants the writer epoch alone.
    if places.len() + families.len() > rtdb_tx::typed::model::MAX_PLACES {
        return Err(invalid("a predicate names at most 64 places and families"));
    }
    Ok(Predicate {
        table: table(predicate.table.as_ref())?,
        places,
        families,
        valid: valid_select(predicate.valid.as_ref())?,
        filter: predicate.filter.as_ref().map(filter).transpose()?,
    })
}

fn projection(projection: Option<&proto::Projection>) -> Projection {
    use proto::projection::Projection as Wire;
    match projection.and_then(|projection| projection.projection.as_ref()) {
        Some(Wire::Columns(columns)) => Projection::Columns(columns.names.iter().cloned().collect()),
        Some(Wire::All(_)) | None => Projection::All,
    }
}

pub fn query(query: &proto::Query) -> Result<Query, Status> {
    use proto::{query::{Shape as Wire, spatial::Area}, measure::Measure as WireMeasure};
    let shape = match query.shape.as_ref().ok_or_else(|| invalid("missing query shape"))? {
        Wire::Rows(rows) => Shape::Rows {
            project: projection(rows.project.as_ref()),
            order: order(&rows.order)?,
            limit: rows.limit,
            after: rows.after.as_ref().map(keyset).transpose()?,
        },
        Wire::Count(_) => Shape::Count,
        Wire::Aggregate(aggregate) => Shape::Aggregate {
            group_by: aggregate.group_by.clone(),
            measures: aggregate.measures.iter().map(|measure| Ok(match measure.measure.as_ref().ok_or_else(|| invalid("missing measure"))? {
                WireMeasure::Count(_) => Measure::Count,
                WireMeasure::Sum(column) => Measure::Sum(column.clone()),
                WireMeasure::Min(column) => Measure::Min(column.clone()),
                WireMeasure::Max(column) => Measure::Max(column.clone()),
            })).collect::<Result<_, Status>>()?,
        },
        Wire::Total(total) => Shape::Total {
            index: total.index.clone(),
            group: total.group.iter().map(|item| value(Some(item))).collect::<Result<_, _>>()?,
        },
        Wire::Text(text) => Shape::Text {
            index: text.index.clone(), query: text.query.clone(), project: projection(text.project.as_ref()), limit: text.limit,
            after: text.after.as_ref().map(ranked_cursor).transpose()?,
        },
        Wire::Vector(vector) => Shape::Vector {
            index: vector.index.clone(),
            vector: vector.vector.iter().map(|item| F32(*item)).collect(),
            project: projection(vector.project.as_ref()),
            limit: vector.limit,
        },
        Wire::Spatial(spatial) => Shape::Spatial {
            index: spatial.index.clone(),
            area: match spatial.area.as_ref().ok_or_else(|| invalid("missing spatial area"))? {
                Area::Within(within) => SpatialArea::Within {
                    west: F64(within.west), south: F64(within.south), east: F64(within.east), north: F64(within.north),
                },
                Area::Near(near) => SpatialArea::Near { lon: F64(near.lon), lat: F64(near.lat), radius_m: F64(near.radius_m) },
            },
            project: projection(spatial.project.as_ref()),
            limit: spatial.limit,
        },
    };
    Ok(Query { predicate: predicate(query.predicate.as_ref())?, shape })
}

fn ranked_cursor(cursor: &proto::RankedCursor) -> Result<RankedCursor, Status> {
    let cut = cursor.cut.as_ref().ok_or_else(|| invalid("a ranked cursor must name its cut"))?;
    let database = cut.database_id.as_ref().try_into().map_err(|_| invalid("a ranked cursor database id must hold 16 bytes"))?;
    if !cursor.score.is_finite() || !(1..=MAX_KEY_BYTES).contains(&cursor.id.len()) || !(1..=MAX_KEY_BYTES).contains(&cursor.place.len()) {
        return Err(invalid("a ranked cursor must name a finite score, id and place"));
    }
    Ok(RankedCursor {
        cut: Cut::new(database, cut.position),
        generation: cursor.generation.as_ref().try_into().map_err(|_| invalid("a ranked cursor generation must hold 32 bytes"))?,
        ranking: cursor.ranking.as_ref().try_into().map_err(|_| invalid("a ranked cursor ranking must hold 32 bytes"))?,
        score: F64(cursor.score),
        id: cursor.id.to_vec(),
        place: cursor.place.to_vec(),
        system_from: cursor.system_from_micros,
        ordinal: cursor.ordinal,
    })
}

pub fn ranked_cursor_to_wire(cursor: &RankedCursor) -> proto::RankedCursor {
    proto::RankedCursor {
        cut: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(&cursor.cut.database_id()),
            position: cursor.cut.position(),
            time_micros: None,
        }),
        generation: Bytes::copy_from_slice(&cursor.generation),
        ranking: Bytes::copy_from_slice(&cursor.ranking),
        score: cursor.score.0,
        id: Bytes::copy_from_slice(&cursor.id),
        place: Bytes::copy_from_slice(&cursor.place),
        system_from_micros: cursor.system_from,
        ordinal: cursor.ordinal,
    }
}

/// Resolves text continuations before routing so the catalog and a replica both serve the same exact cut.
pub fn pin_ranked_read(request: &mut proto::ReadRequest) -> Result<(), Status> {
    for query in &request.queries {
        let Some(proto::query::Shape::Text(text)) = &query.shape else { continue };
        let Some(after) = &text.after else { continue };
        let cut = ranked_cursor(after)?.cut;
        let database = cut.database_id();
        if request.min_cut.is_some() || request.at.is_some_and(|at| at != cut.position())
            || request.database_id.as_deref().is_some_and(|asked| asked != database.as_slice())
        {
            return Err(invalid("a ranked cursor must agree with the exact cut of the read"));
        }
        request.at = Some(cut.position());
        request.database_id = Some(Bytes::copy_from_slice(&database));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_ranked_cursor_round_trips_and_selects_its_exact_read_cut() {
        let cursor = RankedCursor {
            cut: Cut::new([1; 16], 21),
            generation: [2; 32],
            ranking: [3; 32],
            score: F64(0.75),
            id: b"a".to_vec(),
            place: b"tenant".to_vec(),
            system_from: 123,
            ordinal: 7,
        };
        let after = ranked_cursor_to_wire(&cursor);
        assert_eq!(ranked_cursor(&after).unwrap(), cursor);
        let mut request = proto::ReadRequest {
            queries: vec![proto::Query {
                predicate: None,
                shape: Some(proto::query::Shape::Text(proto::query::Text { after: Some(after), ..Default::default() })),
            }],
            ..Default::default()
        };
        pin_ranked_read(&mut request).unwrap();
        assert_eq!(request.at, Some(21));
        assert_eq!(request.database_id.as_deref(), Some(&[1; 16][..]));
        request.at = Some(22);
        assert!(pin_ranked_read(&mut request).is_err());
    }
}

pub fn group_to_wire(group: &Group) -> proto::Group {
    proto::Group { key: group.key.iter().map(value_to_wire).collect(), measures: group.measures.iter().map(value_to_wire).collect() }
}

/// The selection of one typed change-feed interest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Selection {
    pub table: TableName,
    /// Empty places and families select every place.
    pub places: BTreeSet<Vec<u8>>,
    pub families: BTreeSet<Vec<u8>>,
    pub filter: Option<Filter>,
    pub ids_only: bool,
}

impl Selection {
    /// Whether the selection names no place and no family, and so follows every place of its table: admission grants
    /// it only to the database's writer epoch.
    pub fn every_place(&self) -> bool { self.places.is_empty() && self.families.is_empty() }
}

/// A selection, refusing a place or family no storage key can hold (longer than a key's two-byte place length).
pub fn selection(selection: &proto::Selection) -> Result<Selection, Status> {
    let keyable = |bytes: &[u8]| bytes.len() <= usize::from(u16::MAX);
    if !selection.places.iter().chain(&selection.families).all(|bytes| keyable(bytes)) {
        return Err(crate::protocol::status::invalid_request_status("a selected place or family is longer than any key holds"));
    }
    Ok(Selection {
        table: table(selection.table.as_ref())?,
        places: selection.places.iter().map(|place| place.to_vec()).collect(),
        families: selection.families.iter().map(|family| family.to_vec()).collect(),
        filter: selection.filter.as_ref().map(filter).transpose()?,
        ids_only: selection.ids_only,
    })
}

/// The rows a submit carries, by table, decoded without definitions: the judge checks each put against its table.
pub fn submit_rows(rows: &[proto::TableRows]) -> Result<BTreeMap<TableName, Vec<rtdb_tx::typed::model::Row>>, Status> {
    rows.iter().map(|rows| Ok((table(rows.table.as_ref())?, super::typed_rows::decode_untyped(&rows.arrow_ipc)?))).collect()
}
