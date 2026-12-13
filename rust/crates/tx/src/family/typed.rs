//! The typed-table vocabulary of an adapter submission as the tx outcome/retry family carries it: its values, tables,
//! definitions and predicates, the [`Submit`] a canonical request carries and the adapter fingerprint digests, and the
//! writes and recorded results a submit frame carries.
//!
//! Every set travels ascending and every map in key order, so a value has one encoding; a decoder refuses a repeated
//! member of a set or key of a map, and a value its type does not admit, with [`super::INVALID`].

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_index::projection::RouterScheme;
use rtdb_value::labels::{Visibility};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{array, invalid, narrow, proto, required, table_of, table_ref, unboxed};
use rtdb_typed::{bound::RuntimeBound, escrow};
use rtdb_typed::submit::{BoundGroup, ExpiredEvent, AdmittedBoundFit, UniqueCondition, UniqueGroup};
use rtdb_typed::submit::{SystemOrigin, AddResult, Alternative, AssertionGroup, BoundedAdd, BoundedAddGroup, Branch, Condition, DeleteValidTime, EraseUnits, Guard, HistoryWindow, Hold, HoldAt, Instant, Key, Lineage, Mutation, PutRow, RowDeadlineAddress, RowDeadlineCancelled, RowDeadlineEdit, RowDeadlineEdited, Submit, Term, VersionAt, Write};
use rtdb_index::total::Overflow;
use rtdb_typed::filter::{IndexedMembership, MembershipInterval, MembershipIntervalSet, MembershipRegistry, MembershipSelector, PlaceSetSelector, PlaceSetUnion};
use rtdb_typed::{filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey, Predicate, ValidSelect}, model::{ColumnDef, ColumnType, F32, F64, FieldType, IndexDef, IndexKind, Row, StageLease, StagedIndex, TableDef, TableName, ValidTime, Value}};

pub(crate) fn table(table: &TableName) -> proto::TypedTable {
    proto::TypedTable { schema: Some(table.schema.clone()), name: Some(table.name.clone()) }
}

pub(crate) fn table_name_of(table: Option<proto::TypedTable>) -> Result<TableName> {
    let table = required(table, "a typed table")?;
    let schema = required(table.schema, "a typed table's schema")?;
    let name = required(table.name, "a typed table's name")?;
    TableName::new(&schema, &name).ok_or_else(|| invalid("A typed table is app.<name> or sys.<name>"))
}

/// `members` as the family carries a set: ascending, each once.
pub(crate) fn set(members: &BTreeSet<Vec<u8>>) -> Vec<Vec<u8>> { members.iter().cloned().collect() }

/// The set `members` carries, refusing a member carried twice.
pub(crate) fn set_of(members: Vec<Vec<u8>>, name: &str) -> Result<BTreeSet<Vec<u8>>> {
    let count = members.len();
    let set: BTreeSet<_> = members.into_iter().collect();
    if set.len() != count {
        return Err(invalid(format!("A tx outcome record names one member of {name} twice")));
    }
    Ok(set)
}

pub(crate) fn value(value: &Value) -> proto::TypedValue {
    use proto::typed_value::{Decimal, Field, Kind, List, Point, Struct, Vector};
    let kind = match value {
        Value::Null => Kind::Null(proto::Empty {}),
        Value::Bool(value) => Kind::Bool(*value),
        Value::Int64(value) => Kind::Int64(*value),
        Value::Float64(F64(value)) => Kind::Float64(value.to_bits()),
        Value::Decimal { scale, unscaled } => Kind::Decimal(Decimal { unscaled: unscaled.to_be_bytes().to_vec(), scale: u32::from(*scale) }),
        Value::Utf8(value) => Kind::Utf8(value.clone()),
        Value::Binary(value) => Kind::Binary(value.clone()),
        Value::Timestamp(value) => Kind::Timestamp(*value),
        Value::Id(value) => Kind::Id(value.clone()),
        Value::Vector(components) => Kind::Vector(Vector { components: components.iter().map(|F32(component)| component.to_bits()).collect() }),
        Value::Point { lon: F64(lon), lat: F64(lat) } => Kind::Point(Point { lon: Some(lon.to_bits()), lat: Some(lat.to_bits()) }),
        Value::List(values) => Kind::List(List { values: values.iter().map(self::value).collect() }),
        Value::Struct(fields) => Kind::Struct(Struct {
            fields: fields.iter().map(|(name, value)| Field { name: Some(name.clone()), value: Some(self::value(value)) }).collect(),
        }),
    };
    proto::TypedValue { kind: Some(kind) }
}

pub(crate) fn value_of(value: Option<proto::TypedValue>) -> Result<Value> {
    use proto::typed_value::Kind;
    Ok(match required(required(value, "a typed value")?.kind, "a typed value's kind")? {
        Kind::Null(_) => Value::Null,
        Kind::Bool(value) => Value::Bool(value),
        Kind::Int64(value) => Value::Int64(value),
        Kind::Float64(bits) => Value::Float64(F64(f64::from_bits(bits))),
        Kind::Decimal(decimal) => {
            let unscaled = i128::from_be_bytes(array(decimal.unscaled, "a decimal coefficient")?);
            Value::decimal(unscaled, decimal.scale).ok_or_else(|| invalid("A decimal coefficient or scale exceeds Decimal128 precision"))?
        }
        Kind::Utf8(value) => Value::Utf8(value),
        Kind::Binary(value) => Value::Binary(value),
        Kind::Timestamp(value) => Value::Timestamp(value),
        Kind::Id(value) => Value::Id(value),
        Kind::Vector(vector) => Value::Vector(vector.components.into_iter().map(|bits| F32(f32::from_bits(bits))).collect()),
        Kind::Point(point) => Value::Point {
            lon: F64(f64::from_bits(required(point.lon, "a point's longitude")?)),
            lat: F64(f64::from_bits(required(point.lat, "a point's latitude")?)),
        },
        Kind::List(list) => Value::List(list.values.into_iter().map(|item| value_of(Some(item))).collect::<Result<_>>()?),
        Kind::Struct(fields) => {
            let mut decoded = BTreeMap::new();
            for field in fields.fields {
                if decoded.insert(required(field.name, "a struct field's name")?, value_of(field.value)?).is_some() {
                    return Err(invalid("A tx outcome record names one typed struct field twice"));
                }
            }
            Value::Struct(decoded)
        }
    })
}

fn values_of(values: Vec<proto::TypedValue>) -> Result<Vec<Value>> {
    values.into_iter().map(|item| value_of(Some(item))).collect()
}

pub(crate) fn valid_time(valid: ValidTime) -> proto::TypedValidTime {
    proto::TypedValidTime { from: Some(valid.from), to: valid.to }
}

pub(crate) fn valid_time_of(valid: Option<proto::TypedValidTime>) -> Result<ValidTime> {
    let valid = required(valid, "a typed valid time")?;
    Ok(ValidTime { from: required(valid.from, "a typed valid time's start")?, to: valid.to })
}

fn column_type(ty: &ColumnType) -> proto::TypedColumnType {
    use proto::typed_column_type::{Decimal, Fields, Kind};
    let kind = match ty {
        ColumnType::Bool => Kind::Bool(proto::Empty {}),
        ColumnType::Int64 => Kind::Int64(proto::Empty {}),
        ColumnType::Float64 => Kind::Float64(proto::Empty {}),
        ColumnType::Decimal { precision, scale } => Kind::Decimal(Decimal { precision: u32::from(*precision), scale: u32::from(*scale) }),
        ColumnType::Utf8 => Kind::Utf8(proto::Empty {}),
        ColumnType::Binary => Kind::Binary(proto::Empty {}),
        ColumnType::Timestamp => Kind::Timestamp(proto::Empty {}),
        ColumnType::Id => Kind::Id(proto::Empty {}),
        ColumnType::Vector { dims } => Kind::VectorDims(u32::from(*dims)),
        ColumnType::Point => Kind::Point(proto::Empty {}),
        ColumnType::List(item) => Kind::List(column_type(item).into()),
        ColumnType::Struct(fields) => Kind::Struct(Fields {
            fields: fields.iter().map(|field| proto::TypedFieldType {
                name: Some(field.name.clone()), column_type: Some(column_type(&field.ty)), nullable: Some(field.nullable),
            }).collect(),
        }),
    };
    proto::TypedColumnType { kind: Some(kind) }
}

fn column_type_of(ty: Option<proto::TypedColumnType>) -> Result<ColumnType> {
    use proto::typed_column_type::Kind;
    Ok(match required(required(ty, "a column type")?.kind, "a column type's kind")? {
        Kind::Bool(_) => ColumnType::Bool,
        Kind::Int64(_) => ColumnType::Int64,
        Kind::Float64(_) => ColumnType::Float64,
        Kind::Decimal(decimal) => ColumnType::decimal(decimal.precision, decimal.scale)
            .ok_or_else(|| invalid("A decimal column requires 1 to 38 digits and scale at most precision"))?,
        Kind::Utf8(_) => ColumnType::Utf8,
        Kind::Binary(_) => ColumnType::Binary,
        Kind::Timestamp(_) => ColumnType::Timestamp,
        Kind::Id(_) => ColumnType::Id,
        Kind::VectorDims(dims) => ColumnType::Vector { dims: narrow(dims, "vector width")? },
        Kind::Point(_) => ColumnType::Point,
        Kind::List(item) => ColumnType::List(Box::new(column_type_of(Some(unboxed::<proto::TypedColumnType>(item)))?)),
        Kind::Struct(fields) => ColumnType::Struct(fields.fields.into_iter().map(|field| Ok(FieldType {
            name: required(field.name, "a struct field type's name")?,
            ty: column_type_of(field.column_type)?,
            nullable: required(field.nullable, "a struct field type's nullability")?,
        })).collect::<Result<_>>()?),
    })
}

fn index_def(index: &IndexDef) -> proto::TypedIndexDef {
    use proto::typed_index_def::{Kind, Ordered, Total};
    proto::TypedIndexDef {
        name: Some(index.name.clone()),
        kind: Some(match &index.kind {
            IndexKind::Ordered { columns } => Kind::Ordered(Ordered { columns: columns.clone() }),
            IndexKind::Total { group_by, sums, keeps_erased, overflow, on_expire, bound } => Kind::Total(Total {
                group_by: group_by.clone(), sums: sums.clone(), keeps_erased: *keeps_erased,
                bound: bound.as_ref().map(|bound| proto::typed_index_def::total::Bound {
                    sum: bound.sum.clone(), max: bound.max, scope: bound.scope.clone(),
                }),
                overflow: (*overflow == Overflow::Clamp).then_some(proto::Overflow::Clamp as i32),
                on_expire: match on_expire {
                    rtdb_typed::model::OnExpire::Drop => proto::typed_index_def::total::OnExpire::Drop,
                    rtdb_typed::model::OnExpire::Fold => proto::typed_index_def::total::OnExpire::Fold,
                } as i32,
            }),
            IndexKind::Text { column, .. } => Kind::Text(column.clone()),
            IndexKind::Vector { column, router: RouterScheme::LearnedPerPlace, .. } => Kind::Vector(column.clone()),
            IndexKind::Spatial { column, .. } => Kind::Spatial(column.clone()),
        }),
        text_analyzer: match &index.kind {
            IndexKind::Text { analyzer, .. } if *analyzer != Default::default() => Some((*analyzer).into()),
            _ => None,
        },
        text_filter_fields: match &index.kind {
            IndexKind::Text { filter_fields, .. } => filter_fields.clone(),
            _ => Vec::new(),
        },
        vector_filter_fields: match &index.kind {
            IndexKind::Vector { filter_fields, .. } => filter_fields.clone(),
            _ => Vec::new(),
        },
        vector_recall: match &index.kind {
            IndexKind::Vector { recall, .. } => recall.map(|target| target.0),
            _ => None,
        },
        vector_model: match &index.kind {
            IndexKind::Vector { model, .. } => model.clone(),
            _ => None,
        },
        spatial_partition_fields: match &index.kind {
            IndexKind::Spatial { partition_fields, .. } => partition_fields.clone(),
            _ => Vec::new(),
        },
    }
}

fn index_def_of(index: proto::TypedIndexDef) -> Result<IndexDef> {
    use proto::typed_index_def::Kind;
    let kind = required(index.kind, "an index's kind")?;
    if !matches!(&kind, Kind::Text(_)) && !index.text_filter_fields.is_empty() {
        return Err(invalid("text filter fields require a text index"));
    }
    if !matches!(&kind, Kind::Vector(_)) && (!index.vector_filter_fields.is_empty() || index.vector_recall.is_some() || index.vector_model.is_some()) {
        return Err(invalid("vector options require a vector index"));
    }
    if !matches!(&kind, Kind::Spatial(_)) && !index.spatial_partition_fields.is_empty() {
        return Err(invalid("spatial partition fields require a spatial index"));
    }
    Ok(IndexDef {
        name: required(index.name, "an index's name")?,
        kind: match kind {
            Kind::Ordered(ordered) => IndexKind::Ordered { columns: ordered.columns },
            Kind::Total(total) => IndexKind::Total {
                group_by: total.group_by, sums: total.sums, keeps_erased: total.keeps_erased,
                bound: total.bound.map(|bound| rtdb_typed::model::TotalBound::new(bound.sum, bound.max, bound.scope)),
                on_expire: match proto::typed_index_def::total::OnExpire::try_from(total.on_expire) {
                    Ok(proto::typed_index_def::total::OnExpire::Drop) => rtdb_typed::model::OnExpire::Drop,
                    Ok(proto::typed_index_def::total::OnExpire::Fold) => rtdb_typed::model::OnExpire::Fold,
                    Err(_) => return Err(invalid("A total requires a recognized expiry policy")),
                },
                overflow: match total.overflow.map(proto::Overflow::try_from) {
                    None | Some(Ok(proto::Overflow::Refuse)) => Overflow::Refuse,
                    Some(Ok(proto::Overflow::Clamp)) => Overflow::Clamp,
                    Some(Ok(proto::Overflow::Unspecified) | Err(_)) => return Err(invalid("A total requires a recognized overflow policy")),
                },
            },
            Kind::Text(column) => IndexKind::Text {
                column,
                analyzer: index.text_analyzer.map(TryInto::try_into).transpose()
                    .map_err(|message: String| invalid(message))?.unwrap_or_default(),
                filter_fields: index.text_filter_fields,
            },
            Kind::Vector(column) => IndexKind::Vector {
                column, filter_fields: index.vector_filter_fields, recall: index.vector_recall.map(F64),
                model: index.vector_model,
                router: RouterScheme::LearnedPerPlace,
            },
            Kind::Spatial(column) => IndexKind::Spatial { column, partition_fields: index.spatial_partition_fields },
        },
    })
}

fn column_def(column: &ColumnDef) -> proto::TypedColumnDef {
    proto::TypedColumnDef {
        name: Some(column.name.clone()),
        column_type: Some(column_type(&column.ty)),
        nullable: Some(column.nullable),
        backfill: column.backfill.as_ref().map(value),
    }
}

fn column_def_of(column: proto::TypedColumnDef) -> Result<ColumnDef> {
    Ok(ColumnDef {
        name: required(column.name, "a column's name")?,
        ty: column_type_of(column.column_type)?,
        nullable: required(column.nullable, "a column's nullability")?,
        backfill: column.backfill.map(|backfill| value_of(Some(backfill))).transpose()?,
    })
}

pub(crate) fn table_def(def: &TableDef, visibility: Option<&Visibility>) -> proto::TypedTableDef {
    proto::TypedTableDef {
        table: Some(table(&def.table)),
        columns: def.columns.iter().map(column_def).collect(),
        indexes: def.indexes.iter().map(index_def).collect(),
        valid_time: Some(def.valid_time),
        expires: Some(def.expires),
        visibility_column: visibility.map(|visibility| visibility.column.clone()),
        placed_by_key_place: def.place_by.as_ref().map(|_| true),
        uncovered_fields: Vec::new(),
    }
}

pub(crate) fn table_def_of(def: Option<proto::TypedTableDef>) -> Result<TableDef> {
    let def = required(def, "a typed table definition")?;
    Ok(TableDef {
        table: table_name_of(def.table)?,
        columns: def.columns.into_iter().map(column_def_of).collect::<Result<_>>()?,
        indexes: def.indexes.into_iter().map(index_def_of).collect::<Result<_>>()?,
        valid_time: required(def.valid_time, "a definition's valid-time flag")?,
        expires: required(def.expires, "a definition's expiry flag")?,
        place_by: def.placed_by_key_place.unwrap_or(false).then(rtdb_typed::model::PlaceBy::place),
    })
}

fn uncovered_fields(fields: Vec<String>) -> Result<BTreeSet<String>> {
    let count = fields.len();
    let fields = fields.into_iter().collect::<BTreeSet<_>>();
    if fields.len() != count { return Err(invalid("A definition repeats an uncovered field")); }
    Ok(fields)
}

fn column(column: &Column) -> proto::TypedColumn {
    use proto::typed_column::Kind;
    let kind = match column {
        Column::Id => Kind::Id(proto::Empty {}),
        Column::Units => Kind::Units(proto::Empty {}),
        Column::ValidFrom => Kind::ValidFrom(proto::Empty {}),
        Column::ValidTo => Kind::ValidTo(proto::Empty {}),
        Column::Expires => Kind::Expires(proto::Empty {}),
        Column::Field(name) => Kind::Field(name.clone()),
    };
    proto::TypedColumn { kind: Some(kind) }
}

fn column_of(column: Option<proto::TypedColumn>) -> Result<Column> {
    use proto::typed_column::Kind;
    Ok(match required(required(column, "a predicate's column")?.kind, "a predicate column's kind")? {
        Kind::Id(_) => Column::Id,
        Kind::Units(_) => Column::Units,
        Kind::ValidFrom(_) => Column::ValidFrom,
        Kind::ValidTo(_) => Column::ValidTo,
        Kind::Expires(_) => Column::Expires,
        Kind::Field(name) => Column::Field(name),
    })
}

fn compare(op: Compare) -> i32 {
    (match op {
        Compare::Eq => proto::CompareOp::Eq,
        Compare::Ne => proto::CompareOp::Ne,
        Compare::Lt => proto::CompareOp::Lt,
        Compare::Le => proto::CompareOp::Le,
        Compare::Gt => proto::CompareOp::Gt,
        Compare::Ge => proto::CompareOp::Ge,
    }) as i32
}

fn compare_of(op: Option<i32>) -> Result<Compare> {
    match proto::CompareOp::try_from(required(op, "a comparison's operator")?) {
        Ok(proto::CompareOp::Eq) => Ok(Compare::Eq),
        Ok(proto::CompareOp::Ne) => Ok(Compare::Ne),
        Ok(proto::CompareOp::Lt) => Ok(Compare::Lt),
        Ok(proto::CompareOp::Le) => Ok(Compare::Le),
        Ok(proto::CompareOp::Gt) => Ok(Compare::Gt),
        Ok(proto::CompareOp::Ge) => Ok(Compare::Ge),
        Ok(proto::CompareOp::Unspecified) | Err(_) => Err(invalid("A tx outcome record names no comparison")),
    }
}

fn filter(node: &Filter) -> proto::Filter {
    use proto::filter::{Compare as ProtoCompare, Contains, Filters, In, Keyset as ProtoKeyset, Kind, Prefix};
    let kind = match node {
        Filter::Compare { column: on, op, value: operand } => Kind::Compare(ProtoCompare {
            column: Some(column(on)), op: Some(compare(*op)), value: Some(value(operand)),
        }),
        Filter::In { column: on, values } => Kind::In(In { column: Some(column(on)), values: values.iter().map(value).collect() }),
        Filter::Prefix { column: on, prefix } => Kind::Prefix(Prefix { column: Some(column(on)), prefix: Some(value(prefix)) }),
        Filter::IsNull(on) => Kind::IsNull(column(on)),
        Filter::Contains { column: on, value: operand } => Kind::Contains(Contains { column: Some(column(on)), value: Some(value(operand)) }),
        Filter::Keyset { order, key, side } => Kind::Keyset(ProtoKeyset {
            order: order.iter().map(|key| proto::OrderKey { column: Some(column(&key.column)), descending: Some(key.descending) }).collect(),
            key: key.0.iter().map(value).collect(),
            side: Some((match side {
                KeysetSide::After => proto::KeysetSide::After,
                KeysetSide::Through => proto::KeysetSide::Through,
            }) as i32),
        }),
        Filter::And(filters) => Kind::And(Filters { filters: filters.iter().map(self::filter).collect() }),
        Filter::Or(filters) => Kind::Or(Filters { filters: filters.iter().map(self::filter).collect() }),
        Filter::Not(negated) => Kind::Not(self::filter(negated).into()),
        Filter::PlaceSet { membership, residual } => Kind::PlaceSet(place_set(membership, residual.as_deref()).into()),
        Filter::PlaceSetUnion { union, residual } => Kind::PlaceSetUnion(proto::filter::PlaceSetUnion {
            selectors: union.selectors().map(|selector| match selector {
                PlaceSetSelector::Indexed { family, membership } => proto::filter::place_set_union::Selector {
                    family: Some(family.clone()),
                    membership: Some(place_set(membership, None).into()),
                    exact_destination: None, interval_set: None,
                },
                PlaceSetSelector::IndexedIntervals { registry, intervals } => proto::filter::place_set_union::Selector {
                    family: None,
                    membership: Some(membership_registry(registry).into()),
                    exact_destination: None,
                    interval_set: Some(proto::filter::place_set_union::IntervalSet {
                        intervals: intervals.iter().map(|interval| proto::filter::place_set_union::Interval {
                            family: Some(interval.family.clone()),
                            range: Some(membership_bounds(interval.lower.as_deref(), interval.upper.as_deref())),
                        }).collect(),
                    }),
                },
                PlaceSetSelector::ExactDestination(place) => proto::filter::place_set_union::Selector {
                    family: None, membership: None, exact_destination: Some(place.clone()), interval_set: None,
                },
            }).collect(),
            residual: residual.as_deref().map(|operand| filter(operand).into()),
        }.into()),
    };
    proto::Filter { kind: Some(kind) }
}

fn place_set(membership: &IndexedMembership, residual: Option<&Filter>) -> proto::filter::PlaceSet {
    use proto::filter::place_set::OrderedSelector;

    let mut set = membership_registry(&membership.registry);
    set.residual = residual.map(|operand| filter(operand).into());
    match &membership.selector {
        MembershipSelector::Group(group) => set.group = membership_tuple(group).values,
        MembershipSelector::Prefix(prefix) => set.ordered_selector = Some(OrderedSelector::Prefix(membership_tuple(prefix))),
        MembershipSelector::Range { lower, upper } => {
            set.ordered_selector = Some(OrderedSelector::Range(membership_bounds(lower.as_deref(), upper.as_deref())));
        }
    }
    set
}

fn membership_tuple(values: &[Value]) -> proto::filter::place_set::Tuple {
    proto::filter::place_set::Tuple { values: values.iter().map(value).collect() }
}

fn membership_bounds(lower: Option<&[Value]>, upper: Option<&[Value]>) -> proto::filter::place_set::OrderedRange {
    proto::filter::place_set::OrderedRange { lower: lower.map(membership_tuple), upper: upper.map(membership_tuple) }
}

fn membership_registry(registry: &MembershipRegistry) -> proto::filter::PlaceSet {
    proto::filter::PlaceSet {
        table: Some(table(&registry.table)),
        index: Some(registry.index.clone()),
        place: Some(registry.place.clone()),
        group: Vec::new(),
        residual: None,
        valid: registry.valid.map(valid_select),
        ordered_selector: None,
        member_column: Some(registry.member_column.clone()),
    }
}

fn indexed_membership_of(mut set: proto::filter::PlaceSet) -> Result<IndexedMembership> {
    use proto::filter::place_set::OrderedSelector;

    if set.ordered_selector.is_some() && !set.group.is_empty() {
        return Err(invalid("A membership group cannot accompany a prefix or range"));
    }
    let selector = match set.ordered_selector.take() {
        None => MembershipSelector::Group(values_of(std::mem::take(&mut set.group))?),
        Some(OrderedSelector::Prefix(prefix)) => MembershipSelector::Prefix(values_of(prefix.values)?),
        Some(OrderedSelector::Range(range)) => {
            let (lower, upper) = membership_bounds_of(range)?;
            MembershipSelector::Range { lower, upper }
        }
    };
    Ok(IndexedMembership { registry: membership_registry_of(set)?, selector })
}

fn membership_bounds_of(range: proto::filter::place_set::OrderedRange) -> Result<(Option<Vec<Value>>, Option<Vec<Value>>)> {
    let lower = range.lower.map(|bound| values_of(bound.values)).transpose()?;
    let upper = range.upper.map(|bound| values_of(bound.values)).transpose()?;
    Ok((lower, upper))
}

fn membership_registry_of(set: proto::filter::PlaceSet) -> Result<MembershipRegistry> {
    Ok(MembershipRegistry {
        table: table_name_of(set.table)?,
        index: required(set.index, "a membership index")?,
        place: required(set.place, "a membership index place")?,
        valid: set.valid.map(valid_select_of).transpose()?,
        member_column: required(set.member_column.filter(|name| !name.is_empty()), "a membership member column")?,
    })
}

fn residual_of(residual: Option<impl Into<Box<proto::Filter>>>) -> Result<Option<Box<Filter>>> {
    residual.map(|operand| filter_of(unboxed::<proto::Filter>(operand)).map(Box::new)).transpose()
}

fn filter_of(filter: proto::Filter) -> Result<Filter> {
    use proto::filter::Kind;
    let filters = |filters: Vec<proto::Filter>| filters.into_iter().map(filter_of).collect::<Result<Vec<_>>>();
    Ok(match required(filter.kind, "a filter's kind")? {
        Kind::Compare(compare) => Filter::Compare {
            column: column_of(compare.column)?, op: compare_of(compare.op)?, value: value_of(compare.value)?,
        },
        Kind::In(within) => Filter::In { column: column_of(within.column)?, values: values_of(within.values)? },
        Kind::Prefix(prefix) => Filter::Prefix { column: column_of(prefix.column)?, prefix: value_of(prefix.prefix)? },
        Kind::IsNull(on) => Filter::IsNull(column_of(Some(on))?),
        Kind::Contains(contains) => Filter::Contains { column: column_of(contains.column)?, value: value_of(contains.value)? },
        Kind::Keyset(keyset) => Filter::Keyset {
            order: keyset.order.into_iter().map(|key| Ok(OrderKey {
                column: column_of(key.column)?, descending: required(key.descending, "an order key's direction")?,
            })).collect::<Result<_>>()?,
            key: Keyset(values_of(keyset.key)?),
            side: match proto::KeysetSide::try_from(required(keyset.side, "a keyset's side")?) {
                Ok(proto::KeysetSide::After) => KeysetSide::After,
                Ok(proto::KeysetSide::Through) => KeysetSide::Through,
                Ok(proto::KeysetSide::Unspecified) | Err(_) => return Err(invalid("A tx outcome record names no keyset side")),
            },
        },
        Kind::And(and) => Filter::And(filters(and.filters)?),
        Kind::Or(or) => Filter::Or(filters(or.filters)?),
        Kind::Not(negated) => Filter::Not(Box::new(filter_of(unboxed::<proto::Filter>(negated))?)),
        Kind::PlaceSet(set) => {
            let mut set = unboxed::<proto::filter::PlaceSet>(set);
            let residual = residual_of(set.residual.take())?;
            Filter::PlaceSet { membership: indexed_membership_of(set)?, residual }
        }
        Kind::PlaceSetUnion(set) => {
            let set = unboxed::<proto::filter::PlaceSetUnion>(set);
            let selectors = set.selectors.into_iter().map(|selector| {
                match (selector.exact_destination, selector.family, selector.membership, selector.interval_set) {
                    (Some(place), None, None, None) => Ok(PlaceSetSelector::ExactDestination(place)),
                    (None, Some(family), Some(membership), None) if !family.is_empty() => {
                        let membership = unboxed::<proto::filter::PlaceSet>(membership);
                        if membership.residual.is_some() { return Err(invalid("A union selector has no residual")); }
                        Ok(PlaceSetSelector::Indexed { family, membership: indexed_membership_of(membership)? })
                    }
                    (None, None, Some(membership), Some(set)) => {
                        let membership = unboxed::<proto::filter::PlaceSet>(membership);
                        if membership.residual.is_some() || membership.ordered_selector.is_some() || !membership.group.is_empty() {
                            return Err(invalid("A membership interval set must supply only registry fields in membership"));
                        }
                        let intervals = set.intervals.into_iter().map(|interval| {
                            let family = required(interval.family, "an interval family")?;
                            let (lower, upper) = membership_bounds_of(required(interval.range, "an interval range")?)?;
                            Ok(MembershipInterval { family, lower, upper })
                        }).collect::<Result<Vec<_>>>()?;
                        Ok(PlaceSetSelector::IndexedIntervals {
                            registry: membership_registry_of(membership)?,
                            intervals: MembershipIntervalSet::new(intervals)
                                .ok_or_else(|| invalid("Membership intervals must be nonempty, ordered and disjoint"))?,
                        })
                    }
                    _ => Err(invalid("A union selector needs an exact destination or a family and registry interval")),
                }
            }).collect::<Result<Vec<_>>>()?;
            Filter::PlaceSetUnion {
                union: PlaceSetUnion::new(selectors).ok_or_else(|| invalid("An empty place-set union"))?,
                residual: residual_of(set.residual)?,
            }
        }
    })
}

fn valid_select(valid: ValidSelect) -> proto::ValidSelect {
    use proto::valid_select::Kind;
    proto::ValidSelect {
        kind: Some(match valid {
            ValidSelect::All => Kind::All(proto::Empty {}),
            ValidSelect::At(instant) => Kind::At(instant),
            ValidSelect::Overlaps(valid) => Kind::Overlaps(valid_time(valid)),
        }),
    }
}

fn valid_select_of(valid: proto::ValidSelect) -> Result<ValidSelect> {
    use proto::valid_select::Kind;
    Ok(match required(valid.kind, "a valid selection's kind")? {
        Kind::All(_) => ValidSelect::All,
        Kind::At(instant) => ValidSelect::At(instant),
        Kind::Overlaps(valid) => ValidSelect::Overlaps(valid_time_of(Some(valid))?),
    })
}

fn predicate(predicate: &Predicate) -> proto::Predicate {
    proto::Predicate {
        table: Some(table(&predicate.table)),
        places: set(&predicate.places),
        families: set(&predicate.families),
        valid: Some(valid_select(predicate.valid)),
        filter: predicate.filter.as_ref().map(filter),
    }
}

fn predicate_of(predicate: Option<proto::Predicate>) -> Result<Predicate> {
    let predicate = required(predicate, "a predicate")?;
    Ok(Predicate {
        table: table_name_of(predicate.table)?,
        places: set_of(predicate.places, "a predicate's places")?,
        families: set_of(predicate.families, "a predicate's place families")?,
        valid: valid_select_of(required(predicate.valid, "a predicate's valid time")?)?,
        filter: predicate.filter.map(filter_of).transpose()?,
    })
}

fn guard(guard: &Guard) -> proto::TypedGuard {
    use proto::typed_guard::{Kind, Unchanged};
    proto::TypedGuard {
        kind: Some(match guard {
            Guard::Unchanged { predicate: selected, since } => Kind::Unchanged(Unchanged {
                predicate: Some(predicate(selected)), since: Some(*since),
            }),
            Guard::Absent { predicate: selected } => Kind::Absent(predicate(selected)),
            Guard::Witnessed { sealed } => Kind::Witnessed(sealed.clone()),
            Guard::Answer { sealed, .. } => Kind::Answer(sealed.clone()),
            Guard::Global { record, generation } => Kind::Global(proto::ExpectedGlobal {
                record: Some(match record {
                    rtdb_typed::submit::GlobalRef::Definition(definition) =>
                        proto::expected_global::Record::Definition(table(definition)),
                    rtdb_typed::submit::GlobalRef::Named(key) => proto::expected_global::Record::Named(key.clone()),
                }),
                generation: Some(generation.0),
            }),
        }),
        answer_recipe: match guard { Guard::Answer { recipe, .. } => Some(recipe.clone()), _ => None },
    }
}

fn guard_of(guard: proto::TypedGuard) -> Result<Guard> {
    use proto::typed_guard::Kind;
    Ok(match required(guard.kind, "a guard's kind")? {
        Kind::Unchanged(unchanged) => Guard::Unchanged {
            predicate: predicate_of(unchanged.predicate)?, since: required(unchanged.since, "a guard's basis")?,
        },
        Kind::Absent(absent) => Guard::Absent { predicate: predicate_of(Some(absent))? },
        Kind::Witnessed(sealed) => Guard::Witnessed { sealed },
        Kind::Answer(sealed) => Guard::Answer { sealed, recipe: required(guard.answer_recipe, "an answer recipe")? },
        Kind::Global(wire) => Guard::Global {
            record: match required(wire.record, "a global reference")? {
                proto::expected_global::Record::Definition(table) =>
                    rtdb_typed::submit::GlobalRef::Definition(table_name_of(Some(table))?),
                proto::expected_global::Record::Named(key) =>
                    rtdb_typed::submit::GlobalRef::Named(valid_global_key(key)?),
            },
            generation: Version(required(wire.generation, "a global generation")?),
        },
    })
}

fn instant(instant: Instant) -> proto::Instant {
    use proto::instant::Kind;
    proto::Instant {
        kind: Some(match instant {
            Instant::At(at) => Kind::At(at),
            Instant::CommitTime { plus_micros } => Kind::CommitTimePlusMicros(plus_micros),
        }),
    }
}

fn instant_of(instant: proto::Instant) -> Result<Instant> {
    use proto::instant::Kind;
    Ok(match required(instant.kind, "an instant's kind")? {
        Kind::At(at) => Instant::At(at),
        Kind::CommitTimePlusMicros(plus_micros) => Instant::CommitTime { plus_micros },
    })
}

fn put_row(row: &PutRow) -> proto::PutRow {
    use proto::term::Kind;
    proto::PutRow {
        bound_debits: Default::default(),
        id: Some(row.id.clone()),
        place: Some(row.place.clone()),
        units: set(&row.units),
        valid_from: row.valid_from.map(instant),
        valid_to: row.valid_to.map(instant),
        expires: row.expires.map(instant),
        columns: row.columns.iter().map(|(name, term)| proto::TermColumn {
            name: Some(name.clone()),
            term: Some(proto::Term {
                kind: Some(match term {
                    Term::Value(literal) => Kind::Value(value(literal)),
                    Term::CommitTime { plus_micros } => Kind::CommitTimePlusMicros(*plus_micros),
                    Term::CommitPosition => Kind::CommitPosition(proto::Empty {}),
                }),
            }),
        }).collect(),
    }
}

fn put_row_of(row: Option<proto::PutRow>) -> Result<PutRow> {
    use proto::term::Kind;
    let row = required(row, "a put's row")?;
    let mut columns = BTreeMap::new();
    for column in row.columns {
        let term = match required(required(column.term, "a column's term")?.kind, "a term's kind")? {
            Kind::Value(literal) => Term::Value(value_of(Some(literal))?),
            Kind::CommitTimePlusMicros(plus_micros) => Term::CommitTime { plus_micros },
            Kind::CommitPosition(_) => Term::CommitPosition,
        };
        if columns.insert(required(column.name, "a column's name")?, term).is_some() {
            return Err(invalid("A tx outcome record puts one column twice"));
        }
    }
    Ok(PutRow {
        bound_debits: Default::default(),
        id: required(row.id, "a put's id")?,
        place: required(row.place, "a put's place")?,
        units: set_of(row.units, "a put's units")?,
        valid_from: row.valid_from.map(instant_of).transpose()?,
        valid_to: row.valid_to.map(instant_of).transpose()?,
        expires: row.expires.map(instant_of).transpose()?,
        columns,
    })
}

fn bounded_add(add: &BoundedAdd) -> proto::BoundedAdd {
    proto::BoundedAdd {
        table: Some(table(&add.table)),
        place: Some(add.place.clone()),
        id: Some(add.id.clone()),
        column: Some(add.column.clone()),
        delta: Some(add.delta),
        min: Some(add.min),
        max: Some(add.max),
        overflow: Some((match add.overflow {
            Overflow::Refuse => proto::Overflow::Refuse,
            Overflow::Clamp => proto::Overflow::Clamp,
        }) as i32),
        expires: add.expires,
        units_on_create: set(&add.units_on_create),
        bound_debits: bound_debits(&add.bound_debits),
    }
}

fn bounded_add_of(add: proto::BoundedAdd) -> Result<BoundedAdd> {
    Ok(BoundedAdd {
        table: table_name_of(add.table)?,
        place: required(add.place, "an add's place")?,
        id: required(add.id, "an add's id")?,
        column: required(add.column, "an add's column")?,
        delta: required(add.delta, "an add's delta")?,
        min: required(add.min, "an add's lower bound")?,
        max: required(add.max, "an add's upper bound")?,
        overflow: match proto::Overflow::try_from(required(add.overflow, "an add's overflow")?) {
            Ok(proto::Overflow::Refuse) => Overflow::Refuse,
            Ok(proto::Overflow::Clamp) => Overflow::Clamp,
            Ok(proto::Overflow::Unspecified) | Err(_) => return Err(invalid("A tx outcome record names no overflow")),
        },
        expires: add.expires,
        units_on_create: set_of(add.units_on_create, "a counter's creation units")?,
        bound_debits: bound_debits_of(add.bound_debits)?,
    })
}

pub(crate) fn row_deadline_address(address: &RowDeadlineAddress) -> proto::RowDeadlineAddress {
    proto::RowDeadlineAddress {
        table: Some(table_ref(&address.key.table)),
        key: Some(address.key.bytes.to_vec()),
        role: Some(address.role.clone()),
    }
}

pub(crate) fn row_deadline_address_of(address: Option<proto::RowDeadlineAddress>) -> Result<RowDeadlineAddress> {
    let address = required(address, "a row deadline's address")?;
    Ok(RowDeadlineAddress {
        key: Key { table: table_of(address.table)?, bytes: Bytes::from(required(address.key, "a row deadline's row key")?) },
        role: required(address.role, "a row deadline's role")?,
    })
}

fn row_deadline_edit(edit: &RowDeadlineEdit) -> proto::RowDeadlineEdit {
    use proto::deadline_edit::{Kind, Move, MoveAtCommit, SetMinimum};
    use rtdb_history::row_deadline::Edit;
    proto::RowDeadlineEdit {
        address: Some(row_deadline_address(&edit.address)),
        edit: Some(proto::DeadlineEdit {
            kind: Some(match &edit.edit {
                Edit::Set { at_micros } => Kind::SetAtMicros(*at_micros),
                Edit::Move { event_id, at_micros } => Kind::Move(Move {
                    event_id: Some(event_id.as_bytes().to_vec()), at_micros: Some(*at_micros),
                }),
                Edit::Cancel { event_id } => Kind::Cancel(event_id.as_bytes().to_vec()),
                Edit::SetAtCommit { plus_micros } => Kind::SetAtCommitTimePlusMicros(*plus_micros),
                Edit::MoveAtCommit { event_id, plus_micros } => Kind::MoveAtCommit(MoveAtCommit {
                    event_id: Some(event_id.as_bytes().to_vec()), commit_time_plus_micros: Some(*plus_micros),
                }),
                Edit::SetMinimum { at_micros, plus_micros } => Kind::SetMinimum(SetMinimum {
                    at_micros: Some(*at_micros), commit_time_plus_micros: Some(*plus_micros),
                }),
            }),
        }),
    }
}

fn row_deadline_edit_of(edit: proto::RowDeadlineEdit) -> Result<RowDeadlineEdit> {
    use proto::deadline_edit::Kind;
    use rtdb_history::row_deadline::Edit;
    let event = |id| Ok::<_, rtdb_value::error::Anomaly>(uuid::Uuid::from_bytes(array(id, "deadline event id")?));
    Ok(RowDeadlineEdit {
        address: row_deadline_address_of(edit.address)?,
        edit: match required(required(edit.edit, "a row deadline's edit")?.kind, "a deadline edit's kind")? {
            Kind::SetAtMicros(at_micros) => Edit::Set { at_micros },
            Kind::Move(moved) => Edit::Move {
                event_id: event(required(moved.event_id, "a moved deadline's event")?)?,
                at_micros: required(moved.at_micros, "a moved deadline's instant")?,
            },
            Kind::Cancel(id) => Edit::Cancel { event_id: event(id)? },
            Kind::SetAtCommitTimePlusMicros(plus_micros) => Edit::SetAtCommit { plus_micros },
            Kind::MoveAtCommit(moved) => Edit::MoveAtCommit {
                event_id: event(required(moved.event_id, "a moved deadline's event")?)?,
                plus_micros: required(moved.commit_time_plus_micros, "a moved deadline's commit-time offset")?,
            },
            Kind::SetMinimum(terms) => Edit::SetMinimum {
                at_micros: required(terms.at_micros, "a minimum deadline's absolute instant")?,
                plus_micros: required(terms.commit_time_plus_micros, "a minimum deadline's commit-time offset")?,
            },
        },
    })
}

pub(super) fn stage_lease(owner: &[u8], expires_at_micros: i64) -> proto::TypedStageLease {
    proto::TypedStageLease { owner: Some(owner.to_vec()), expires_at_micros: Some(expires_at_micros) }
}

pub(super) fn stage_lease_of(lease: Option<proto::TypedStageLease>) -> Result<StageLease> {
    let lease = required(lease, "a stage lease")?;
    let owner = required(lease.owner, "a stage owner")?;
    if owner.len() > StageLease::MAX_OWNER_BYTES {
        return Err(invalid("A stage owner exceeds the lease owner limit"));
    }
    Ok(StageLease { owner, expires_at_micros: required(lease.expires_at_micros, "a stage lease's expiry")? })
}

fn reaction(edit: &rtdb_typed::submit::reaction::ReactionMutation) -> proto::ReactionEdit {
    use proto::reaction_edit::{Advance, Edit, Enroll, EnrollKeyed, KeyHashRange, Places, Withdraw, enroll::Members, enroll_keyed::By};
    use rtdb_typed::{changes::KeySelector, submit::reaction::ReactionMutation};
    use rtdb_value::place::Selector;

    let edit = match edit {
        ReactionMutation::Enroll(interest) => {
            let range = |range: rtdb_value::cell::KeyHashRange| KeyHashRange { start: Some(range.start()), end: Some(range.end()) };
            let enrollment = Enroll {
                id: Some(interest.id.as_bytes().to_vec()), table: Some(table(&interest.table)),
                members: interest.members.as_ref().map(|members| match members {
                    Selector::Places(places) => Members::Places(Places { place: places.iter().cloned().collect() }),
                    Selector::Family(family) => Members::Family(family.clone()),
                }),
                range: interest.range.map(range),
            };
            match interest.keyed() {
                None => Edit::Enroll(enrollment),
                Some(keyed) => Edit::EnrollKeyed(EnrollKeyed {
                    enrollment: Some(enrollment), lane_range: Some(range(keyed.range())),
                    by: Some(match keyed.key() {
                        KeySelector::RowId => By::RowId(proto::Empty {}),
                        KeySelector::DeclaredColumn(column) => By::DeclaredColumn(column.clone()),
                    }),
                }),
            }
        }
        ReactionMutation::Withdraw(id) => Edit::Withdraw(Withdraw { id: Some(id.as_bytes().to_vec()) }),
        ReactionMutation::Advance { interest, place, event, through } => Edit::Advance(Advance {
            id: Some(interest.as_bytes().to_vec()), place: Some(place.clone()),
            event_id: Some(event.as_bytes().to_vec()), through: Some(through.0),
        }),
        ReactionMutation::Lane(edit) => Edit::Lane(reaction_lane(edit)),
    };
    proto::ReactionEdit { edit: Some(edit) }
}

fn reaction_of(wire: proto::ReactionEdit) -> Result<rtdb_typed::submit::reaction::ReactionMutation> {
    use proto::reaction_edit::{Edit, Enroll, enroll::Members, enroll_keyed::By};
    use rtdb_value::cell::KeyHashRange;
    use rtdb_typed::{changes::KeySelector, submit::reaction::{ReactionInterest, ReactionMutation}};
    use rtdb_value::{coord::Version, place::Selector};

    let id = |bytes| Ok::<_, rtdb_value::error::Anomaly>(uuid::Uuid::from_bytes(array(required(bytes, "reaction id")?, "reaction id")?));
    let members = |members| -> Result<Option<Selector>> { match members {
        Some(Members::Places(places)) => Ok(Some(Selector::Places(set_of(places.place, "reaction member places")?))),
        Some(Members::Family(family)) => Ok(Some(Selector::Family(family))),
        None => Ok(None),
    } };
    let range = |range: proto::reaction_edit::KeyHashRange| {
        KeyHashRange::new(required(range.start, "hash range start")?, required(range.end, "hash range end")?)
            .ok_or_else(|| invalid("Invalid reaction hash range"))
    };
    let edit = match required(wire.edit, "a reaction edit")? {
        Edit::Enroll(enroll) => {
            ReactionMutation::Enroll(ReactionInterest::new(id(enroll.id)?, table_name_of(enroll.table)?,
                members(enroll.members)?, enroll.range.map(range).transpose()?)?)
        }
        Edit::EnrollKeyed(enroll) => {
            let Enroll { id: interest, table, members: places, range: ordered } = required(enroll.enrollment, "a keyed reaction enrollment")?;
            if ordered.is_some() { return Err(invalid("A keyed enrollment cannot include an ordinary reaction range")); }
            let key = match required(enroll.by, "a reaction key selector")? {
                By::RowId(_) => KeySelector::RowId,
                By::DeclaredColumn(column) => KeySelector::DeclaredColumn(column),
            };
            ReactionMutation::Enroll(ReactionInterest::new_keyed(id(interest)?, table_name_of(table)?, members(places)?,
                key, range(required(enroll.lane_range, "a keyed reaction range")?)?)?)
        }
        Edit::Withdraw(withdraw) => ReactionMutation::Withdraw(id(withdraw.id)?),
        Edit::Advance(advance) => ReactionMutation::Advance {
            interest: id(advance.id)?, place: required(advance.place, "a reaction member place")?,
            event: id(advance.event_id)?, through: Version(required(advance.through, "a reaction cursor position")?),
        },
        Edit::Lane(lane) => ReactionMutation::Lane(reaction_lane_of(lane)?),
    };
    edit.check()?;
    Ok(edit)
}

fn reaction_lane(edit: &rtdb_typed::submit::reaction::ReactionLaneMutation) -> proto::reaction_edit::Lane {
    use proto::reaction_edit::{Lane, lane::{Advance, Cursor, Edit, Guard, Merge, Split}};
    use rtdb_typed::changes::lanes::{LaneCommit, LaneGuard};

    let guard = |lane: LaneGuard| Some(Guard { start: Some(lane.start), revised_at: Some(lane.revised_at.0) });
    let encoded = match edit.commit {
        LaneCommit::Advance { lane, firing, through } => Edit::Advance(Advance {
            lane: guard(lane), event_id: Some(firing.as_bytes().to_vec()), through: Some(Cursor {
                version: Some(through.version().0), receipt: through.receipt().map(|receipt| receipt.to_vec()),
            }),
        }),
        LaneCommit::Split { lane, at_hash } => Edit::Split(Split { lane: guard(lane), at_hash: Some(at_hash) }),
        LaneCommit::Merge { left, right } => Edit::Merge(Merge { left: guard(left), right: guard(right) }),
    };
    Lane { reaction: Some(edit.reaction.as_bytes().to_vec()), place: Some(edit.place.clone()), edit: Some(encoded) }
}

fn reaction_lane_of(wire: proto::reaction_edit::Lane) -> Result<rtdb_typed::submit::reaction::ReactionLaneMutation> {
    use proto::reaction_edit::lane::{Edit, Guard};
    use rtdb_typed::{changes::{WriterChangeCursor, lanes::{LaneCommit, LaneGuard}}, submit::reaction::ReactionLaneMutation};
    use rtdb_value::coord::Version;

    let id = |bytes| Ok::<_, rtdb_value::error::Anomaly>(uuid::Uuid::from_bytes(array(required(bytes, "reaction id")?, "reaction id")?));
    let guard = |wire: Option<Guard>| -> Result<LaneGuard> {
        let wire = required(wire, "lane guard")?;
        Ok(LaneGuard { start: required(wire.start, "lane start")?, revised_at: Version(required(wire.revised_at, "lane revision")?) })
    };
    let commit = match required(wire.edit, "lane edit")? {
        Edit::Advance(advance) => {
            let through = required(advance.through, "consumed lane cursor")?;
            let version = Version(required(through.version, "lane cursor version")?);
            let through = match through.receipt {
                Some(receipt) => WriterChangeCursor::event(version, array(receipt, "lane cursor receipt")?),
                None => WriterChangeCursor::commit(version),
            };
            LaneCommit::Advance { lane: guard(advance.lane)?, firing: id(advance.event_id)?, through }
        }
        Edit::Split(split) => LaneCommit::Split { lane: guard(split.lane)?, at_hash: required(split.at_hash, "lane split coordinate")? },
        Edit::Merge(merge) => LaneCommit::Merge { left: guard(merge.left)?, right: guard(merge.right)? },
    };
    Ok(ReactionLaneMutation { reaction: id(wire.reaction)?, place: required(wire.place, "lane member place")?, commit })
}

#[cfg(test)]
#[test]
fn canonical_lane_advance_keeps_the_guard_firing_and_receipt() {
    use rtdb_typed::{
        changes::{WriterChangeCursor, lanes::{LaneCommit, LaneGuard}},
        submit::reaction::{ReactionLaneMutation, ReactionMutation},
    };
    use rtdb_value::coord::Version;

    let advance = ReactionMutation::Lane(ReactionLaneMutation {
        reaction: uuid::Uuid::from_u128(1),
        place: b"queue".to_vec(),
        commit: LaneCommit::Advance {
            lane: LaneGuard { start: 17, revised_at: Version(2) },
            firing: uuid::Uuid::from_u128(3),
            through: WriterChangeCursor::event(Version(4), [5; 32]),
        },
    });
    assert_eq!(reaction_of(reaction(&advance)).unwrap(), advance);
}

fn valid_global_key(key: Vec<u8>) -> Result<Vec<u8>> {
    if key.is_empty() || key.len() > rtdb_typed::model::MAX_KEY_BYTES {
        return Err(invalid("A named global needs a nonempty bounded key"));
    }
    Ok(key)
}

fn mutation(mutation: &Mutation) -> proto::Mutation {
    use proto::mutation::{Delete, DropTable, Kind, Put, Retract};
    let kind = match mutation {
        Mutation::Define(def) => Kind::Define(table_def(def, None)),
        Mutation::DefineGoverned { def, visibility } => Kind::Define(table_def(def, Some(visibility))),
        Mutation::DefineWithCoverage { def, visibility, uncovered_fields } => Kind::Define(proto::TypedTableDef {
            uncovered_fields: uncovered_fields.iter().cloned().collect(),
            ..table_def(def, visibility.as_ref())
        }),
        Mutation::PrepareIndex { def, lease } => Kind::PrepareIndex(proto::mutation::PrepareIndex {
            def: Some(table_def(def, None)),
            lease: Some(stage_lease(&lease.owner, lease.expires_at_micros)),
        }),
        Mutation::ExpireIndexStage(expiry) => Kind::ExpireIndexStage(proto::mutation::ExpireIndexStage {
            table: Some(table(&expiry.table)), name: Some(expiry.name.clone()),
            expires_at_micros: Some(expiry.expires_at_micros), stamp: Some(expiry.stamp.to_vec()),
        }),
        Mutation::DropTable { table: dropped, permit } => Kind::DropTable(DropTable {
            table: Some(table(dropped)), permit: Some(permit.to_vec()),
        }),
        Mutation::Put { table: put, row } => Kind::Put(Put { table: Some(table(put)), row: Some(put_row(row)) }),
        Mutation::PutBound { table: put, row, bindings } => Kind::PutBound(proto::mutation::PutBound {
            carrier: Some(Put { table: Some(table(put)), row: Some(put_row(row)) }),
            bindings: bindings.iter().map(|binding| proto::mutation::BindingRef {
                place: Some(binding.place.clone()), subject: Some(binding.subject.to_vec()),
                proposed_unit: Some(binding.intent.unit().bytes()),
                must_exist: matches!(binding.intent, rtdb_typed::erase::binding::BindingIntent::Existing(_)).then_some(true),
                descendant: binding.intent.descendant().map(|id| id.0.to_vec()),
                attach_only: binding.intent.attach_only().then_some(true),
            }).collect(),
        }),
        Mutation::Delete { table: deleted, place, id } => Kind::Delete(Delete {
            table: Some(table(deleted)), place: Some(place.clone()), id: Some(id.clone()),
        }),
        Mutation::Retract { table: retracted, place, id, from, to } => Kind::Retract(Retract {
            table: Some(table(retracted)), place: Some(place.clone()), id: Some(id.clone()),
            from: from.map(instant), to: to.map(instant),
        }),
        Mutation::Add(add) => Kind::Add(bounded_add(add)),
        Mutation::SetGlobal { key, value_digest } => Kind::SetGlobal(proto::SetGlobal {
            key: Some(key.clone()), value_digest: Some(value_digest.to_vec()),
        }),
        Mutation::Fence(operation) => Kind::Fence(rtdb_fold_persisted::history::encode_fence_operation(operation)),
        Mutation::RaiseGenerationFloor { protection, minimum } => Kind::RaiseGenerationFloor(proto::mutation::RaiseGenerationFloor {
            protection: Some(protection.to_vec()), minimum: Some(*minimum),
        }),
        Mutation::Erase(erase) => Kind::Erase(proto::EraseUnits {
            units: set(&erase.units),
            permit: Some(erase.permit.to_vec()),
            hold: erase.hold.as_ref().map(|hold| {
                use proto::legal_hold::At;
                let at = match &hold.at {
                    HoldAt::Place(place) => At::Place(place.clone()),
                    HoldAt::Source => At::SourcePlace(proto::Empty {}),
                };
                proto::LegalHold { id: Some(hold.id.clone()), at: Some(at) }
            }),
        }),
        Mutation::RowDeadline(edit) => Kind::RowDeadline(row_deadline_edit(edit)),
        Mutation::Reaction(edit) => Kind::Reaction(reaction(edit)),
        Mutation::SweepExpired(entries) => Kind::SweepExpired(proto::mutation::SweepExpired {
            entries: entries.iter().map(|entry| proto::mutation::sweep_expired::Entry {
                table: Some(table(&entry.table)), key: Some(entry.key.clone()), expires: Some(entry.expires),
            }).collect(),
        }),
        Mutation::ExternalEscrow(movement) => Kind::EscrowTenure(escrow_movement_to_wire(movement)),
        Mutation::MoveBounds(origin) => Kind::MoveBounds(move_bounds(origin)),
        Mutation::RequireUnique(condition) => Kind::RequireUnique(unique(condition)),
        Mutation::AddOwnerCounter(add) => Kind::AddOwnerCounter(rtdb_fold_persisted::history::encode_owner_counter_add(add)),
        Mutation::SettleOwnerCounter(settlement) => Kind::SettleOwnerCounter(
            rtdb_fold_persisted::history::encode_owner_counter_settlement(settlement)),
        Mutation::Observe(observation) => Kind::Observe(guard(observation)),
    };
    let bound_debits = match mutation {
        Mutation::Put { row, .. } | Mutation::PutBound { row, .. } => bound_debits(&row.bound_debits),
        _ => Vec::new(),
    };
    proto::Mutation { kind: Some(kind), bound_debits }
}

fn mutation_of(mutation: proto::Mutation) -> Result<Mutation> {
    use proto::mutation::Kind;
    let kind = required(mutation.kind, "a mutation's kind")?;
    if !mutation.bound_debits.is_empty() && !matches!(&kind, Kind::Put(_) | Kind::PutBound(_)) {
        return Err(invalid("Outer bound debits require a put"));
    }
    let debits = bound_debits_of(mutation.bound_debits)?;
    Ok(match kind {
        Kind::Define(mut def) => {
            let visibility = def.visibility_column.take().map(|column| Visibility { column });
            let uncovered_fields = uncovered_fields(std::mem::take(&mut def.uncovered_fields))?;
            let def = table_def_of(Some(def))?;
            if !uncovered_fields.is_empty() {
                Mutation::DefineWithCoverage { def, visibility, uncovered_fields }
            } else { match visibility {
                Some(visibility) => Mutation::DefineGoverned { def, visibility },
                None => Mutation::Define(def),
            } }
        }
        Kind::PrepareIndex(stage) => {
            let definition = required(stage.def, "a stage's target definition")?;
            if definition.visibility_column.is_some() || !definition.uncovered_fields.is_empty() {
                return Err(invalid("A stage retains the table's visibility and coverage"));
            }
            let def = table_def_of(Some(definition))?;
            Mutation::PrepareIndex { def, lease: stage_lease_of(stage.lease)? }
        }
        Kind::ExpireIndexStage(expiry) => Mutation::ExpireIndexStage(rtdb_typed::model::IndexStageExpiry {
            table: table_name_of(expiry.table)?, name: required(expiry.name, "an expiring stage's name")?,
            expires_at_micros: required(expiry.expires_at_micros, "a stage expiry's time")?,
            stamp: required(expiry.stamp, "an expiring stage's stamp")?.try_into().map_err(|_| invalid("A stage stamp has 32 bytes"))?,
        }),
        Kind::DropTable(drop) => Mutation::DropTable {
            table: table_name_of(drop.table)?, permit: array(required(drop.permit, "a drop's permit")?, "drop permit")?,
        },
        Kind::Put(put) => Mutation::Put { table: table_name_of(put.table)?, row: PutRow { bound_debits: debits, ..put_row_of(put.row)? } },
        Kind::PutBound(bound) => {
            let carrier = required(bound.carrier, "a bound put's carrier")?;
            use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};
            let bindings = bound.bindings.into_iter().map(|binding| {
                let unit = BoundUnit::from_bytes(&required(binding.proposed_unit, "a binding proposal")?)
                    .ok_or_else(|| invalid("A binding proposal must be a dated RTDBIND2 unit"))?;
                Ok::<_, rtdb_value::error::Anomaly>(BindingRef {
                    place: required(binding.place, "a binding place")?,
                    subject: array(required(binding.subject, "a binding subject")?, "binding subject")?,
                    intent: BindingIntent::from_unit(unit, binding.must_exist.unwrap_or(false),
                        binding.descendant.map(|id| array(id, "a binding descendant").map(rtdb_value::coord::DatabaseId)).transpose()?,
                        binding.attach_only.unwrap_or(false),
                    ).ok_or_else(|| invalid("A binding reference has incompatible intent fields"))?,
                })
            }).collect::<Result<_>>()?;
            Mutation::PutBound { table: table_name_of(carrier.table)?, row: PutRow { bound_debits: debits, ..put_row_of(carrier.row)? }, bindings }
        }
        Kind::Delete(delete) => Mutation::Delete {
            table: table_name_of(delete.table)?,
            place: required(delete.place, "a delete's place")?,
            id: required(delete.id, "a delete's id")?,
        },
        Kind::Retract(retract) => Mutation::Retract {
            table: table_name_of(retract.table)?,
            place: required(retract.place, "a retract's place")?,
            id: required(retract.id, "a retract's id")?,
            from: retract.from.map(instant_of).transpose()?,
            to: retract.to.map(instant_of).transpose()?,
        },
        Kind::Add(add) => Mutation::Add(bounded_add_of(add)?),
        Kind::SetGlobal(wire) => Mutation::SetGlobal {
            key: valid_global_key(required(wire.key, "a named global key")?)?,
            value_digest: array(required(wire.value_digest, "a named global value digest")?, "global value digest")?,
        },
        Kind::Fence(operation) => Mutation::Fence(rtdb_fold_persisted::history::decode_fence_operation(operation)?),
        Kind::RaiseGenerationFloor(raise) => Mutation::RaiseGenerationFloor {
            protection: array(required(raise.protection, "a generation floor's protection")?, "wrapping protection")?,
            minimum: required(raise.minimum, "a minimum wrapping generation")?,
        },
        Kind::Erase(erase) => Mutation::Erase(EraseUnits {
            units: set_of(erase.units, "an erase's units")?,
            permit: array(required(erase.permit, "an erase's permit")?, "erase permit")?,
            hold: erase.hold.map(|hold| {
                use proto::legal_hold::At;
                let at = match required(hold.at, "a legal hold's placement")? {
                    At::Place(place) => HoldAt::Place(place),
                    At::SourcePlace(_) => HoldAt::Source,
                };
                Ok::<_, rtdb_value::error::Anomaly>(Hold { id: required(hold.id, "a legal hold's id")?, at })
            }).transpose()?,
        }),
        Kind::RowDeadline(edit) => Mutation::RowDeadline(row_deadline_edit_of(edit)?),
        Kind::Reaction(edit) => Mutation::Reaction(reaction_of(edit)?),
        Kind::EscrowTenure(movement) => Mutation::ExternalEscrow(escrow_movement_from_wire(&movement)?),
        Kind::MoveBounds(moved) => Mutation::MoveBounds(move_bounds_of(moved)?),
        Kind::RequireUnique(condition) => Mutation::RequireUnique(unique_of(condition)?),
        Kind::AddOwnerCounter(add) => Mutation::AddOwnerCounter(rtdb_fold_persisted::history::decode_owner_counter_add(add)?),
        Kind::SettleOwnerCounter(settlement) => Mutation::SettleOwnerCounter(
            rtdb_fold_persisted::history::decode_owner_counter_settlement(settlement)?),
        Kind::Observe(observation) => Mutation::Observe(guard_of(observation)?),
        Kind::SweepExpired(sweep) => Mutation::SweepExpired(sweep.entries.into_iter().map(|entry| {
            Ok(rtdb_typed::submit::ExpiryEntry {
                table: table_name_of(entry.table)?, key: required(entry.key, "an expiry's key")?,
                expires: required(entry.expires, "an expiry's instant")?,
            })
        }).collect::<Result<_>>()?),
    })
}


pub(crate) fn escrow_movement_to_wire(movement: &escrow::Movement) -> proto::EscrowTenure {
    use proto::escrow_tenure::{AbandonCharge, Action, Issue, Redeem, Release, SettleCapacity};
    let request = movement.request;
    let action = match request.action {
        escrow::Action::Issue { holder, units, fence } => Action::Issue(Issue {
            holder: Vec::from(holder), units, fence: Some(super::fences::id(fence)),
        }),
        escrow::Action::Redeem { reservation, units, fence } => Action::Redeem(Redeem {
            reservation: Vec::from(reservation), units, fence: Some(super::fences::id(fence)),
        }),
        escrow::Action::SettleCapacity { units } => Action::SettleCapacity(SettleCapacity { units }),
        escrow::Action::Release(escrow::ChargeRef { reservation, original_claim, original_incarnation }) => Action::Release(Release {
            reservation: Vec::from(reservation), original_claim: Some(super::fences::claim(&original_claim)), original_incarnation: Vec::from(original_incarnation.bytes()),
        }),
        escrow::Action::AbandonCharge(escrow::ChargeRef { reservation, original_claim, original_incarnation }) => Action::AbandonCharge(AbandonCharge {
            reservation: Vec::from(reservation), original_claim: Some(super::fences::claim(&original_claim)), original_incarnation: Vec::from(original_incarnation.bytes()),
        }),
    };
    proto::EscrowTenure {
        bound: Some(bound_group(&movement.bound)), issuer: Vec::from(request.account.issuer),
        account: Vec::from(request.account.account), declaration_generation: request.declaration_generation.get(), action: Some(action),
    }
}

pub(crate) fn escrow_movement_from_wire(wire: &proto::EscrowTenure) -> Result<escrow::Movement> {
    use proto::escrow_tenure::Action;
    let identity = |bytes: &[u8]| bytes.try_into().map_err(|_| invalid("An escrow identity has 32 bytes"));
    let charge = |reservation: &[u8], original_claim: Option<proto::FenceClaim>, original_incarnation: &[u8]| -> Result<escrow::ChargeRef> {
        let original_claim = super::fences::claim_of(required(original_claim, "the original escrow claim")?)?;
        let original_incarnation = rtdb_typed::fence::FenceIncarnation::from_bytes(
            original_incarnation.try_into().map_err(|_| invalid("A fence incarnation has 24 bytes"))?,
        );
        Ok(escrow::ChargeRef { reservation: identity(reservation)?, original_claim, original_incarnation })
    };
    let action = match wire.action.as_ref().ok_or_else(|| invalid("Missing escrow action"))? {
        Action::Issue(issue) => escrow::Action::Issue { holder: identity(&issue.holder)?, units: issue.units, fence: super::fences::id_of(issue.fence.clone())? },
        Action::Redeem(redeem) => escrow::Action::Redeem {
            reservation: identity(&redeem.reservation)?, units: redeem.units, fence: super::fences::id_of(redeem.fence.clone())?,
        },
        Action::SettleCapacity(settle) => escrow::Action::SettleCapacity { units: settle.units },
        Action::Release(release) => escrow::Action::Release(charge(&release.reservation, release.original_claim.clone(), &release.original_incarnation)?),
        Action::AbandonCharge(abandon) => escrow::Action::AbandonCharge(charge(&abandon.reservation, abandon.original_claim.clone(), &abandon.original_incarnation)?),
    };
    let declaration_generation = std::num::NonZeroU64::new(wire.declaration_generation)
        .ok_or_else(|| invalid("An escrow declaration generation must be positive"))?;
    Ok(escrow::Movement {
        bound: bound_group_of(required(wire.bound.clone(), "an escrow bound")?)?,
        request: escrow::Request {
            account: escrow::AccountId { issuer: identity(&wire.issuer)?, account: identity(&wire.account)? },
            declaration_generation, action,
        },
    })
}

pub(crate) fn escrow_receipt_to_wire(receipt: escrow::Receipt) -> proto::EscrowReceipt {
    use proto::escrow_receipt::{Abandoned, CapacitySettled, Issued, Outcome, Redeemed, Released};
    let outcome = match receipt {
        escrow::Receipt::Issued { units } => Outcome::Issued(Issued { units }),
        escrow::Receipt::Redeemed { reservation, units } => Outcome::Redeemed(Redeemed { reservation: Vec::from(reservation), units }),
        escrow::Receipt::Abandoned { reservation, units } => Outcome::Abandoned(Abandoned { reservation: Vec::from(reservation), units }),
        escrow::Receipt::CapacitySettled { fits } => Outcome::CapacitySettled(CapacitySettled { fits }),
        escrow::Receipt::Released { reservation, returned } => Outcome::Released(Released { reservation: Vec::from(reservation), returned }),
    };
    proto::EscrowReceipt { outcome: Some(outcome) }
}

pub(crate) fn escrow_receipt_from_wire(wire: &proto::EscrowReceipt) -> Result<escrow::Receipt> {
    use proto::escrow_receipt::Outcome;
    let identity = |bytes: &[u8]| bytes.try_into().map_err(|_| invalid("An escrow reservation has 32 bytes"));
    match wire.outcome.as_ref().ok_or_else(|| invalid("Missing escrow receipt"))? {
        Outcome::Issued(issued) if issued.units != 0 => Ok(escrow::Receipt::Issued { units: issued.units }),
        Outcome::Redeemed(redeemed) if redeemed.units != 0 => Ok(escrow::Receipt::Redeemed {
            reservation: identity(&redeemed.reservation)?, units: redeemed.units,
        }),
        Outcome::Abandoned(abandoned) if abandoned.units != 0 => Ok(escrow::Receipt::Abandoned {
            reservation: identity(&abandoned.reservation)?, units: abandoned.units,
        }),
        Outcome::CapacitySettled(settled) => Ok(escrow::Receipt::CapacitySettled { fits: settled.fits }),
        Outcome::Released(released) => Ok(escrow::Receipt::Released {
            reservation: identity(&released.reservation)?, returned: released.returned,
        }),
        Outcome::Issued(_) | Outcome::Redeemed(_) | Outcome::Abandoned(_) => Err(invalid("An escrow charge or issuance receipt must be positive")),
    }
}

/// The wire number of a runtime bound: its position in [`RuntimeBound::ALL`], which only appends.
fn runtime_bound(bound: RuntimeBound) -> u32 {
    match bound {
        RuntimeBound::UnpublishedBytes => 0,
    }
}

fn runtime_bound_of(bound: Option<u32>) -> Result<RuntimeBound> {
    match required(bound, "a runtime bound")? {
        0 => Ok(RuntimeBound::UnpublishedBytes),
        other => Err(invalid(format!("A system movement names runtime bound {other}, which this build does not know"))),
    }
}

fn move_bounds(origin: &SystemOrigin) -> proto::mutation::MoveBounds {
    use proto::mutation::move_bounds::{EscrowBorrow, Fold, Origin, Reclaim};
    let origin = match origin {
        SystemOrigin::EscrowBorrow { bound, max, owner, held, need } => Origin::EscrowBorrow(EscrowBorrow {
            bound: Some(runtime_bound(*bound)), max: Some(*max), owner: Some(*owner), held: Some(*held), need: Some(*need),
        }),
        SystemOrigin::Reclaim { bound, max, owner, held } => Origin::Reclaim(Reclaim {
            bound: Some(runtime_bound(*bound)), max: Some(*max), owner: Some(*owner), held: Some(*held),
        }),
        SystemOrigin::Fold { from, to, bounds } => Origin::Fold(Fold {
            from: Some(*from), to: Some(*to), bounds: bounds.iter().map(|id| id.to_vec()).collect(),
        }),
    };
    proto::mutation::MoveBounds { origin: Some(origin) }
}

fn move_bounds_of(moved: proto::mutation::MoveBounds) -> Result<SystemOrigin> {
    use proto::mutation::move_bounds::Origin;
    Ok(match required(moved.origin, "a system movement's origin")? {
        Origin::EscrowBorrow(borrow) => SystemOrigin::EscrowBorrow {
            bound: runtime_bound_of(borrow.bound)?, max: required(borrow.max, "a bound's maximum")?,
            owner: required(borrow.owner, "a block's owner")?, held: required(borrow.held, "what an owner holds")?,
            need: required(borrow.need, "what a borrow needs")?,
        },
        Origin::Reclaim(reclaim) => SystemOrigin::Reclaim {
            bound: runtime_bound_of(reclaim.bound)?, max: required(reclaim.max, "a bound's maximum")?,
            owner: required(reclaim.owner, "a block's owner")?, held: required(reclaim.held, "what an owner holds")?,
        },
        Origin::Fold(fold) => SystemOrigin::Fold {
            from: required(fold.from, "a fold's ended owner")?, to: required(fold.to, "a fold's receiver")?,
            bounds: fold.bounds.into_iter().map(|id| array(id, "a bound's identity")).collect::<Result<_>>()?,
        },
    })
}

pub(crate) fn history_window(window: HistoryWindow) -> proto::HistoryWindow {
    use proto::history_window::{Between, Kind};
    proto::HistoryWindow {
        kind: Some(match window {
            HistoryWindow::NotBefore(not_before) => Kind::NotBefore(not_before.0),
            HistoryWindow::Before(before) => Kind::Before(before.0),
            HistoryWindow::Between { not_before, before } => Kind::Between(Between {
                not_before: Some(not_before.0), before: Some(before.0),
            }),
        }),
    }
}

fn history_window_of(window: proto::HistoryWindow) -> Result<HistoryWindow> {
    use proto::history_window::Kind;
    Ok(match required(window.kind, "a history window's kind")? {
        Kind::NotBefore(not_before) => HistoryWindow::NotBefore(Timestamp(not_before)),
        Kind::Before(before) => HistoryWindow::Before(Timestamp(before)),
        Kind::Between(between) => HistoryWindow::between(
            Timestamp(required(between.not_before, "a history window's start")?),
            Timestamp(required(between.before, "a history window's end")?),
        ).ok_or_else(|| invalid("A history window requires not_before < before"))?,
    })
}

/// `submit` as a canonical request carries it and the adapter fingerprint digests it.
fn unique(condition: &UniqueCondition) -> proto::UniqueCondition {
    proto::UniqueCondition {
        table: Some(table(&condition.table)),
        index: Some(condition.index.clone()),
        place: Some(condition.place.clone()),
        values: condition.values.iter().map(value).collect(),
    }
}

fn unique_of(condition: proto::UniqueCondition) -> Result<UniqueCondition> {
    Ok(UniqueCondition {
        table: table_name_of(condition.table)?,
        index: required(condition.index, "a unique index")?,
        place: required(condition.place, "a unique key's place")?,
        values: values_of(condition.values)?,
    })
}

fn alternative(alternative: &Alternative) -> proto::Alternative {
    proto::Alternative {
        condition: Some(condition(&alternative.condition)),
        on_false: alternative.on_false.iter().map(mutation).collect(),
    }
}

pub(crate) fn bound_group(group: &BoundGroup) -> proto::BoundGroup {
    proto::BoundGroup {
        table: Some(table(&group.table)),
        index: Some(group.index.clone()),
        scope: group.scope.iter().map(value).collect(),
    }
}

pub(crate) fn bound_group_of(group: proto::BoundGroup) -> Result<BoundGroup> {
    Ok(BoundGroup {
        table: table_name_of(group.table)?,
        index: required(group.index, "a bound group's index")?,
        scope: values_of(group.scope)?,
    })
}

fn bound_debits(debits: &rtdb_typed::submit::BoundDebits) -> Vec<proto::BoundDebit> {
    use rtdb_typed::submit::BoundDisposition;
    debits.entries().iter().map(|debit| proto::BoundDebit {
        group: Some(bound_group(&debit.group)),
        disposition: match debit.disposition {
            BoundDisposition::Refuse => proto::BoundDisposition::Refuse as i32,
            BoundDisposition::OweDebt => proto::BoundDisposition::OweDebt as i32,
        },
    }).collect()
}

fn bound_debits_of(raw: Vec<proto::BoundDebit>) -> Result<rtdb_typed::submit::BoundDebits> {
    use rtdb_typed::submit::{BoundDebit, BoundDebits, BoundDisposition};
    let entries = raw.into_iter().map(|debit| {
        let group = bound_group_of(required(debit.group, "a debit's bound group")?)?;
        let disposition = match proto::BoundDisposition::try_from(debit.disposition) {
            Ok(proto::BoundDisposition::Refuse) => BoundDisposition::Refuse,
            Ok(proto::BoundDisposition::OweDebt) => BoundDisposition::OweDebt,
            _ => return Err(invalid("A bound debit needs a recognized disposition")),
        };
        Ok(BoundDebit { group, disposition })
    }).collect::<Result<_>>()?;
    BoundDebits::new(entries).ok_or_else(|| invalid("Bound debits must name distinct groups"))
}

fn condition(condition: &Condition) -> proto::alternative::Condition {
    use proto::alternative::{Adds, Condition as ProtoCondition, Guards};
    match condition {
        Condition::Guards(group) => ProtoCondition::Guards(Guards { guards: group.guards().iter().map(guard).collect() }),
        Condition::Adds(group) => ProtoCondition::Adds(Adds { adds: group.adds().iter().map(bounded_add).collect() }),
        Condition::RequireUnique(condition) => ProtoCondition::RequireUnique(unique(condition)),
        Condition::RequireUniqueAll(group) => ProtoCondition::RequireUniqueAll(proto::UniqueGroup {
            tuples: group.tuples().iter().map(unique).collect(),
        }),
        Condition::AdmittedBoundFit(condition) => ProtoCondition::AdmittedBoundFit(proto::AdmittedBoundFit {
            groups: condition.groups().map(bound_group).collect(),
        }),
    }
}

fn condition_of(condition: proto::alternative::Condition) -> Result<Condition> {
    use proto::alternative::Condition as ProtoCondition;
    Ok(match condition {
        ProtoCondition::Guards(group) => Condition::Guards(
            AssertionGroup::new(group.guards.into_iter().map(guard_of).collect::<Result<_>>()?)
                .ok_or_else(|| invalid("An adapter assertion group is non-empty"))?,
        ),
        ProtoCondition::RequireUnique(condition) => Condition::RequireUnique(unique_of(condition)?),
        ProtoCondition::RequireUniqueAll(group) => Condition::RequireUniqueAll(
            UniqueGroup::new(group.tuples.into_iter().map(unique_of).collect::<Result<_>>()?)
                .ok_or_else(|| invalid("An adapter uniqueness group is non-empty"))?,
        ),
        ProtoCondition::AdmittedBoundFit(condition) => Condition::AdmittedBoundFit(
            AdmittedBoundFit::new(condition.groups.into_iter().map(bound_group_of).collect::<Result<_>>()?)
                .ok_or_else(|| invalid("An admitted fit names a nonempty set of distinct bound groups"))?,
        ),
        ProtoCondition::Adds(group) => Condition::Adds(
            BoundedAddGroup::new(group.adds.into_iter().map(bounded_add_of).collect::<Result<_>>()?)
                .ok_or_else(|| invalid("An adapter counter group names distinct cells that refuse overflow"))?,
        ),
    })
}

fn alternative_of(alternative: proto::Alternative) -> Result<Alternative> {
    Ok(Alternative {
        condition: condition_of(required(alternative.condition, "an alternative's condition")?)?,
        on_false: alternative.on_false.into_iter().map(mutation_of).collect::<Result<_>>()?,
    })
}

pub(crate) fn submit(submit: &Submit) -> proto::Submit {
    proto::Submit {
        database_id: Some(submit.database_id.to_vec()),
        retry_key: Some(submit.retry_key.clone()),
        guards: submit.guards.iter().map(guard).collect(),
        ops: submit.ops.iter().map(mutation).collect(),
        alternative: submit.alternative.as_ref().map(alternative),
        within: submit.within.map(history_window),
    }
}

pub(crate) fn submit_of(submit: Option<proto::Submit>) -> Result<Submit> {
    let submit = required(submit, "an adapter submission")?;
    Ok(Submit {
        database_id: array(required(submit.database_id, "a submission's database")?, "submission database")?,
        retry_key: required(submit.retry_key, "a submission's retry key")?,
        guards: submit.guards.into_iter().map(guard_of).collect::<Result<_>>()?,
        ops: submit.ops.into_iter().map(mutation_of).collect::<Result<_>>()?,
        alternative: submit.alternative.map(alternative_of).transpose()?,
        within: submit.within.map(history_window_of).transpose()?,
    })
}

pub(crate) fn publication_part(part: &crate::publication::Part) -> proto::PublicationPart {
    proto::PublicationPart {
        guards: part.guards.iter().map(guard).collect(),
        ops: part.primary.iter().map(mutation).collect(),
        alternative: (part.condition.is_some() || !part.on_false.is_empty()).then(|| proto::Alternative {
            condition: part.condition.as_ref().map(condition),
            on_false: part.on_false.iter().map(mutation).collect(),
        }),
        fence_claims: part.fence_claims().iter().map(super::fences::claim).collect(),
        expected_incarnation: part.expected_incarnation().map(|incarnation| incarnation.bytes().to_vec()),
    }
}

pub(crate) fn publication_part_of(wire: proto::PublicationPart) -> std::result::Result<crate::publication::Part, crate::publication::PartError> {
    use crate::publication::{Part, PartError};
    let guards = wire.guards.into_iter().map(guard_of).collect::<Result<_>>().map_err(|_| PartError::InvalidEncoding)?;
    let ops = wire.ops.into_iter().map(mutation_of).collect::<Result<_>>().map_err(|_| PartError::InvalidEncoding)?;
    let (condition, on_false) = match wire.alternative {
        Some(alternative) => (
            alternative.condition.map(condition_of).transpose().map_err(|_| PartError::InvalidEncoding)?,
            alternative.on_false.into_iter().map(mutation_of).collect::<Result<_>>().map_err(|_| PartError::InvalidEncoding)?,
        ),
        None => (None, Vec::new()),
    };
    let fence_claims = wire.fence_claims.into_iter().map(super::fences::claim_of)
        .collect::<Result<_>>().map_err(|_| PartError::InvalidEncoding)?;
    let incarnation = wire.expected_incarnation.map(|bytes| array(bytes, "publication incarnation")
        .map(rtdb_typed::fence::FenceIncarnation::from_bytes)).transpose().map_err(|_| PartError::InvalidEncoding)?;
    Part::fragment(guards, ops, condition, on_false)?
        .with_fence_claims(fence_claims).with_expected_incarnation(incarnation)
}

pub(crate) fn branch(branch: Branch) -> i32 {
    (match branch {
        Branch::Primary => proto::Branch::Primary,
        Branch::Alternative => proto::Branch::Alternative,
    }) as i32
}

pub(crate) fn branch_of(branch: Option<i32>) -> Result<Branch> {
    match proto::Branch::try_from(required(branch, "an applied branch")?) {
        Ok(proto::Branch::Primary) => Ok(Branch::Primary),
        Ok(proto::Branch::Alternative) => Ok(Branch::Alternative),
        Ok(proto::Branch::Unspecified) | Err(_) => Err(invalid("A tx outcome record names no branch")),
    }
}

pub(crate) fn add_result(add: &AddResult) -> proto::AddResult {
    proto::AddResult { mutation_ordinal: Some(add.mutation_ordinal), effective_delta: Some(add.effective_delta) }
}

pub(crate) fn add_result_of(add: proto::AddResult) -> Result<AddResult> {
    Ok(AddResult {
        mutation_ordinal: required(add.mutation_ordinal, "an add's mutation ordinal")?,
        effective_delta: required(add.effective_delta, "an add's effective delta")?,
    })
}

pub(crate) fn row_deadline(edited: &RowDeadlineEdited) -> proto::RowDeadlineEdited {
    use proto::row_deadline_edited::MinimumArm;
    use rtdb_typed::submit::DeadlineMinimumArm;
    proto::RowDeadlineEdited {
        mutation_ordinal: Some(edited.mutation_ordinal),
        address: Some(row_deadline_address(&edited.address)),
        armed: edited.armed.map(|armed| proto::ArmedDeadline {
            at_micros: Some(armed.at_micros), event_id: Some(armed.event_id.as_bytes().to_vec()),
        }),
        minimum_arm: edited.minimum_arm.map(|arm| match arm {
            DeadlineMinimumArm::Absolute => MinimumArm::Absolute as i32,
            DeadlineMinimumArm::CommitRelative => MinimumArm::CommitRelative as i32,
        }),
    }
}

pub(crate) fn row_deadline_of(edited: proto::RowDeadlineEdited) -> Result<RowDeadlineEdited> {
    use proto::row_deadline_edited::MinimumArm;
    use rtdb_typed::submit::DeadlineMinimumArm;
    let minimum_arm = edited.minimum_arm.map(|arm| match MinimumArm::try_from(arm) {
        Ok(MinimumArm::Absolute) => Ok(DeadlineMinimumArm::Absolute),
        Ok(MinimumArm::CommitRelative) => Ok(DeadlineMinimumArm::CommitRelative),
        Ok(MinimumArm::Unspecified) | Err(_) => Err(invalid("A minimum row deadline requires a recognized selected arm")),
    }).transpose()?;
    if minimum_arm.is_some() && edited.armed.is_none() {
        return Err(invalid("A minimum row deadline's selected arm requires an armed deadline"));
    }
    Ok(RowDeadlineEdited {
        mutation_ordinal: required(edited.mutation_ordinal, "a row deadline's mutation ordinal")?,
        address: row_deadline_address_of(edited.address)?,
        armed: edited.armed.map(|armed| Ok::<_, rtdb_value::error::Anomaly>(rtdb_history::row_deadline::Armed {
            at_micros: required(armed.at_micros, "an armed deadline's instant")?,
            event_id: uuid::Uuid::from_bytes(array(required(armed.event_id, "an armed deadline's event id")?, "event id")?),
        })).transpose()?,
        minimum_arm,
    })
}

pub(crate) fn row_deadline_cancelled(cancelled: &RowDeadlineCancelled) -> proto::RowDeadlineCancelled {
    proto::RowDeadlineCancelled {
        mutation_ordinal: Some(cancelled.mutation_ordinal),
        address: Some(row_deadline_address(&cancelled.address)),
        armed: Some(proto::ArmedDeadline {
            at_micros: Some(cancelled.armed.at_micros), event_id: Some(cancelled.armed.event_id.as_bytes().to_vec()),
        }),
    }
}

pub(crate) fn row_deadline_cancelled_of(cancelled: proto::RowDeadlineCancelled) -> Result<RowDeadlineCancelled> {
    let armed = required(cancelled.armed, "a cancelled deadline's schedule")?;
    Ok(RowDeadlineCancelled {
        mutation_ordinal: required(cancelled.mutation_ordinal, "a cancelled deadline's mutation ordinal")?,
        address: row_deadline_address_of(cancelled.address)?,
        armed: rtdb_history::row_deadline::Armed {
            at_micros: required(armed.at_micros, "a cancelled deadline's instant")?,
            event_id: uuid::Uuid::from_bytes(array(required(armed.event_id, "a cancelled deadline's event id")?, "event id")?),
        },
    })
}

pub(crate) fn cancelled_deadline(cancelled: &rtdb_typed::submit::CancelledDeadline) -> proto::CancelledDeadline {
    proto::CancelledDeadline {
        address: Some(row_deadline_address(&cancelled.address)),
        armed: Some(proto::ArmedDeadline {
            at_micros: Some(cancelled.armed.at_micros),
            event_id: Some(cancelled.armed.event_id.as_bytes().to_vec()),
        }),
    }
}

pub(crate) fn cancelled_deadline_of(cancelled: proto::CancelledDeadline) -> Result<rtdb_typed::submit::CancelledDeadline> {
    let armed = required(cancelled.armed, "a cancelled deadline's schedule")?;
    let at_micros = required(armed.at_micros, "a cancelled deadline's instant")?;
    let event_id = uuid::Uuid::from_bytes(array(required(armed.event_id, "a cancelled deadline's event id")?, "event id")?);
    if event_id.is_nil() || !rtdb_history::row_deadline::valid_time(at_micros) {
        return Err(invalid("A cancelled deadline's schedule is invalid"));
    }
    Ok(rtdb_typed::submit::CancelledDeadline {
        address: row_deadline_address_of(cancelled.address)?,
        armed: rtdb_history::row_deadline::Armed { at_micros, event_id },
    })
}

fn columns(columns: &BTreeMap<String, Value>) -> Vec<proto::typed_value::Field> {
    columns.iter().map(|(name, cell)| proto::typed_value::Field { name: Some(name.clone()), value: Some(value(cell)) }).collect()
}

fn columns_of(columns: Vec<proto::typed_value::Field>) -> Result<BTreeMap<String, Value>> {
    let mut decoded = BTreeMap::new();
    for column in columns {
        if decoded.insert(required(column.name, "a row's column name")?, value_of(column.value)?).is_some() {
            return Err(invalid("A tx outcome record names one column of a row twice"));
        }
    }
    Ok(decoded)
}

pub(crate) fn row(row: &Row) -> proto::TypedRow {
    proto::TypedRow {
        id: Some(row.id.clone()),
        place: Some(row.place.clone()),
        units: set(&row.units),
        valid: Some(valid_time(row.valid)),
        expires: row.expires,
        columns: columns(&row.columns),
    }
}

pub(crate) fn row_of(row: Option<proto::TypedRow>) -> Result<Row> {
    let row = required(row, "a typed row")?;
    Ok(Row {
        id: required(row.id, "a row's id")?,
        place: required(row.place, "a row's place")?,
        units: set_of(row.units, "a row's units")?,
        valid: valid_time_of(row.valid)?,
        expires: row.expires,
        columns: columns_of(row.columns)?,
    })
}

fn lineage(lineage: &Lineage) -> proto::Lineage {
    use proto::lineage::{Added, Evolves, Kind, evolves};
    proto::Lineage {
        kind: Some(match lineage {
            Lineage::Fresh => Kind::Fresh(proto::Empty {}),
            Lineage::Evolves { added, adds, staged } => Kind::Evolves(Evolves {
                added: added.iter().map(|(column, position)| Added { column: Some(column.clone()), position: Some(*position) }).collect(),
                adds: adds.iter().cloned().collect(),
                staged: staged.iter().map(|stage| evolves::StagedIndex {
                    index: Some(index_def(&stage.index)),
                    added_columns: stage.added_columns.iter().map(column_def).collect(),
                    target_expires: Some(stage.target_expires),
                    lease: Some(stage_lease(&stage.owner, stage.expires_at_micros)),
                }).collect(),
            }),
        }),
    }
}

fn lineage_of(lineage: Option<proto::Lineage>) -> Result<Lineage> {
    use proto::lineage::Kind;
    Ok(match required(required(lineage, "a definition's lineage")?.kind, "a lineage's kind")? {
        Kind::Fresh(_) => Lineage::Fresh,
        Kind::Evolves(evolves) => {
            let mut added = BTreeMap::new();
            for column in evolves.added {
                let position = required(column.position, "an added column's position")?;
                if added.insert(required(column.column, "an added column's name")?, position).is_some() {
                    return Err(invalid("A tx outcome record names one added column twice"));
                }
            }
            let count = evolves.adds.len();
            let adds: BTreeSet<String> = evolves.adds.into_iter().collect();
            if adds.len() != count {
                return Err(invalid("A tx outcome record names one column a define adds twice"));
            }
            let staged = evolves.staged.into_iter().map(|stage| {
                let StageLease { owner, expires_at_micros } = stage_lease_of(stage.lease)?;
                Ok(StagedIndex {
                    index: index_def_of(required(stage.index, "a staged index's declaration")?)?,
                    added_columns: stage.added_columns.into_iter().map(column_def_of).collect::<Result<_>>()?,
                    target_expires: required(stage.target_expires, "a staged index's target expiry mode")?,
                    owner, expires_at_micros,
                })
            }).collect::<Result<Vec<_>>>()?;
            if staged.iter().enumerate().any(|(at, stage)| staged[..at].iter().any(|earlier| earlier.index.name == stage.index.name)) {
                return Err(invalid("A tx outcome record stages one index twice"));
            }
            Lineage::Evolves { added, adds, staged }
        }
    })
}

fn version_at(version: &VersionAt) -> proto::VersionAt {
    proto::VersionAt { system_from: Some(version.system_from.0), ordinal: Some(version.ordinal), version: Some(version.version) }
}

fn version_at_of(version: proto::VersionAt) -> Result<VersionAt> {
    Ok(VersionAt {
        system_from: Timestamp(required(version.system_from, "a version's system time")?),
        version: required(version.version, "the originating transaction version")?,
        ordinal: required(version.ordinal, "a version's ordinal")?,
    })
}

pub(crate) fn kept_group(group: &rtdb_index::kept_total::KeptGroup) -> proto::folded_expiry::Group {
    proto::folded_expiry::Group {
        ordered_group: Some(group.key().to_vec()),
        sums_i128: group.sums().iter().map(|sum| sum.to_be_bytes().to_vec()).collect(),
    }
}

pub(crate) fn kept_group_of(group: proto::folded_expiry::Group, place: &[u8]) -> Result<rtdb_index::kept_total::KeptGroup> {
    let ordered_group = required(group.ordered_group, "a kept carry's ordered group")?;
    if !rtdb_value::index_key::split_ordered_place(&ordered_group).is_some_and(|(name, _)| name == place)
        || group.sums_i128.len() > rtdb_typed::model::MAX_COLUMNS
    {
        return Err(invalid("A kept carry must match its event's place and have a bounded measure width"));
    }
    let sums = group.sums_i128.into_iter().map(|sum| array(sum, "a kept carry coefficient").map(i128::from_be_bytes))
        .collect::<Result<Vec<_>>>()?;
    rtdb_index::kept_total::KeptGroup::new(ordered_group, sums).ok_or_else(|| invalid("A kept carry needs an ordered group or sum"))
}

pub(crate) fn folded_expiry(name: &TableName, place: &[u8], projection: &[u8; 32], events: &BTreeSet<ExpiredEvent>) -> proto::FoldedExpiry {
    proto::FoldedExpiry {
        table: Some(table(name)), place: Some(place.to_vec()), projection: Some(projection.to_vec()),
        events: events.iter().map(|event| proto::folded_expiry::Event {
            key: Some(event.key.clone()), iid: Some(event.version.iid.to_vec()),
            version: Some(version_at(&VersionAt { system_from: Timestamp(event.version.system_from), version: event.version.version, ordinal: event.version.ordinal })),
            deadline_micros: Some(event.deadline),
            group: event.group.as_ref().map(kept_group),
        }).collect(),
    }
}

pub(crate) fn folded_expiry_of(fold: proto::FoldedExpiry) -> Result<(TableName, Vec<u8>, [u8; 32], BTreeSet<ExpiredEvent>)> {
    let place = required(fold.place, "an expiry fold's place")?;
    if place.is_empty() || place.len() > rtdb_typed::model::MAX_KEY_BYTES || fold.events.is_empty() {
        return Err(invalid("An expiry fold needs a place and at least one event"));
    }
    let mut events = BTreeSet::<ExpiredEvent>::new();
    for event in fold.events {
        let key = required(event.key, "an expired event's key")?;
        if !rtdb_value::place::split_key(&key).is_some_and(|(name, id)| name == place && !id.is_empty()
            && id.len() <= rtdb_typed::model::MAX_KEY_BYTES)
            || events.last().is_some_and(|prior| prior.key >= key)
        {
            return Err(invalid("An expiry fold's keys must be distinct, ordered and at its place"));
        }
        let source = version_at_of(required(event.version, "an expired event's version")?)?;
        let version = rtdb_index::projection::VersionId {
            iid: array(required(event.iid, "an expired event's iid")?, "iid")?,
            system_from: source.system_from.0, version: source.version,
            ordinal: source.ordinal,
        };
        let group = event.group.map(|group| kept_group_of(group, &place)).transpose()?;
        events.insert(ExpiredEvent { key, version, deadline: required(event.deadline_micros, "an expired event's deadline")?, group });
    }
    Ok((table_name_of(fold.table)?, place, array(required(fold.projection, "an expiry fold's projection")?, "projection")?, events))
}

/// `write` as a submit frame carries it.
pub(crate) fn write(write: &Write) -> proto::Write {
    use proto::write::{Define, Delete, EndExpiries, Erase, Kind, Put};
    let kind = match write {
        Write::Define { def, lineage: stands, visibility, uncovered_fields } => Kind::Define(Define {
            def: Some(proto::TypedTableDef {
                uncovered_fields: uncovered_fields.iter().cloned().collect(),
                ..table_def(def, visibility.as_ref())
            }), lineage: Some(lineage(stands)),
        }),
        Write::Drop(dropped) => Kind::Drop(table(dropped)),
        Write::Put { table: written, row: version } => Kind::Put(Put { table: Some(table(written)), row: Some(row(version)) }),
        Write::Delete { table: written, key, valid } => Kind::Delete(Delete {
            table: Some(table(written)), key: Some(key.clone()), all_valid_time: *valid == DeleteValidTime::All,
            valid_interval: match valid {
                DeleteValidTime::Interval(valid) => Some(valid_time(*valid)),
                DeleteValidTime::All | DeleteValidTime::FromCommit => None,
            },
        }),
        Write::Erase { table: written, key, permit, units, versions, ends_visible } => Kind::Erase(Erase {
            table: Some(table(written)),
            key: Some(key.clone()),
            permit: Some(permit.to_vec()),
            units: set(units),
            versions: versions.iter().map(version_at).collect(),
            ends_visible: Some(*ends_visible),
        }),
        Write::SetGlobal { key, value_digest } => Kind::SetGlobal(proto::SetGlobal {
            key: Some(key.clone()), value_digest: Some(value_digest.to_vec()),
        }),
        Write::EndExpiries { table: ended, key, expiries } => Kind::EndExpiries(EndExpiries {
            table: Some(table(ended)), key: Some(key.clone()), expiries: expiries.iter().copied().collect(),
        }),
        Write::FoldExpired { table, place, projection, events } => Kind::FoldedExpiry(folded_expiry(table, place, projection, events)),
    };
    proto::Write { kind: Some(kind) }
}

pub(crate) fn write_of(write: proto::Write) -> Result<Write> {
    use proto::write::Kind;
    Ok(match required(write.kind, "a write's kind")? {
        Kind::Define(define) => {
            let mut def = required(define.def, "a typed table definition")?;
            let visibility = def.visibility_column.take().map(|column| Visibility { column });
            let uncovered_fields = uncovered_fields(std::mem::take(&mut def.uncovered_fields))?;
            Write::Define { def: table_def_of(Some(def))?, lineage: lineage_of(define.lineage)?, visibility, uncovered_fields }
        }
        Kind::Drop(dropped) => Write::Drop(table_name_of(Some(dropped))?),
        Kind::Put(put) => Write::Put { table: table_name_of(put.table)?, row: row_of(put.row)? },
        Kind::Delete(delete) => Write::Delete {
            table: table_name_of(delete.table)?, key: required(delete.key, "a delete's key")?,
            valid: match (delete.all_valid_time, delete.valid_interval) {
                (true, None) => DeleteValidTime::All,
                (false, None) => DeleteValidTime::FromCommit,
                (false, Some(wire)) => {
                    let valid = valid_time_of(Some(wire))?;
                    if valid.from >= valid.to.unwrap_or(i64::MAX) { return Err(invalid("A retract interval must be nonempty")); }
                    DeleteValidTime::Interval(valid)
                }
                (true, Some(_)) => return Err(invalid("A delete has two valid-time scopes")),
            },
        },
        Kind::Erase(erase) => Write::Erase {
            table: table_name_of(erase.table)?,
            key: required(erase.key, "an erase's key")?,
            permit: array(required(erase.permit, "an erase's permit")?, "erase permit")?,
            units: set_of(erase.units, "an erase's units")?,
            versions: erase.versions.into_iter().map(version_at_of).collect::<Result<_>>()?,
            ends_visible: required(erase.ends_visible, "an erase's visibility flag")?,
        },
        Kind::SetGlobal(change) => Write::SetGlobal {
            key: valid_global_key(required(change.key, "a named global key")?)?,
            value_digest: array(required(change.value_digest, "a named global value digest")?, "global value digest")?,
        },
        Kind::EndExpiries(ended) => {
            // The instants travel ascending and distinct, at least one.
            if ended.expiries.is_empty() || ended.expiries.windows(2).any(|pair| pair[0] >= pair[1]) {
                return Err(invalid("A write's ended expiries are ascending, distinct and present"));
            }
            Write::EndExpiries {
                table: table_name_of(ended.table)?,
                key: required(ended.key, "an ended expiry's key")?,
                expiries: ended.expiries.into_iter().collect(),
            }
        }
        Kind::FoldedExpiry(fold) => {
            let (table, place, projection, events) = folded_expiry_of(fold)?;
            Write::FoldExpired { table, place, projection, events }
        }
    })
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    #[test]
    fn a_place_set_range_preserves_its_tuple_bounds_and_valid_selector_in_the_outcome() {
        let selected = Filter::PlaceSet {
            membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: TableName::new("app", "registry").unwrap(), index: "by_rank".into(), place: b"registry".to_vec(),
                    valid: Some(ValidSelect::Overlaps(ValidTime::new(4, Some(15)).unwrap())), member_column: "destination".into(),
                },
                selector: MembershipSelector::Range {
                    lower: Some(vec![Value::Int64(2)]),
                    upper: Some(vec![Value::Int64(7), Value::Utf8("member".into())]),
                },
            },
            residual: None,
        };
        let encoded = filter(&selected).encode_to_vec();
        let decoded = proto::Filter::decode(encoded.as_slice()).unwrap();
        assert_eq!(filter_of(decoded).unwrap(), selected);
    }

    #[test]
    fn a_place_set_union_preserves_each_selector_in_the_outcome() {
        let selector = |family: &[u8], rank| PlaceSetSelector::Indexed {
            family: family.to_vec(),
            membership: IndexedMembership {
                registry: MembershipRegistry {
                    table: TableName::new("app", "registry").unwrap(), index: "by_rank".into(), place: b"registry".to_vec(),
                    valid: Some(ValidSelect::At(rank)), member_column: "member".into(),
                },
                selector: MembershipSelector::Range { lower: Some(vec![Value::Int64(rank)]), upper: None },
            },
        };
        let intervals = PlaceSetSelector::IndexedIntervals {
            registry: MembershipRegistry {
                table: TableName::new("app", "grants").unwrap(), index: "by_rank".into(),
                place: b"registry".to_vec(), member_column: "member".into(), valid: None,
            },
            intervals: MembershipIntervalSet::new(vec![
                MembershipInterval { family: b"first".to_vec(), lower: None, upper: Some(vec![Value::Int64(3)]) },
                MembershipInterval { family: b"second".to_vec(), lower: Some(vec![Value::Int64(4)]), upper: None },
            ]).unwrap(),
        };
        let selected = Filter::PlaceSetUnion {
            union: PlaceSetUnion::new([
                selector(b"first", 2), selector(b"second", 6), PlaceSetSelector::ExactDestination(Vec::new()), intervals,
            ]).unwrap(),
            residual: Some(Box::new(Filter::IsNull(Column::Expires))),
        };
        let encoded = filter(&selected).encode_to_vec();
        assert_eq!(filter_of(proto::Filter::decode(encoded.as_slice()).unwrap()).unwrap(), selected);
    }

    #[test]
    fn a_text_projection_keeps_its_analyzer_and_filter_fields_in_the_outcome() {
        let definition = IndexDef {
            name: "search".into(),
            kind: IndexKind::Text {
                column: "body".into(), analyzer: "english_stop".to_owned().try_into().unwrap(),
                filter_fields: vec!["category".into(), "date".into()],
            },
        };
        let encoded = index_def(&definition).encode_to_vec();
        let decoded = proto::TypedIndexDef::decode(encoded.as_slice()).unwrap();
        assert_eq!(index_def_of(decoded).unwrap(), definition);
    }

    #[test]
    fn outcome_definitions_preserve_spatial_partitions_and_existing_vector_encoding() {
        let spatial = IndexDef {
            name: "by_point".into(),
            kind: IndexKind::Spatial { column: "point".into(), partition_fields: vec!["region".into(), "type".into()] },
        };
        let encoded = index_def(&spatial).encode_to_vec();
        assert_eq!(index_def_of(proto::TypedIndexDef::decode(encoded.as_slice()).unwrap()).unwrap(), spatial);

        let existing = proto::TypedIndexDef {
            name: Some("by_vector".into()), kind: Some(proto::typed_index_def::Kind::Vector("embedding".into())),
            ..Default::default()
        };
        let vector = index_def_of(existing.clone()).unwrap();
        assert!(matches!(vector.kind, IndexKind::Vector { router: RouterScheme::LearnedPerPlace, .. }));
        assert_eq!(index_def(&vector).encode_to_vec(), existing.encode_to_vec());
    }

    fn notes() -> TableName { TableName::new("app", "notes").unwrap() }

    fn predicate() -> Predicate {
        Predicate {
            table: notes(),
            places: [b"p".to_vec(), b"q".to_vec()].into(),
            families: [b"f".to_vec()].into(),
            valid: ValidSelect::Overlaps(ValidTime { from: 1, to: Some(9) }),
            filter: Some(Filter::Not(Box::new(Filter::And(vec![
                Filter::Compare { column: Column::Field("n".into()), op: Compare::Ge, value: Value::Float64(F64(-0.0)) },
                Filter::Keyset {
                    order: vec![OrderKey { column: Column::ValidFrom, descending: true }],
                    key: Keyset(vec![Value::Timestamp(3), Value::Id(b"a".to_vec())]),
                    side: KeysetSide::Through,
                },
                Filter::IsNull(Column::Expires),
            ])))),
        }
    }

    fn submit_value() -> Submit {
        let def = TableDef {
            table: notes(),
            columns: vec![ColumnDef {
                name: "tags".into(),
                ty: ColumnType::List(Box::new(ColumnType::Struct(vec![FieldType { name: "v".into(), ty: ColumnType::Vector { dims: 3 }, nullable: true }]))),
                nullable: false,
                backfill: Some(Value::Struct([("v".to_owned(), Value::Vector(vec![F32(1.5), F32(f32::NAN)]))].into())),
            }],
            indexes: vec![IndexDef { name: "by_tags".into(), kind: IndexKind::Ordered { columns: vec!["tags".into()] } }],
            valid_time: true,
            expires: false,
            place_by: Some(rtdb_typed::model::PlaceBy::place()),
        };
        let add = BoundedAdd {
            bound_debits: Default::default(),
            table: notes(), place: b"p".to_vec(), id: b"a".to_vec(), column: "n".into(), delta: -2, min: 0, max: 10, overflow: Overflow::Refuse,
            expires: Some(90),
            units_on_create: [b"subject".to_vec()].into(),
        };
        Submit {
            database_id: [3; 32],
            retry_key: vec![5; 16],
            guards: vec![
                Guard::Unchanged { predicate: predicate(), since: 4 },
                Guard::Witnessed { sealed: vec![6; 24] },
                Guard::Answer { sealed: vec![7; 24], recipe: vec![2; 48] },
            ],
            ops: vec![
                Mutation::DefineGoverned { def, visibility: Visibility { column: "_place".into() } },
                Mutation::Put { table: notes(), row: PutRow {
                    bound_debits: Default::default(),
                    id: b"a".to_vec(), place: b"p".to_vec(), units: [b"u".to_vec()].into(),
                    valid_from: Some(Instant::CommitTime { plus_micros: 5 }), valid_to: None, expires: Some(Instant::At(7)),
                    columns: [("n".to_owned(), Term::CommitPosition), ("t".to_owned(), Term::Value(Value::Point { lon: F64(1.0), lat: F64(2.0) }))].into(),
                } },
                Mutation::Add(BoundedAdd { overflow: Overflow::Clamp, ..add.clone() }),
                Mutation::Retract { table: notes(), place: b"p".to_vec(), id: b"a".to_vec(),
                    from: Some(Instant::At(6)), to: Some(Instant::CommitTime { plus_micros: 10 }) },
                Mutation::Erase(EraseUnits { units: [b"u".to_vec()].into(), permit: [7; 32], hold: Some(Hold { id: b"h".to_vec(), at: HoldAt::Place(b"p".to_vec()) }) }),
                Mutation::RowDeadline(RowDeadlineEdit {
                    address: RowDeadlineAddress { key: Key { table: notes().table_ref(), bytes: Bytes::from_static(b"k") }, role: "due".into() },
                    edit: rtdb_history::row_deadline::Edit::Move { event_id: uuid::Uuid::from_bytes([1; 16]), at_micros: 9 },
                }),
            ],
            alternative: Some(Alternative {
                condition: Condition::Adds(BoundedAddGroup::new(vec![add]).unwrap()),
                on_false: vec![Mutation::DropTable { table: notes(), permit: [8; 32] }],
            }),
            within: HistoryWindow::between(Timestamp(1), Timestamp(2)),
        }
    }

    #[test]
    fn the_transaction_family_refuses_an_undated_binding_in_each_intent() {
        use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};
        use rtdb_value::coord::DatabaseId;

        let unit = BoundUnit::new_dated(54, 100, [7; 10]).unwrap();
        let descendant = DatabaseId([6; 16]);
        for intent in [
            BindingIntent::Propose(unit),
            BindingIntent::Existing(unit),
            BindingIntent::Adopt { unit, descendant },
            BindingIntent::Attach { unit, descendant },
        ] {
            let op = Mutation::PutBound {
                table: notes(),
                row: PutRow {
                    bound_debits: Default::default(),
                    id: b"a".to_vec(), place: b"p".to_vec(), units: Default::default(),
                    valid_from: None, valid_to: None, expires: None, columns: Default::default(),
                },
                bindings: vec![BindingRef { place: b"p".to_vec(), subject: [3; 32], intent }],
            };
            let mut encoded = mutation(&op);
            assert_eq!(mutation_of(encoded.clone()).unwrap(), op);
            let Some(proto::mutation::Kind::PutBound(bound)) = encoded.kind.as_mut() else { unreachable!() };
            bound.bindings[0].proposed_unit.as_mut().unwrap()[8..16].copy_from_slice(b"RTDBIND1");
            assert_eq!(mutation_of(encoded).unwrap_err().code, invalid("").code);
        }
    }

    #[test]
    fn a_submission_round_trips_through_the_family_with_its_payload_exactly() {
        for placement in [HoldAt::Place(b"p".to_vec()), HoldAt::Place(Vec::new()), HoldAt::Source] {
            let mut sent = submit_value();
            let hold = sent.ops.iter_mut().find_map(|op| match op {
                Mutation::Erase(erase) => erase.hold.as_mut(),
                _ => None,
            }).unwrap();
            hold.at = placement;
            let bytes = submit(&sent).encode_to_vec();
            let received = submit_of(Some(proto::Submit::decode(bytes.as_slice()).unwrap())).unwrap();
            assert_eq!(received, sent);
            assert_eq!(submit(&received).encode_to_vec(), bytes, "a submission has one encoding");
        }
    }

    #[test]
    fn commit_relative_deadlines_round_trip_in_the_canonical_request() {
        use rtdb_history::row_deadline::Edit;

        let mut sent = submit_value();
        let address = RowDeadlineAddress {
            key: Key { table: notes().table_ref(), bytes: Bytes::from_static(b"k") },
            role: "due".into(),
        };
        for edit in [
            Edit::SetAtCommit { plus_micros: 0 },
            Edit::MoveAtCommit { event_id: uuid::Uuid::from_u128(1), plus_micros: -17 },
            Edit::SetMinimum { at_micros: 0, plus_micros: -17 },
        ] {
            sent.ops.push(Mutation::RowDeadline(RowDeadlineEdit { address: address.clone(), edit }));
        }
        let bytes = submit(&sent).encode_to_vec();
        let received = submit_of(Some(proto::Submit::decode(bytes.as_slice()).unwrap())).unwrap();
        assert_eq!(received, sent);
        assert_eq!(submit(&received).encode_to_vec(), bytes);
    }

    #[test]
    fn mixed_deadline_minimum_receipt_requires_an_armed_slot_and_a_known_arm() {
        use proto::row_deadline_edited::MinimumArm;
        use rtdb_history::row_deadline::Armed;
        use rtdb_typed::submit::DeadlineMinimumArm;

        let receipt = RowDeadlineEdited {
            mutation_ordinal: 0,
            address: RowDeadlineAddress {
                key: Key { table: notes().table_ref(), bytes: Bytes::from_static(b"k") },
                role: "due".into(),
            },
            armed: Some(Armed { event_id: uuid::Uuid::from_u128(1), at_micros: 17 }),
            minimum_arm: Some(DeadlineMinimumArm::Absolute),
        };
        let wire = row_deadline(&receipt);
        assert_eq!(row_deadline_of(wire.clone()).unwrap(), receipt);
        assert_eq!(row_deadline_of(proto::RowDeadlineEdited {
            minimum_arm: None, ..wire.clone()
        }).unwrap().minimum_arm, None);
        assert!(row_deadline_of(proto::RowDeadlineEdited { armed: None, ..wire.clone() }).is_err());
        assert!(row_deadline_of(proto::RowDeadlineEdited {
            minimum_arm: Some(MinimumArm::Unspecified as i32), ..wire.clone()
        }).is_err());
        assert!(row_deadline_of(proto::RowDeadlineEdited { minimum_arm: Some(i32::MAX), ..wire }).is_err());
    }

    #[test]
    fn reaction_mutations_round_trip_in_the_canonical_request() {
        use rtdb_value::cell::KeyHashRange;
        use rtdb_typed::{changes::KeySelector, submit::reaction::{ReactionInterest, ReactionMutation}};
        use rtdb_value::{coord::Version, place::Selector};
        let id = uuid::Uuid::from_u128(73);
        let edits = [
            ReactionMutation::Enroll(ReactionInterest::new(id, TableName::new("app", "jobs").unwrap(),
                Some(Selector::Family(b"orders".to_vec())), KeyHashRange::new(1, 1 << 32)).unwrap()),
            ReactionMutation::Enroll(ReactionInterest::new_keyed(id, TableName::new("app", "jobs").unwrap(),
                Some(Selector::Family(b"orders".to_vec())), KeySelector::DeclaredColumn("tenant".into()),
                KeyHashRange::new(5, 1 << 32).unwrap()).unwrap()),
            ReactionMutation::Withdraw(id),
            ReactionMutation::Advance { interest: id, place: b"one".to_vec(), event: uuid::Uuid::from_u128(2), through: Version(8) },
        ];
        for edit in edits {
            let input = Mutation::Reaction(edit);
            assert_eq!(mutation_of(mutation(&input)).unwrap(), input);
        }
    }

    #[test]
    fn a_stage_mutation_round_trips_its_target_and_lease() {
        let Mutation::DefineGoverned { def, .. } = submit_value().ops.remove(0) else { panic!("definition") };
        let sent = Mutation::PrepareIndex {
            def,
            lease: StageLease { owner: b"index-builder".to_vec(), expires_at_micros: 300 },
        };
        let bytes = mutation(&sent).encode_to_vec();
        let decoded = mutation_of(proto::Mutation::decode(bytes.as_slice()).unwrap()).unwrap();
        assert_eq!(decoded, sent);
        assert_eq!(mutation(&decoded).encode_to_vec(), bytes);
    }

    #[test]
    fn a_submission_the_typed_model_does_not_admit_is_refused() {
        let mut empty_window = submit(&submit_value());
        empty_window.within = Some(proto::HistoryWindow {
            kind: Some(proto::history_window::Kind::Between(proto::history_window::Between { not_before: Some(2), before: Some(2) })),
        });
        let mut twice = submit(&submit_value());
        let Some(proto::mutation::Kind::Put(put)) = &mut twice.ops[1].kind else { panic!("a put") };
        let row = put.row.as_mut().unwrap();
        row.units.push(row.units[0].clone());
        let mut unknown_schema = submit(&submit_value());
        unknown_schema.guards.clear();
        unknown_schema.ops = vec![proto::Mutation { kind: Some(proto::mutation::Kind::Delete(proto::mutation::Delete {
            table: Some(proto::TypedTable { schema: Some("other".into()), name: Some("notes".into()) }),
            place: Some(b"p".to_vec()), id: Some(b"a".to_vec()),
        })) }];
        for refused in [empty_window, twice, unknown_schema] {
            assert_eq!(submit_of(Some(refused)).unwrap_err().code.name, super::super::INVALID);
        }
    }

    #[test]
    fn a_sweep_and_the_entries_it_ends_round_trip_and_ended_instants_travel_ascending() {
        let sweep = Submit::sweep([3; 32], 2, vec![rtdb_typed::submit::ExpiryEntry {
            table: notes(), key: rtdb_value::place::row_key(b"place", b"key"), expires: -5,
        }]);
        let bytes = submit(&sweep).encode_to_vec();
        assert_eq!(submit_of(Some(proto::Submit::decode(bytes.as_slice()).unwrap())).unwrap(), sweep);
        let ended = Write::EndExpiries { table: notes(), key: b"k".to_vec(), expiries: [-3, 7].into() };
        assert_eq!(write_of(write(&ended)).unwrap(), ended);
        let proto::Write { kind: Some(proto::write::Kind::EndExpiries(entries)) } = write(&ended) else { panic!("ended entries") };
        for expiries in [vec![7, -3], vec![7, 7], Vec::new()] {
            let refused = proto::Write { kind: Some(proto::write::Kind::EndExpiries(proto::write::EndExpiries { expiries, ..entries.clone() })) };
            assert_eq!(write_of(refused).unwrap_err().code.name, super::super::INVALID);
        }
    }

    #[test]
    fn grouped_expiry_wire_keeps_only_the_ordered_key_and_exact_coefficients() {
        use rtdb_index::{kept_total::KeptGroup, projection::VersionId};
        use rtdb_value::index_key::{FieldValue, ordered_field, ordered_place};

        let place = b"one";
        let mut key = ordered_place(place);
        assert!(ordered_field(&FieldValue::Int64(8), &mut key));
        let event = ExpiredEvent {
            key: rtdb_value::place::row_key(place, b"event"),
            version: VersionId { iid: [1; 16], system_from: 7, version: 0, ordinal: 3 },
            deadline: 9,
            group: KeptGroup::new(key, vec![i128::MIN, 17]),
        };
        let events = BTreeSet::from([event]);
        let folded = folded_expiry(&notes(), place, &[11; 32], &events);
        assert_eq!(folded_expiry_of(folded.clone()).unwrap().3, events);
        let mut mismatched = folded.clone();
        mismatched.events[0].group.as_mut().unwrap().ordered_group = Some(ordered_place(b"two"));
        let mut short = folded;
        short.events[0].group.as_mut().unwrap().sums_i128[0].pop();
        assert!(folded_expiry_of(mismatched).is_err());
        assert!(folded_expiry_of(short).is_err());
    }

    #[test]
    fn folded_expiry_round_trips_exact_ordered_row_versions() {
        let event = |name, ordinal| ExpiredEvent {
            key: rtdb_value::place::row_key(b"one", name),
            version: rtdb_index::projection::VersionId { iid: [2; 16], system_from: 7, version: 0, ordinal },
            deadline: 9,
            group: None,
        };
        let events = BTreeSet::from([event(b"a", 4), event(b"b", 5)]);
        let folded = Write::FoldExpired { table: notes(), place: b"one".to_vec(), projection: [11; 32], events: events.clone() };
        assert_eq!(write_of(write(&folded)).unwrap(), folded);
        let canonical = folded_expiry(&notes(), b"one", &[11; 32], &events);
        let mut duplicate = canonical.clone();
        duplicate.events[1] = duplicate.events[0].clone();
        let mut reversed = canonical.clone();
        reversed.events.reverse();
        let mut unnamed = canonical.clone();
        unnamed.events[0].iid = None;
        for invalid in [duplicate, reversed, unnamed, proto::FoldedExpiry { events: Vec::new(), ..canonical }] {
            assert!(folded_expiry_of(invalid).is_err());
        }
    }
}

#[cfg(test)]
mod definition_round_trip {
    use super::*;
    use prost::Message;
    use rtdb_typed::model::legal_hold_definition;
    #[test]
    fn a_definition_round_trips_through_the_family_message_with_and_without_column_backfills() {
        let mut def = legal_hold_definition();
        def.columns.push(ColumnDef { name: "count".to_owned(), ty: ColumnType::Int64, nullable: false, backfill: Some(Value::Int64(0)) });
        def.columns.push(ColumnDef { name: "note".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None });
        def.indexes.push(IndexDef {
            name: "by_note_total".to_owned(),
            kind: IndexKind::Total { group_by: vec!["note".to_owned()], sums: vec!["count".to_owned()], keeps_erased: true, overflow: Default::default(), on_expire: Default::default(), bound: None, },
        });
        let bytes = table_def(&def, None).encode_to_vec();
        let decoded = table_def_of(Some(crate::family::proto::TypedTableDef::decode(bytes.as_slice()).unwrap())).unwrap();
        assert_eq!(decoded, def);
    }

    #[test]
    fn a_decimal_total_round_trips_through_the_family_message() {
        let mut def = legal_hold_definition();
        def.columns.push(ColumnDef {
            name: "amount".into(), ty: ColumnType::Decimal { precision: 38, scale: 4 }, nullable: false,
            backfill: Some(Value::Decimal { scale: 4, unscaled: -10i128.pow(37) }),
        });
        def.indexes.push(IndexDef {
            name: "total".into(),
            kind: IndexKind::Total { group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false, overflow: Overflow::Clamp, on_expire: Default::default(), bound: None, },
        });
        let bytes = table_def(&def, None).encode_to_vec();
        let decoded = table_def_of(Some(proto::TypedTableDef::decode(bytes.as_slice()).unwrap())).unwrap();
        assert_eq!(decoded, def);
    }

}
