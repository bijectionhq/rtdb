//! The typed-table vocabulary of an adapter submission as the tx outcome/retry family carries it: its values, tables,
//! definitions and predicates, the [`Submit`] a canonical request carries and the adapter fingerprint digests, and the
//! writes and recorded results a submit frame carries.
//!
//! Every set travels ascending and every map in key order, so a value has one encoding; a decoder refuses a repeated
//! member of a set or key of a map, and a value its type does not admit, with [`INVALID_FAMILY_RECORD`](crate::errors::INVALID_FAMILY_RECORD).

use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;
use rtdb_index::projection::RouterScheme;
use rtdb_value::labels::{Visibility};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::{array, each_once, invalid, kept_fields::{self, AddFields, BindingFlags, DeltaFields, Ends, HolderRow, PutTimes, SelectorRow, TotalForm, ValidEnds}, narrow, proto, required, table_of, table_ref, unboxed};
use super::proto::{erase_units::Spared, typed_index_def::total::Limit, typed_table_def::VisibleBy, write::delete::Valid};
use rtdb_wire::told::reach::{limit_of, reach, Reach};
use rtdb_typed::submit::{BoundGroup, ExpiredEvent, AdmittedBoundFit, ScopedFinalHolder, ScopedHolder, ScopedTuple, ScopedUnique, UniqueCondition, UniqueGroup};
use rtdb_typed::submit::{AddResult, Alternative, AssertionGroup, Blinding, BoundedAdd, BoundedAddGroup, Branch, Condition, DeleteValidTime, EraseUnits, Guard, HeldUnit, HistoryWindow, Hold, HoldAt, Instant, Key, Lineage, Mutation, PutRow, RowDeadlineAddress, RowDeadlineCancelled, RowDeadlineEdit, RowDeadlineEdited, Submit, Term, VersionAt, Write};
use rtdb_index::total::Overflow;
use rtdb_typed::filter::{IndexedMembership, MembershipInterval, MembershipIntervalSet, MembershipRegistry, MembershipSelector, PlaceSetSelector, PlaceSetUnion};
use rtdb_index::lifecycle::StageLease;
use rtdb_typed::{filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey, Predicate, ValidSelect}, model::{ColumnDef, ColumnType, F32, F64, FieldType, IndexDef, IndexKind, Row, StagedIndex, TableDef, TableName, ValidTime, Value}};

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
    each_once(members, Ok, BTreeSet::len, name)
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
        Value::Geometry(wkb) => Kind::Geometry(wkb.clone()),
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
        Kind::Geometry(wkb) => Value::Geometry(wkb),
        Kind::List(list) => Value::List(list.values.into_iter().map(|item| value_of(Some(item))).collect::<Result<_>>()?),
        Kind::Struct(fields) => Value::Struct(columns_of(fields.fields)?),
    })
}

fn values_of(values: Vec<proto::TypedValue>) -> Result<Vec<Value>> {
    values.into_iter().map(|item| value_of(Some(item))).collect()
}

pub(crate) fn valid_time(valid: ValidTime) -> proto::TypedValidTime {
    kept_fields::valid_message(valid.from, valid.to)
}

pub(crate) fn valid_time_of(valid: Option<proto::TypedValidTime>) -> Result<ValidTime> {
    let valid = required(valid, "a typed valid time")?;
    let ValidEnds { from, to } = kept_fields::valid_ends(&valid);
    Ok(ValidTime {
        from: required(from, "a typed valid time's start")?,
        to: limit_of("a typed valid time's end", to).map_err(|refused| invalid(refused.to_string()))?,
    })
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
        ColumnType::Geometry => Kind::Geometry(proto::Empty {}),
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
        Kind::Geometry(_) => ColumnType::Geometry,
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
                group_by: group_by.clone(), sums: sums.clone(), keeps_erased: Some(*keeps_erased),
                limit: Some(match bound {
                    None => Limit::Unbounded(proto::Empty {}),
                    Some(bound) => Limit::Bound(proto::typed_index_def::total::Bound {
                        sum: bound.sum.clone(), max: Some(bound.max), scope: bound.scope.clone(),
                    }),
                }),
                overflow: Some(match overflow {
                    Overflow::Refuse => proto::Overflow::Refuse,
                    Overflow::Clamp => proto::Overflow::Clamp,
                } as i32),
                on_expire: Some(match on_expire {
                    rtdb_typed::model::OnExpire::Drop => proto::typed_index_def::total::OnExpire::Drop,
                    rtdb_typed::model::OnExpire::Fold => proto::typed_index_def::total::OnExpire::Fold,
                } as i32),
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
            Kind::Total(total) => { let TotalForm { keeps_erased, overflow, on_expire, bound } = kept_fields::total(&total); IndexKind::Total {
                keeps_erased: required(keeps_erased, "whether a total keeps what was erased")?,
                bound: limit_of("the bound of a total", bound).map_err(|refused| invalid(refused.to_string()))?.map(|bound| {
                    let max = required(bound.max, "the most of a total's bound")?;
                    Ok::<_, rtdb_value::error::Anomaly>(rtdb_typed::model::TotalBound::new(bound.sum.clone(), max, bound.scope.clone()))
                }).transpose()?,
                on_expire: match proto::typed_index_def::total::OnExpire::try_from(required(on_expire, "a total's expiry policy")?) {
                    Ok(proto::typed_index_def::total::OnExpire::Drop) => rtdb_typed::model::OnExpire::Drop,
                    Ok(proto::typed_index_def::total::OnExpire::Fold) => rtdb_typed::model::OnExpire::Fold,
                    Err(_) => return Err(invalid("A total requires a recognized expiry policy")),
                },
                overflow: match proto::Overflow::try_from(required(overflow, "a total's overflow policy")?) {
                    Ok(proto::Overflow::Refuse) => Overflow::Refuse,
                    Ok(proto::Overflow::Clamp) => Overflow::Clamp,
                    Ok(proto::Overflow::Unspecified) | Err(_) => return Err(invalid("A total requires a recognized overflow policy")),
                },
                group_by: total.group_by, sums: total.sums,
            } }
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
        valid_mode: Some(def.valid_mode as i32),
        expires: Some(def.expires),
        visible_by: Some(match visibility {
            Some(visibility) => VisibleBy::VisibilityColumn(visibility.column.clone()),
            None => VisibleBy::NoneNamed(proto::Empty {}),
        }),
        placed_by_key_place: Some(def.place_by.is_some()),
        uncovered_fields: Vec::new(),
        domain: def.domain.as_ref().map(|domain| proto::TypedDomainDecl {
            name: Some(domain.name.as_str().to_owned()),
            partitioned: Some(domain.partition.is_some()),
            partition_columns: domain.partition_columns().to_vec(),
        }),
    }
}

fn domain_of(domain: proto::TypedDomainDecl) -> Result<rtdb_value::domain::DomainDecl> {
    let partitioned = required(domain.partitioned, "a domain's partitioning")?;
    if !partitioned && !domain.partition_columns.is_empty() {
        return Err(invalid("A whole domain names no partition column"));
    }
    let decl = rtdb_value::domain::DomainDecl {
        name: rtdb_value::domain::DomainName::new(required(domain.name, "a domain's name")?)?,
        partition: partitioned.then_some(domain.partition_columns),
    };
    decl.validate()?;
    Ok(decl)
}

/// The label column that a stored definition names, or none.
fn visibility_of(def: &proto::TypedTableDef) -> Result<Option<Visibility>> {
    Ok(match required(def.visible_by.as_ref(), "whether a definition names a label column")? {
        VisibleBy::VisibilityColumn(column) => Some(Visibility { column: column.clone() }),
        VisibleBy::NoneNamed(_) => None,
    })
}

pub(crate) fn table_def_of(def: Option<proto::TypedTableDef>) -> Result<TableDef> {
    let def = required(def, "a typed table definition")?;
    Ok(TableDef {
        table: table_name_of(def.table)?,
        columns: def.columns.into_iter().map(column_def_of).collect::<Result<_>>()?,
        indexes: def.indexes.into_iter().map(index_def_of).collect::<Result<_>>()?,
        valid_mode: required(def.valid_mode, "a definition's valid-time mode")?.try_into().map_err(invalid)?,
        expires: required(def.expires, "a definition's expiry flag")?,
        place_by: required(def.placed_by_key_place, "whether a definition places by the key")?.then(rtdb_typed::model::PlaceBy::place),
        domain: def.domain.map(domain_of).transpose()?,
    })
}

fn uncovered_fields(fields: Vec<String>) -> Result<BTreeSet<String>> {
    each_once(fields, Ok, BTreeSet::len, "a definition's uncovered fields")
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
            ValidSelect::Present(instant) => Kind::Present(instant),
        }),
    }
}

fn valid_select_of(valid: proto::ValidSelect) -> Result<ValidSelect> {
    use proto::valid_select::Kind;
    Ok(match required(valid.kind, "a valid selection's kind")? {
        Kind::All(_) => ValidSelect::All,
        Kind::At(instant) => ValidSelect::At(instant),
        Kind::Overlaps(valid) => ValidSelect::Overlaps(valid_time_of(Some(valid))?),
        Kind::Present(instant) => ValidSelect::Present(instant),
    })
}

fn predicate(predicate: &Predicate) -> proto::Predicate {
    kept_fields::guarded_message(SelectorRow {
        table: table(&predicate.table),
        places: set(&predicate.places),
        families: set(&predicate.families),
        valid: valid_select(predicate.valid),
        filter: predicate.filter.as_ref().map(filter),
    })
}

fn predicate_of(predicate: Option<proto::Predicate>) -> Result<Predicate> {
    let predicate = kept_fields::guarded(required(predicate, "a predicate")?);
    Ok(Predicate {
        table: table_name_of(predicate.table)?,
        places: set_of(predicate.places, "a predicate's places")?,
        families: set_of(predicate.families, "a predicate's place families")?,
        valid: valid_select_of(required(predicate.valid, "a predicate's valid time")?)?,
        filter: predicate.filter.map(filter_of).transpose()?,
    })
}

pub(crate) fn guard(guard: &Guard) -> proto::TypedGuard {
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

pub(crate) fn guard_of(guard: proto::TypedGuard) -> Result<Guard> {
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
    let PutTimes { valid_from, valid_to, expires } = kept_fields::put_times(&row);
    let columns = each_once(row.columns, |column| {
        let term = match required(required(column.term, "a column's term")?.kind, "a term's kind")? {
            Kind::Value(literal) => Term::Value(value_of(Some(literal))?),
            Kind::CommitTimePlusMicros(plus_micros) => Term::CommitTime { plus_micros },
            Kind::CommitPosition(_) => Term::CommitPosition,
        };
        Ok((required(column.name, "a column's name")?, term))
    }, BTreeMap::len, "a put's columns")?;
    Ok(PutRow {
        bound_debits: Default::default(),
        id: required(row.id, "a put's id")?,
        place: required(row.place, "a put's place")?,
        units: set_of(row.units, "a put's units")?,
        valid_from: valid_from.map(instant_of).transpose()?,
        valid_to: valid_to.map(instant_of).transpose()?,
        expires: expires.map(instant_of).transpose()?,
        columns,
    })
}

pub(crate) fn bounded_add(add: &BoundedAdd) -> proto::BoundedAdd {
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
        bindings: add.bindings.iter().map(binding_ref).collect(),
    }
}

fn binding_ref(binding: &rtdb_typed::erase::binding::BindingRef) -> proto::mutation::BindingRef {
    proto::mutation::BindingRef {
        place: Some(binding.place.clone()), subject: Some(binding.subject.to_vec()),
        proposed_unit: Some(binding.intent.unit().bytes()),
        must_exist: matches!(binding.intent, rtdb_typed::erase::binding::BindingIntent::Existing(_)).into(),
        descendant: binding.intent.descendant().map(|id| id.0.to_vec()),
        attach_only: Some(binding.intent.attach_only()),
    }
}

fn binding_refs_of(bindings: Vec<proto::mutation::BindingRef>) -> Result<Vec<rtdb_typed::erase::binding::BindingRef>> {
    use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};
    bindings.into_iter().map(|binding| {
        let BindingFlags { must_exist, attach_only } = kept_fields::binding_flags(&binding);
        let unit = BoundUnit::from_bytes(&required(binding.proposed_unit, "a binding proposal")?)
            .ok_or_else(|| invalid("A binding proposal must be a dated RTDBIND2 unit"))?;
        Ok::<_, rtdb_value::error::Anomaly>(BindingRef {
            place: required(binding.place, "a binding place")?,
            subject: array(required(binding.subject, "a binding subject")?, "binding subject")?,
            intent: BindingIntent::from_unit(unit, required(must_exist, "whether a binding must exist")?,
                binding.descendant.map(|id| array(id, "a binding descendant").map(rtdb_value::coord::DatabaseId)).transpose()?,
                required(attach_only, "whether a binding only attaches")?,
            ).ok_or_else(|| invalid("A binding reference has incompatible intent fields"))?,
        })
    }).collect()
}

pub(crate) fn bounded_add_of(add: proto::BoundedAdd) -> Result<BoundedAdd> {
    let AddFields { delta, min, max, expires } = kept_fields::add(&add);
    Ok(BoundedAdd {
        table: table_name_of(add.table)?,
        place: required(add.place, "an add's place")?,
        id: required(add.id, "an add's id")?,
        column: required(add.column, "an add's column")?,
        delta: required(delta, "an add's delta")?,
        min: required(min, "an add's lower bound")?,
        max: required(max, "an add's upper bound")?,
        overflow: match proto::Overflow::try_from(required(add.overflow, "an add's overflow")?) {
            Ok(proto::Overflow::Refuse) => Overflow::Refuse,
            Ok(proto::Overflow::Clamp) => Overflow::Clamp,
            Ok(proto::Overflow::Unspecified) | Err(_) => return Err(invalid("A tx outcome record names no overflow")),
        },
        expires,
        units_on_create: set_of(add.units_on_create, "a counter's creation units")?,
        bound_debits: bound_debits_of(add.bound_debits)?,
        bindings: binding_refs_of(add.bindings)?,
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
    use proto::reaction_edit::{Advance, Edit, Enroll, EnrollKeyed, KeyHashRange, Places, Repartition, Withdraw, enroll::Members, enroll_keyed::By, withdraw::Owed};
    use rtdb_typed::{changes::KeySelector, submit::reaction::{OwedWork, ReactionMutation}};
    use rtdb_value::place::Selector;

    let edit = match edit {
        ReactionMutation::Enroll(interest) => {
            let range = |range: rtdb_domain::cell::KeyHashRange| KeyHashRange { start: Some(range.start()), end: Some(range.end()) };
            let enrollment = Enroll {
                id: Some(interest.id.as_bytes().to_vec()), table: Some(table(&interest.table)),
                members: Some(match reach(interest.members.as_ref()) {
                    Reach::Everything => Members::EveryPlace(proto::Empty {}),
                    Reach::To(Selector::Places(places)) => Members::Places(Places { place: places.iter().cloned().collect() }),
                    Reach::To(Selector::Family(family)) => Members::Family(family.clone()),
                }),
                range: interest.range.map(range),
            };
            match interest.keyed() {
                None => Edit::Enroll(enrollment),
                Some(keyed) => Edit::EnrollKeyed(EnrollKeyed {
                    enrollment: Some(enrollment), lane_count: Some(keyed.lane_count().get()),
                    by: Some(match keyed.key() {
                        KeySelector::RowId => By::RowId(proto::Empty {}),
                        KeySelector::DeclaredColumn(column) => By::DeclaredColumn(column.clone()),
                    }),
                }),
            }
        }
        ReactionMutation::Withdraw { id, owed } => Edit::Withdraw(Withdraw {
            id: Some(id.as_bytes().to_vec()),
            owed: Some(match owed {
                OwedWork::Refuse => Owed::Refuse,
                OwedWork::GiveUp => Owed::GiveUp,
            } as i32),
        }),
        ReactionMutation::Advance { interest, place, event, through, lost } => Edit::Advance(Advance {
            id: Some(interest.as_bytes().to_vec()), place: Some(place.clone()),
            event_id: Some(event.as_bytes().to_vec()), through: Some(through.0), lost: lost.map(lost_history),
        }),
        ReactionMutation::Repartition { id, expected_generation, lane_count } => Edit::Repartition(Repartition {
            id: Some(id.as_bytes().to_vec()), expected_generation: Some(expected_generation.0), lane_count: Some(lane_count.get()),
        }),
        ReactionMutation::Lane(edit) => Edit::Lane(reaction_lane(edit)),
    };
    proto::ReactionEdit { edit: Some(edit) }
}

fn reaction_of(wire: proto::ReactionEdit) -> Result<rtdb_typed::submit::reaction::ReactionMutation> {
    use proto::reaction_edit::{Edit, Enroll, enroll::Members, enroll_keyed::By, withdraw::Owed};
    use rtdb_domain::cell::KeyHashRange;
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::reaction::{OwedWork, ReactionInterest, ReactionMutation}};
    use rtdb_value::{coord::Version, place::Selector};

    let id = |bytes| Ok::<_, rtdb_value::error::Anomaly>(uuid::Uuid::from_bytes(array(required(bytes, "reaction id")?, "reaction id")?));
    let members = |members| -> Result<Option<Selector>> { match required(members, "a reaction's members")? {
        Members::Places(places) => Ok(Some(Selector::Places(set_of(places.place, "reaction member places")?))),
        Members::Family(family) => Ok(Some(Selector::Family(family))),
        Members::EveryPlace(_) => Ok(None),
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
                key, LaneCount::try_from(required(enroll.lane_count, "a keyed reaction lane count")?)?)?)
        }
        Edit::Withdraw(withdraw) => ReactionMutation::Withdraw {
            id: id(withdraw.id)?,
            owed: match Owed::try_from(required(withdraw.owed, "what happens to work still owed")?) {
                Ok(Owed::Refuse) => OwedWork::Refuse,
                Ok(Owed::GiveUp) => OwedWork::GiveUp,
                Ok(Owed::Unspecified) | Err(_) => return Err(invalid("A withdrawal states what happens to work still owed")),
            },
        },
        Edit::Advance(advance) => ReactionMutation::Advance {
            interest: id(advance.id)?, place: required(advance.place, "a reaction member place")?,
            event: id(advance.event_id)?, through: Version(required(advance.through, "a reaction cursor position")?),
            lost: advance.lost.map(lost_history_of).transpose()?,
        },
        Edit::Repartition(repartition) => ReactionMutation::Repartition {
            id: id(repartition.id)?,
            expected_generation: Version(required(repartition.expected_generation, "the expected layout generation")?),
            lane_count: LaneCount::try_from(required(repartition.lane_count, "a keyed reaction lane count")?)?,
        },
        Edit::Lane(lane) => ReactionMutation::Lane(reaction_lane_of(lane)?),
    };
    edit.check()?;
    Ok(edit)
}

fn lost_history(lost: rtdb_typed::changes::LostHistory) -> proto::reaction_edit::LostHistory {
    use proto::reaction_edit::lost_history::Reason;
    use rtdb_typed::changes::LossReason;
    proto::reaction_edit::LostHistory {
        through: Some(lost.through.0),
        reason: Some(match lost.reason {
            LossReason::BelowFloor => Reason::BelowFloor,
            LossReason::Inherited => Reason::Inherited,
            LossReason::Unsigned => Reason::Unsigned,
            LossReason::Erased => Reason::Erased,
        } as i32),
    }
}

fn lost_history_of(wire: proto::reaction_edit::LostHistory) -> Result<rtdb_typed::changes::LostHistory> {
    use proto::reaction_edit::lost_history::Reason;
    use rtdb_typed::changes::{LossReason, LostHistory};
    Ok(LostHistory {
        through: rtdb_value::coord::Version(required(wire.through, "the last version given up")?),
        reason: match Reason::try_from(required(wire.reason, "the reason of a loss")?) {
            Ok(Reason::BelowFloor) => LossReason::BelowFloor,
            Ok(Reason::Inherited) => LossReason::Inherited,
            Ok(Reason::Unsigned) => LossReason::Unsigned,
            Ok(Reason::Erased) => LossReason::Erased,
            Ok(Reason::Unspecified) | Err(_) => return Err(invalid("A loss names a known reason")),
        },
    })
}

fn reaction_lane(edit: &rtdb_typed::submit::reaction::ReactionLaneMutation) -> proto::reaction_edit::Lane {
    use proto::reaction_edit::{Lane, lane::{Advance, CheckFiring, Cursor, Edit, Guard}};
    use rtdb_typed::changes::{WriterChangeCursor, lanes::{LaneCommit, LaneGuard}};

    let guard = |lane: LaneGuard| Some(Guard {
        start: Some(lane.start), revised_at: Some(lane.revised_at.0), layout_generation: Some(lane.layout_generation.0),
    });
    let cursor = |through: WriterChangeCursor| Some(Cursor {
        version: Some(through.version().0), receipt: through.receipt().map(|receipt| receipt.to_vec()),
    });
    let encoded = match edit.commit {
        LaneCommit::Advance { lane, firing, through, lost } => Edit::Advance(Advance {
            lane: guard(lane), event_id: Some(firing.as_bytes().to_vec()), through: cursor(through),
            lost: lost.map(lost_history),
        }),
        LaneCommit::CheckFiring { lane, firing, through } => Edit::CheckFiring(CheckFiring {
            lane: guard(lane), event_id: Some(firing.as_bytes().to_vec()), through: cursor(through),
        }),
    };
    Lane { reaction: Some(edit.reaction.as_bytes().to_vec()), place: Some(edit.place.clone()), edit: Some(encoded) }
}

fn reaction_lane_of(wire: proto::reaction_edit::Lane) -> Result<rtdb_typed::submit::reaction::ReactionLaneMutation> {
    use proto::reaction_edit::lane::{Cursor, Edit, Guard};
    use rtdb_typed::{changes::{WriterChangeCursor, lanes::{LaneCommit, LaneGuard}}, submit::reaction::ReactionLaneMutation};
    use rtdb_value::coord::Version;

    let id = |bytes| Ok::<_, rtdb_value::error::Anomaly>(uuid::Uuid::from_bytes(array(required(bytes, "reaction id")?, "reaction id")?));
    let guard = |wire: Option<Guard>| -> Result<LaneGuard> {
        let wire = required(wire, "lane guard")?;
        Ok(LaneGuard {
            start: required(wire.start, "lane start")?,
            layout_generation: Version(required(wire.layout_generation, "layout generation")?),
            revised_at: Version(required(wire.revised_at, "lane revision")?),
        })
    };
    let cursor = |wire: Option<Cursor>| -> Result<WriterChangeCursor> {
        let through = required(wire, "consumed lane cursor")?;
        let version = Version(required(through.version, "lane cursor version")?);
        Ok(match through.receipt {
            Some(receipt) => WriterChangeCursor::event(version, array(receipt, "lane cursor receipt")?),
            None => WriterChangeCursor::commit(version),
        })
    };
    let commit = match required(wire.edit, "lane edit")? {
        Edit::Advance(advance) => LaneCommit::Advance {
            lane: guard(advance.lane)?, firing: id(advance.event_id)?, through: cursor(advance.through)?,
            lost: advance.lost.map(lost_history_of).transpose()?,
        },
        Edit::CheckFiring(check) => LaneCommit::CheckFiring {
            lane: guard(check.lane)?, firing: id(check.event_id)?, through: cursor(check.through)?,
        },
    };
    Ok(ReactionLaneMutation { reaction: id(wire.reaction)?, place: required(wire.place, "lane member place")?, commit })
}

#[cfg(test)]
#[test]
fn canonical_lane_edits_keep_the_guard_firing_and_receipt() {
    use rtdb_typed::{
        changes::{LossReason, LostHistory, WriterChangeCursor, lanes::{LaneCommit, LaneGuard}},
        submit::reaction::{ReactionLaneMutation, ReactionMutation},
    };
    use rtdb_value::coord::Version;

    let lane = LaneGuard { start: 17, layout_generation: Version(1), revised_at: Version(2) };
    let firing = uuid::Uuid::from_u128(3);
    let through = WriterChangeCursor::event(Version(4), [5; 32]);
    for commit in [LaneCommit::Advance { lane, firing, through, lost: None },
        LaneCommit::Advance { lane, firing, through, lost: Some(LostHistory { through: Version(2), reason: LossReason::BelowFloor }) },
        LaneCommit::Advance { lane, firing, through, lost: Some(LostHistory { through: Version(2), reason: LossReason::Inherited }) },
        LaneCommit::CheckFiring { lane, firing, through }] {
        let edit = ReactionMutation::Lane(ReactionLaneMutation {
            reaction: uuid::Uuid::from_u128(1), place: b"queue".to_vec(), commit,
        });
        assert_eq!(reaction_of(reaction(&edit)).unwrap(), edit);
    }
}

fn valid_global_key(key: Vec<u8>) -> Result<Vec<u8>> {
    if key.is_empty() || key.len() > rtdb_typed::model::MAX_KEY_BYTES {
        return Err(invalid("A named global needs a nonempty bounded key"));
    }
    Ok(key)
}

pub(crate) fn mutation(mutation: &Mutation) -> proto::Mutation {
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
            bindings: bindings.iter().map(binding_ref).collect(),
        }),
        Mutation::Delete { table: deleted, place, id, units } => Kind::Delete(Delete {
            table: Some(table(deleted)), place: Some(place.clone()), id: Some(id.clone()), units: set(units),
        }),
        Mutation::Retract { table: retracted, place, id, from, to, units } => Kind::Retract(Retract {
            table: Some(table(retracted)), place: Some(place.clone()), id: Some(id.clone()),
            from: Some(kept_fields::bound_message(*from)), to: Some(kept_fields::bound_message(*to)), units: set(units),
        }),
        Mutation::Delta(d) => Kind::Delta(proto::FieldDelta {
            table: Some(table(&d.table)), place: Some(d.place.clone()), id: Some(d.id.clone()),
            column: Some(d.column.clone()), delta: Some(d.delta), min_bound: d.min_bound, max_bound: d.max_bound,
        }),
        Mutation::Add(add) => Kind::Add(bounded_add(add)),
        Mutation::InstantSeries(edit) => Kind::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::encode_edit(edit)),
        Mutation::SetGlobal { key, value_digest } => Kind::SetGlobal(proto::SetGlobal {
            key: Some(key.clone()), value_digest: Some(value_digest.to_vec()),
        }),
        Mutation::Fence(operation) => Kind::Fence(rtdb_fold_persisted::history::encode_fence_operation(operation)),
        Mutation::Erase(erase) => Kind::Erase(proto::EraseUnits {
            units: set(&erase.units),
            permit: Some(erase.permit.to_vec()),
            spared: Some(match reach(erase.hold.as_ref()) { Reach::Everything => Spared::NoHold(proto::Empty {}), Reach::To(hold) => {
                use proto::legal_hold::At;
                let at = match &hold.at {
                    HoldAt::Place(place) => At::Place(place.clone()),
                    HoldAt::Source => At::SourcePlace(proto::Empty {}),
                };
                Spared::Hold(proto::LegalHold {
                    id: Some(hold.id.clone()), at: Some(at),
                    on: hold.on.iter().map(|(unit, held)| proto::legal_hold::On {
                        unit: Some(unit.clone()), stands: Some(*held == HeldUnit::Stands),
                    }).collect(),
                    rows: hold.rows.iter().map(|(named, id)| proto::legal_hold::Row { table: Some(table(named)), id: Some(id.clone()) }).collect(),
                })
            } }),
            requested_at: erase.requested_at.map(|at| at.0),
        }),
        Mutation::RowDeadline(edit) => Kind::RowDeadline(row_deadline_edit(edit)),
        Mutation::Reaction(edit) => Kind::Reaction(reaction(edit)),
        Mutation::SweepExpired(entries) => Kind::SweepExpired(proto::mutation::SweepExpired {
            entries: entries.iter().map(|entry| proto::mutation::sweep_expired::Entry {
                table: Some(table(&entry.table)), key: Some(entry.key.clone()), expires: Some(entry.expires),
            }).collect(),
        }),
        Mutation::ReclaimBounds(rows) => Kind::ReclaimBounds(proto::mutation::ReclaimBounds {
            rows: rows.iter().map(|row| proto::mutation::reclaim_bounds::Row {
                table: Some(table(&row.table)), key: Some(row.key.clone()),
            }).collect(),
        }),
        Mutation::SeedBound(page) => Kind::SeedBound(proto::mutation::SeedBound {
            table: Some(table(&page.table)), index: Some(page.index.clone()), generation: Some(page.generation), basis: Some(page.basis),
            after: page.after.clone(), through: page.through.clone(), keys: page.keys.clone(),
        }),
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

pub(crate) fn mutation_of(mutation: proto::Mutation) -> Result<Mutation> {
    use proto::mutation::Kind;
    let kind = required(mutation.kind, "a mutation's kind")?;
    if !mutation.bound_debits.is_empty() && !matches!(&kind, Kind::Put(_) | Kind::PutBound(_)) {
        return Err(invalid("Outer bound debits require a put"));
    }
    let debits = bound_debits_of(mutation.bound_debits)?;
    Ok(match kind {
        Kind::Define(mut def) => {
            let visibility = visibility_of(&def)?;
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
            if visibility_of(&definition)?.is_some() || !definition.uncovered_fields.is_empty() {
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
            let bindings = binding_refs_of(bound.bindings)?;
            Mutation::PutBound { table: table_name_of(carrier.table)?, row: PutRow { bound_debits: debits, ..put_row_of(carrier.row)? }, bindings }
        }
        Kind::Delete(delete) => Mutation::Delete {
            table: table_name_of(delete.table)?,
            place: required(delete.place, "a delete's place")?,
            id: required(delete.id, "a delete's id")?,
            units: removal_units(delete.units)?,
        },
        Kind::Retract(retract) => {
            let Ends { from, to } = kept_fields::retract(&retract);
            let limit = |field, told| limit_of(field, told).map_err(|refused| invalid(refused.to_string()));
            Mutation::Retract {
                table: table_name_of(retract.table)?,
                place: required(retract.place, "a retract's place")?,
                id: required(retract.id, "a retract's id")?,
                from: limit("a retract's start", from)?,
                to: limit("a retract's end", to)?,
                units: removal_units(retract.units)?,
            }
        }
        Kind::Delta(d) => {
            let DeltaFields { delta, min_bound, max_bound } = kept_fields::delta(&d);
            Mutation::Delta(rtdb_typed::submit::FieldDelta {
                table: table_name_of(d.table)?, place: required(d.place, "delta place")?, id: required(d.id, "delta id")?,
                column: required(d.column, "delta column")?, delta: required(delta, "delta amount")?, min_bound, max_bound,
            })
        }
        Kind::Add(add) => Mutation::Add(bounded_add_of(add)?),
        Kind::InstantSeries(edit) => Mutation::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::decode_edit(edit)?),
        Kind::SetGlobal(wire) => Mutation::SetGlobal {
            key: valid_global_key(required(wire.key, "a named global key")?)?,
            value_digest: array(required(wire.value_digest, "a named global value digest")?, "global value digest")?,
        },
        Kind::Fence(operation) => Mutation::Fence(rtdb_fold_persisted::history::decode_fence_operation(operation)?),
        Kind::Erase(erase) => Mutation::Erase(EraseUnits {
            hold: limit_of("the hold of an erase", kept_fields::erase_hold(&erase)).map_err(|refused| invalid(refused.to_string()))?.cloned().map(|hold| {
                use proto::legal_hold::At;
                let at = match required(hold.at, "a legal hold's placement")? {
                    At::Place(place) => HoldAt::Place(place),
                    At::SourcePlace(_) => HoldAt::Source,
                };
                let on = hold.on.into_iter().map(|on| Ok((
                    required(on.unit, "a held unit")?,
                    if required(on.stands, "whether a held unit stands")? { HeldUnit::Stands } else { HeldUnit::MayBeGone },
                ))).collect::<Result<Vec<_>>>()?;
                if !on.is_sorted_by(|(left, _), (right, _)| left < right) { return Err(invalid("A hold's units are out of order")); }
                let rows = hold.rows.into_iter().map(|row| Ok((
                    table_name_of(row.table)?, required(row.id, "a held row's id")?,
                ))).collect::<Result<Vec<_>>>()?;
                if !rows.is_sorted_by(|left, right| left < right) { return Err(invalid("A hold's rows are out of order")); }
                Ok::<_, rtdb_value::error::Anomaly>(Hold { id: required(hold.id, "a legal hold's id")?, at, on: on.into_iter().collect(), rows: rows.into_iter().collect() })
            }).transpose()?,
            units: set_of(erase.units, "an erase's units")?,
            permit: array(required(erase.permit, "an erase's permit")?, "erase permit")?,
            requested_at: erase.requested_at.map(Timestamp),
        }),
        Kind::RowDeadline(edit) => Mutation::RowDeadline(row_deadline_edit_of(edit)?),
        Kind::Reaction(edit) => Mutation::Reaction(reaction_of(edit)?),
        Kind::RequireUnique(condition) => Mutation::RequireUnique(unique_of(condition)?),
        Kind::AddOwnerCounter(add) => Mutation::AddOwnerCounter(rtdb_fold_persisted::history::decode_owner_counter_add(add)?),
        Kind::SettleOwnerCounter(settlement) => Mutation::SettleOwnerCounter(
            rtdb_fold_persisted::history::decode_owner_counter_settlement(settlement)?),
        Kind::Observe(observation) => Mutation::Observe(guard_of(observation)?),
        Kind::ReclaimBounds(page) => Mutation::ReclaimBounds(page.rows.into_iter().map(|row| {
            Ok(rtdb_typed::submit::LedgerRow { table: table_name_of(row.table)?, key: required(row.key, "a bound row's key")? })
        }).collect::<Result<_>>()?),
        Kind::SeedBound(page) => Mutation::SeedBound(rtdb_typed::submit::BoundSeedPage {
            table: table_name_of(page.table)?, index: required(page.index, "a seeded bound's index")?,
            generation: required(page.generation, "a seeded bound's generation")?, basis: required(page.basis, "a seeding page's basis")?,
            after: page.after, through: page.through, keys: page.keys,
        }),
        Kind::SweepExpired(sweep) => Mutation::SweepExpired(sweep.entries.into_iter().map(|entry| {
            Ok(rtdb_typed::submit::ExpiryEntry {
                table: table_name_of(entry.table)?, key: required(entry.key, "an expiry's key")?,
                expires: required(entry.expires, "an expiry's instant")?,
            })
        }).collect::<Result<_>>()?),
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

pub(crate) fn history_window_of(window: proto::HistoryWindow) -> Result<HistoryWindow> {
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

fn scoped_unique(condition: &ScopedUnique) -> proto::ScopedUnique {
    proto::ScopedUnique {
        table: Some(table(condition.table())),
        index: Some(condition.index().into()),
        scope: Some(condition.scope().into()),
        held_log: condition.held().map(|(cut, _)| cut.log.bytes().to_vec()),
        held_through: condition.held().map(|(cut, _)| cut.through.0),
        tuples: condition.held().into_iter().flat_map(|(_, tuples)| tuples).map(|tuple| proto::scoped_unique::Tuple {
            values: tuple.values.iter().map(value).collect(),
            holders: tuple.holders.iter().map(|holder| kept_fields::holder_message(HolderRow {
                id: holder.id.clone(),
                database: holder.database.to_vec(),
                position: holder.position,
                valid_from: holder.valid_from,
                valid_to: holder.valid_to,
                custody: holder.custody.to_vec(),
            })).collect(),
            final_holders: tuple.final_holders.iter().map(|holder| proto::scoped_unique::FinalHolder {
                id: Some(holder.id.clone()),
                custody: Some(holder.custody.to_vec()),
            }).collect(),
        }).collect(),
    }
}

fn scoped_unique_of(condition: proto::ScopedUnique) -> Result<ScopedUnique> {
    let tuples = condition.tuples.into_iter().map(|tuple| {
        let holders = tuple.holders.into_iter().map(kept_fields::holder).map(|holder| Ok(ScopedHolder {
            id: required(holder.id, "a scoped holder id")?,
            database: required(holder.database, "a scoped holder database")?.try_into()
                .map_err(|_| invalid("A scoped holder database is 16 bytes"))?,
            position: required(holder.position, "a scoped holder position")?,
            valid_from: required(holder.valid_from, "a scoped holder valid start")?,
            valid_to: holder.valid_to,
            custody: required(holder.custody, "a scoped holder's custody digest")?.try_into()
                .map_err(|_| invalid("A scoped holder custody digest is 32 bytes"))?,
        })).collect::<Result<_>>()?;
        let final_holders = tuple.final_holders.into_iter().map(|holder| Ok(ScopedFinalHolder {
            id: required(holder.id, "a final scoped holder id")?,
            custody: required(holder.custody, "a final scoped holder's custody digest")?.try_into()
                .map_err(|_| invalid("A scoped holder custody digest is 32 bytes"))?,
        })).collect::<Result<_>>()?;
        Ok(ScopedTuple { values: values_of(tuple.values)?, holders, final_holders })
    }).collect::<Result<Vec<_>>>()?;
    let table = table_name_of(condition.table)?;
    let index = required(condition.index, "a scoped claim index")?;
    let scope = required(condition.scope, "a claim scope")?;
    if condition.held_log.is_none() && condition.held_through.is_none() && tuples.is_empty() {
        return ScopedUnique::awaiting(table, index, scope).ok_or_else(|| invalid("Invalid scoped uniqueness address"));
    }
    let held_at = rtdb_value::coord::LogCut {
        log: rtdb_value::coord::LogId::from_bytes(required(condition.held_log, "a scoped claim log")?.try_into()
            .map_err(|_| invalid("A scoped claim log is 32 bytes"))?),
        through: rtdb_value::coord::Version(required(condition.held_through, "a scoped held position")?),
    };
    ScopedUnique::new(table, index, scope, held_at, tuples).ok_or_else(|| invalid("Invalid scoped uniqueness condition"))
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

pub(crate) fn condition(condition: &Condition) -> proto::alternative::Condition {
    use proto::alternative::{Adds, Condition as ProtoCondition, Guards};
    match condition {
        Condition::Guards(group) => ProtoCondition::Guards(Guards { guards: group.guards().iter().map(guard).collect() }),
        Condition::Adds(group) => ProtoCondition::Adds(Adds {
            adds: group.adds().iter().map(bounded_add).collect(),
            procedure_digest: group.procedure_digest().map(|digest| digest.to_vec()),
        }),
        Condition::RequireUnique(condition) => ProtoCondition::RequireUnique(unique(condition)),
        Condition::RequireUniqueAll(group) => ProtoCondition::RequireUniqueAll(proto::UniqueGroup {
            tuples: group.tuples().iter().map(unique).collect(),
        }),
        Condition::ScopedUnique(condition) => ProtoCondition::ScopedUnique(scoped_unique(condition)),
        Condition::AdmittedBoundFit(condition) => ProtoCondition::AdmittedBoundFit(proto::AdmittedBoundFit {
            groups: condition.groups().map(bound_group).collect(),
        }),
    }
}

pub(crate) fn condition_of(condition: proto::alternative::Condition) -> Result<Condition> {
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
        ProtoCondition::ScopedUnique(condition) => Condition::ScopedUnique(scoped_unique_of(condition)?),
        ProtoCondition::AdmittedBoundFit(condition) => Condition::AdmittedBoundFit(
            AdmittedBoundFit::new(condition.groups.into_iter().map(bound_group_of).collect::<Result<_>>()?)
                .ok_or_else(|| invalid("An admitted fit names a nonempty set of distinct bound groups"))?,
        ),
        ProtoCondition::Adds(group) => {
            let adds = BoundedAddGroup::new(group.adds.into_iter().map(bounded_add_of).collect::<Result<_>>()?)
                .ok_or_else(|| invalid("An adapter counter group names distinct cells that refuse overflow"))?;
            Condition::Adds(match group.procedure_digest {
                Some(bytes) => adds.recorded(array(bytes, "a registered procedure digest")?),
                None => adds,
            })
        }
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
        retry_key: Some(submit.retry_key.as_bytes().to_vec()),
        guards: submit.guards.iter().map(guard).collect(),
        ops: submit.ops.iter().map(mutation).collect(),
        alternative: submit.alternative.as_ref().map(alternative),
        within: submit.within.map(history_window),
        blinding: submit.blinding.map(|blinding| blinding.expose().to_vec()),
    }
}

pub(crate) fn submit_of(submit: Option<proto::Submit>) -> Result<Submit> {
    let submit = required(submit, "an adapter submission")?;
    // The lineage name travels in the canonical request's prefix, outside this frozen message.
    Ok(Submit {
        fence_lineage: None,
        blinding: submit.blinding.map(|value| array(value, "a submission's blinding value").map(Blinding::new)).transpose()?,
        database_id: array(required(submit.database_id, "a submission's database")?, "submission database")?,
        retry_key: rtdb_value::retry_identity::RetryIdentity::decode_ledger_bytes(&required(submit.retry_key, "a submission's retry key")?)
            .map_err(|_| invalid("a submission's retry key is not a valid retry identity"))?,
        guards: submit.guards.into_iter().map(guard_of).collect::<Result<_>>()?,
        ops: submit.ops.into_iter().map(mutation_of).collect::<Result<_>>()?,
        alternative: submit.alternative.map(alternative_of).transpose()?,
        within: submit.within.map(history_window_of).transpose()?,
    })
}

/// `submit`'s primary arm, with the bounded adds its condition makes when they fit.
pub(crate) fn primary_arm(submit: &Submit) -> proto::RequestArm {
    proto::RequestArm {
        ops: submit.ops.iter().map(mutation).collect(),
        condition_adds: submit.selected_adds(Branch::Primary).iter().map(bounded_add).collect(),
        ..Default::default()
    }
}

/// `submit`'s alternative arm, with what a follower asks of the condition that selected it.
pub(crate) fn alternative_arm(submit: &Submit) -> Option<proto::RequestArm> {
    submit.alternative.as_ref().map(|alternative| proto::RequestArm {
        ops: alternative.on_false.iter().map(mutation).collect(),
        fit: submit.fit_condition().into_iter().flat_map(AdmittedBoundFit::groups).map(bound_group).collect(),
        denies_procedure: submit.procedure_digest().map(|_| true),
        ..Default::default()
    })
}

/// `submit`'s guards and condition, without the adds [`primary_arm`] has. `None` where it has neither.
pub(crate) fn request_premises(submit: &Submit) -> Option<proto::RequestPremises> {
    use proto::alternative::Condition as Wire;
    if submit.guards.is_empty() && submit.alternative.is_none() { return None; }
    Some(proto::RequestPremises {
        guards: submit.guards.iter().map(guard).collect(),
        condition: submit.alternative.as_ref().map(|alternative| {
            let mut condition = condition(&alternative.condition);
            if let Wire::Adds(group) = &mut condition { group.adds.clear(); }
            proto::Alternative { condition: Some(condition), on_false: Vec::new() }
        }),
    })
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

/// The columns of a row, or the fields of a struct, each under its own name.
fn columns_of(columns: Vec<proto::typed_value::Field>) -> Result<BTreeMap<String, Value>> {
    each_once(
        columns, |column| Ok((required(column.name, "a column's name")?, value_of(column.value)?)), BTreeMap::len, "the columns",
    )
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
            Lineage::Evolves { added, adds, staged, bounds } => Kind::Evolves(Evolves {
                added: added.iter().map(|(column, position)| Added { column: Some(column.clone()), position: Some(*position) }).collect(),
                adds: adds.iter().cloned().collect(),
                staged: staged.iter().map(|stage| evolves::StagedIndex {
                    index: Some(index_def(&stage.index)),
                    added_columns: stage.added_columns.iter().map(column_def).collect(),
                    target_expires: Some(stage.target_expires),
                    lease: Some(stage_lease(&stage.owner, stage.expires_at_micros)),
                    seed: stage.seed,
                }).collect(),
                bounds: bounds.iter().map(|(index, position)| evolves::Bound { index: Some(index.clone()), position: Some(*position) }).collect(),
            }),
        }),
    }
}

fn lineage_of(lineage: Option<proto::Lineage>) -> Result<Lineage> {
    use proto::lineage::Kind;
    Ok(match required(required(lineage, "a definition's lineage")?.kind, "a lineage's kind")? {
        Kind::Fresh(_) => Lineage::Fresh,
        Kind::Evolves(evolves) => {
            let added = each_once(evolves.added, |column| Ok((
                required(column.column, "an added column's name")?, required(column.position, "an added column's position")?,
            )), BTreeMap::len, "the added columns")?;
            let adds = each_once(evolves.adds, Ok, BTreeSet::len, "the columns that a define adds")?;
            let staged = evolves.staged.into_iter().map(|stage| {
                let StageLease { owner, expires_at_micros } = stage_lease_of(stage.lease)?;
                Ok(StagedIndex {
                    index: index_def_of(required(stage.index, "a staged index's declaration")?)?,
                    added_columns: stage.added_columns.into_iter().map(column_def_of).collect::<Result<_>>()?,
                    target_expires: required(stage.target_expires, "a staged index's target expiry mode")?,
                    owner, expires_at_micros, seed: stage.seed,
                })
            }).collect::<Result<Vec<_>>>()?;
            if staged.iter().map(|stage| &stage.index.name).collect::<BTreeSet<_>>().len() != staged.len() {
                return Err(invalid("A tx outcome record stages one index twice"));
            }
            let bounds = each_once(evolves.bounds, |bound| Ok((
                required(bound.index, "a bound's index")?, required(bound.position, "a bound's generation")?,
            )), BTreeMap::len, "the bounds")?;
            Lineage::Evolves { added, adds, staged, bounds }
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
        Write::Delete { table: written, key, valid, units } => Kind::Delete(Delete {
            units: set(units),
            table: Some(table(written)), key: Some(key.clone()),
            valid: Some(match valid {
                DeleteValidTime::Interval(valid) => Valid::ValidInterval(valid_time(*valid)),
                DeleteValidTime::All => Valid::All(proto::Empty {}),
                DeleteValidTime::FromCommit => Valid::FromCommit(proto::Empty {}),
            }),
        }),
        Write::Erase { table: written, key, permit, units, versions, ends_visible } => Kind::Erase(Erase {
            table: Some(table(written)),
            key: Some(key.clone()),
            permit: Some(permit.to_vec()),
            units: set(units),
            versions: versions.iter().map(version_at).collect(),
            ends_visible: Some(*ends_visible),
        }),
        Write::InstantSeries(edit) => Kind::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::encode_edit(edit)),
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

/// The units a removal carries: none, or a canonical set.
fn removal_units(units: Vec<Vec<u8>>) -> Result<BTreeSet<Vec<u8>>> {
    set_of(units, "a removal's units")
}

pub(crate) fn write_of(write: proto::Write) -> Result<Write> {
    use proto::write::Kind;
    Ok(match required(write.kind, "a write's kind")? {
        Kind::Define(define) => {
            let mut def = required(define.def, "a typed table definition")?;
            let visibility = visibility_of(&def)?;
            let uncovered_fields = uncovered_fields(std::mem::take(&mut def.uncovered_fields))?;
            let def = table_def_of(Some(def))?;
            def.validate().map_err(invalid)?;
            Write::Define { def, lineage: lineage_of(define.lineage)?, visibility, uncovered_fields }
        }
        Kind::Drop(dropped) => Write::Drop(table_name_of(Some(dropped))?),
        Kind::Put(put) => Write::Put { table: table_name_of(put.table)?, row: row_of(put.row)? },
        Kind::Delete(delete) => Write::Delete {
            table: table_name_of(delete.table)?, key: required(delete.key, "a delete's key")?,
            units: removal_units(delete.units)?,
            valid: match required(delete.valid, "the valid time that a delete ends")? {
                Valid::All(_) => DeleteValidTime::All,
                Valid::FromCommit(_) => DeleteValidTime::FromCommit,
                Valid::ValidInterval(wire) => {
                    let valid = valid_time_of(Some(wire))?;
                    if valid.from >= valid.to.unwrap_or(i64::MAX) { return Err(invalid("A retract interval must be nonempty")); }
                    DeleteValidTime::Interval(valid)
                }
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
        Kind::InstantSeries(edit) => Write::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::decode_edit(edit)?),
        Kind::SetGlobal(change) => Write::SetGlobal {
            key: valid_global_key(required(change.key, "a named global key")?)?,
            value_digest: array(required(change.value_digest, "a named global value digest")?, "global value digest")?,
        },
        Kind::EndExpiries(ended) => {
            // The instants travel ascending and distinct, at least one.
            if ended.expiries.is_empty() || !ended.expiries.is_sorted_by(|left, right| left < right) {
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
    fn a_retired_bound_movement_cannot_decode_as_a_mutation() {
        let encoded = [0x5a, 2, 0x0a, 0];
        let wire = proto::Mutation::decode(encoded.as_slice()).unwrap();
        assert_eq!(mutation_of(wire).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
    }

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
            valid_mode: true.into(),
            expires: false,
            place_by: Some(rtdb_typed::model::PlaceBy::place()),
            domain: None,
        };
        let add = BoundedAdd {
            bound_debits: Default::default(),
            table: notes(), place: b"p".to_vec(), id: b"a".to_vec(), column: "n".into(), delta: -2, min: 0, max: 10, overflow: Overflow::Refuse,
            expires: Some(90),
            units_on_create: [b"subject".to_vec()].into(),
            bindings: Vec::new(),
        };
        Submit {
            fence_lineage: None, blinding: None,
            database_id: [3; 32],
            retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([5; 16]).unwrap(),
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
                Mutation::Retract { table: notes(), place: b"p".to_vec(), id: b"a".to_vec(), units: BTreeSet::from([b"unit/removal".to_vec()]),
                    from: Some(Instant::At(6)), to: Some(Instant::CommitTime { plus_micros: 10 }) },
                Mutation::Erase(EraseUnits { units: [b"u".to_vec()].into(), permit: [7; 32], hold: Some(Hold { id: b"h".to_vec(), at: HoldAt::Place(b"p".to_vec()),
                    on: [(b"file".to_vec(), HeldUnit::MayBeGone), (b"row".to_vec(), HeldUnit::Stands)].into(), rows: [(notes(), b"a".to_vec()), (notes(), b"b".to_vec())].into() }), requested_at: None }),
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
            for first in [true, false] {
                let mut silent = bound.clone();
                let flags = &mut silent.bindings[0];
                if first { flags.must_exist = None } else { flags.attach_only = None }
                let silent = proto::Mutation { kind: Some(proto::mutation::Kind::PutBound(silent)) };
                assert_eq!(mutation_of(silent).unwrap_err().code, invalid("").code, "a lost flag is not read as false");
            }
            bound.bindings[0].proposed_unit.as_mut().unwrap()[8..16].copy_from_slice(b"RTDBIND1");
            assert_eq!(mutation_of(encoded).unwrap_err().code, invalid("").code);

            let add = Mutation::Add(BoundedAdd {
                table: notes(), place: b"p".to_vec(), id: b"c".to_vec(), column: "n".into(), delta: 1, min: 0, max: 9,
                overflow: Overflow::Refuse, expires: None, units_on_create: [b"u".to_vec()].into(),
                bindings: vec![BindingRef { place: b"p".to_vec(), subject: [3; 32], intent }],
                bound_debits: Default::default(),
            });
            let mut encoded = mutation(&add);
            assert_eq!(mutation_of(encoded.clone()).unwrap(), add);
            let Some(proto::mutation::Kind::Add(bound)) = encoded.kind.as_mut() else { unreachable!() };
            bound.bindings[0].proposed_unit.as_mut().unwrap()[8..16].copy_from_slice(b"RTDBIND1");
            assert_eq!(mutation_of(encoded).unwrap_err().code, invalid("").code);
        }
    }

    #[test]
    fn hot_delta_round_trips_present_zero_and_absent_bounds() {
        let mut sent = submit_value();
        sent.ops = vec![Mutation::Delta(rtdb_typed::submit::FieldDelta {
            table: notes(), place: b"p".to_vec(), id: b"a".to_vec(), column: "n".into(),
            delta: -1, min_bound: Some(0), max_bound: None,
        })];
        let bytes = submit(&sent).encode_to_vec();
        let received = submit_of(Some(proto::Submit::decode(bytes.as_slice()).unwrap())).unwrap();
        assert_eq!(received, sent);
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
    fn frozen_reaction_withdrawal_bytes_require_an_interest_id_and_a_word_on_owed_work() {
        let interest = uuid::Uuid::from_bytes([7; 16]);
        let input = Mutation::Reaction(rtdb_typed::submit::reaction::ReactionMutation::Withdraw {
            id: interest, owed: rtdb_typed::submit::reaction::OwedWork::GiveUp,
        });
        let frozen = b"\x6a\x16\x12\x14\x0a\x10\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x10\x02";
        assert_eq!(mutation(&input).encode_to_vec().as_slice(), frozen);
        assert_eq!(mutation_of(proto::Mutation::decode(frozen.as_slice()).unwrap()).unwrap(), input);

        let silent = b"\x6a\x14\x12\x12\x0a\x10\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07\x07";
        for incomplete in [b"\x6a\x02\x12\x00".as_slice(), silent] {
            let incomplete = proto::Mutation::decode(incomplete).unwrap();
            assert_eq!(mutation_of(incomplete).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
        }
    }

    #[test]
    fn reaction_mutations_round_trip_in_the_canonical_request() {
        use rtdb_domain::cell::KeyHashRange;
        use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::reaction::{OwedWork, ReactionInterest, ReactionMutation}};
        use rtdb_value::{coord::Version, place::Selector};
        let id = uuid::Uuid::from_u128(73);
        let edits = [
            ReactionMutation::Enroll(ReactionInterest::new(id, TableName::new("app", "jobs").unwrap(),
                Some(Selector::Family(b"orders".to_vec())), KeyHashRange::new(1, 1 << 32)).unwrap()),
            ReactionMutation::Enroll(ReactionInterest::new_keyed(id, TableName::new("app", "jobs").unwrap(),
                Some(Selector::Family(b"orders".to_vec())), KeySelector::DeclaredColumn("tenant".into()),
                LaneCount::try_from(16).unwrap()).unwrap()),
            ReactionMutation::Repartition { id, expected_generation: Version(3), lane_count: LaneCount::ONE },
            ReactionMutation::Withdraw { id, owed: OwedWork::Refuse },
            ReactionMutation::Withdraw { id, owed: OwedWork::GiveUp },
            ReactionMutation::Advance { interest: id, place: b"one".to_vec(), event: uuid::Uuid::from_u128(2), through: Version(8),
                lost: Some(rtdb_typed::changes::LostHistory { through: Version(5), reason: rtdb_typed::changes::LossReason::Unsigned }) },
            ReactionMutation::Advance { interest: id, place: Vec::new(), event: uuid::Uuid::from_u128(2), through: Version(8),
                lost: Some(rtdb_typed::changes::LostHistory { through: Version(8), reason: rtdb_typed::changes::LossReason::Erased }) },
        ];
        for edit in edits {
            let input = Mutation::Reaction(edit);
            assert_eq!(mutation_of(mutation(&input)).unwrap(), input);
        }
        let everywhere = Mutation::Reaction(ReactionMutation::Enroll(
            ReactionInterest::new(id, TableName::new("app", "jobs").unwrap(), None, None).unwrap()));
        let mut stored = mutation(&everywhere);
        assert_eq!(mutation_of(stored.clone()).unwrap(), everywhere);
        let Some(proto::mutation::Kind::Reaction(proto::ReactionEdit { edit: Some(proto::reaction_edit::Edit::Enroll(enroll)) })) =
            stored.kind.as_mut() else { panic!("an enrollment") };
        enroll.members = None;
        assert_eq!(mutation_of(stored).unwrap_err().code, invalid("").code, "lost members are not every place");
    }

    #[test]
    fn a_stored_erase_and_a_stored_delete_say_how_far_they_reach() {
        let erase = |hold| Mutation::Erase(EraseUnits { units: [b"u".to_vec()].into(), permit: [7; 32], hold, requested_at: None });
        for sent in [erase(None), erase(Some(Hold { id: b"h".to_vec(), at: HoldAt::Source, on: [(b"u".to_vec(), HeldUnit::Stands)].into(), rows: [].into() }))] {
            let mut stored = mutation(&sent);
            assert_eq!(mutation_of(stored.clone()).unwrap(), sent);
            let Some(proto::mutation::Kind::Erase(erase)) = stored.kind.as_mut() else { panic!("an erase") };
            erase.spared = None;
            assert_eq!(mutation_of(stored).unwrap_err().code, invalid("").code, "a lost hold is not an erase without one");
        }
        let interval = |to| DeleteValidTime::Interval(ValidTime { from: 3, to });
        for valid in [DeleteValidTime::All, DeleteValidTime::FromCommit, interval(Some(9)), interval(None)] {
            let sent = Write::Delete { table: notes(), key: b"k".to_vec(), valid, units: BTreeSet::new() };
            let mut stored = write(&sent);
            assert_eq!(write_of(stored.clone()).unwrap(), sent);
            let Some(proto::write::Kind::Delete(delete)) = stored.kind.as_mut() else { panic!("a delete") };
            match delete.valid.as_mut() {
                Some(Valid::ValidInterval(interval)) => interval.end = None,
                _ => delete.valid = None,
            }
            assert_eq!(write_of(stored).unwrap_err().code, invalid("").code, "a lost reach is not another one");
        }
    }

    #[test]
    fn a_stored_removal_says_where_it_has_no_limit() {
        let removal = |from, to| Mutation::Retract {
            table: notes(), place: b"p".to_vec(), id: b"a".to_vec(), units: BTreeSet::new(), from, to,
        };
        let (start, end) = (Instant::At(6), Instant::CommitTime { plus_micros: 10 });
        for (from, to) in [(None, None), (Some(start), None), (None, Some(end)), (Some(start), Some(end)), (Some(end), Some(start))] {
            let sent = removal(from, to);
            assert_eq!(mutation_of(mutation(&sent)).unwrap(), sent);
        }
        for first in [true, false] {
            let mut stored = mutation(&removal(Some(start), Some(end)));
            let Some(proto::mutation::Kind::Retract(retract)) = stored.kind.as_mut() else { panic!("a removal") };
            if first { retract.from = None } else { retract.to = None }
            assert_eq!(mutation_of(stored).unwrap_err().code, invalid("").code, "a lost end is not the whole history");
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
        unknown_schema.ops = vec![proto::Mutation { bound_debits: Vec::new(), kind: Some(proto::mutation::Kind::Delete(proto::mutation::Delete {
            table: Some(proto::TypedTable { schema: Some("other".into()), name: Some("notes".into()) }),
            place: Some(b"p".to_vec()), id: Some(b"a".to_vec()), units: Vec::new(),
        })) }];
        for refused in [empty_window, twice, unknown_schema] {
            assert_eq!(submit_of(Some(refused)).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
        }
    }

    #[test]
    fn a_sweep_and_the_entries_it_ends_round_trip_and_ended_instants_travel_ascending() {
        let sweep = Submit::sweep([3; 32], rtdb_value::retry_identity::RetryIdentity::bounded(Timestamp(7), [2; 16]).unwrap(), vec![rtdb_typed::submit::ExpiryEntry {
            table: notes(), key: rtdb_value::place::row_key(b"place", b"key"), expires: -5,
        }]);
        let bytes = submit(&sweep).encode_to_vec();
        assert_eq!(submit_of(Some(proto::Submit::decode(bytes.as_slice()).unwrap())).unwrap(), sweep);
        let ended = Write::EndExpiries { table: notes(), key: b"k".to_vec(), expiries: [-3, 7].into() };
        assert_eq!(write_of(write(&ended)).unwrap(), ended);
        let proto::Write { kind: Some(proto::write::Kind::EndExpiries(entries)) } = write(&ended) else { panic!("ended entries") };
        for expiries in [vec![7, -3], vec![7, 7], Vec::new()] {
            let refused = proto::Write { kind: Some(proto::write::Kind::EndExpiries(proto::write::EndExpiries { expiries, ..entries.clone() })) };
            assert_eq!(write_of(refused).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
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
    fn committed_mode_requires_a_known_tag_and_its_physical_schema() {
        use rtdb_typed::model::ValidMode;
        let mut def = legal_hold_definition();
        def.columns = ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into();
        def.indexes.clear();
        def.domain = None;
        let reload = |wire: proto::Write| {
            let bytes = wire.encode_to_vec();
            write_of(proto::Write::decode(bytes.as_slice()).unwrap())
        };
        for mode in [ValidMode::None, ValidMode::Period, ValidMode::Instant] {
            def.valid_mode = mode;
            let wire = write(&Write::Define {
                def: def.clone(), lineage: Lineage::Fresh, visibility: None, uncovered_fields: BTreeSet::new(),
            });
            let Write::Define { def: restored, .. } = reload(wire.clone()).unwrap() else { panic!() };
            assert_eq!(restored, def);
            for tag in [None, Some(-1), Some(3), Some(2)] {
                let mut damaged = wire.clone();
                let Some(proto::write::Kind::Define(record)) = &mut damaged.kind else { panic!() };
                let schema = record.def.as_mut().unwrap();
                schema.valid_mode = tag;
                if tag == Some(2) { schema.columns.pop(); }
                assert_eq!(reload(damaged).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
            }
        }
    }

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
        let lost = proto::TypedTableDef { placed_by_key_place: None, ..table_def(&def, None) };
        assert!(table_def_of(Some(lost)).is_err(), "a definition says where its rows are");
        let kept = table_def(&def, None);
        let at = kept.indexes.iter().position(|index| index.name.as_deref() == Some("by_note_total")).unwrap();
        let lost = |lose: fn(&mut proto::typed_index_def::Total)| {
            let mut kept = kept.clone();
            let Some(proto::typed_index_def::Kind::Total(total)) = &mut kept.indexes[at].kind else { panic!("a total") };
            lose(total);
            table_def_of(Some(kept)).is_err()
        };
        assert!(lost(|total| total.limit = None), "a lost bound does not let every spend through");
        assert!(lost(|total| total.keeps_erased = None) && lost(|total| total.on_expire = None) && lost(|total| total.overflow = None));
        assert_eq!(visibility_of(&kept).unwrap(), None);
        assert!(visibility_of(&proto::TypedTableDef { visible_by: None, ..kept }).is_err(), "a lost label column is not a table that all see");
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
