//! The typed-table vocabulary of an adapter submission as the tx outcome/retry family carries it: its values, tables,
//! definitions and predicates, the [`Submit`] a canonical request carries and the adapter fingerprint digests, and the
//! writes and recorded results a submit frame carries.
//!
//! Every set travels ascending and every map in key order, so a value has one encoding; a decoder refuses a repeated
//! member of a set or key of a map, and a value its type does not admit, with [`INVALID_FAMILY_RECORD`](crate::errors::INVALID_FAMILY_RECORD).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_index::projection::RouterScheme;
use rtdb_value::scope::{ScopeTagColumn};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};

use super::typed_step::{self, DefineMutationKind, IndexOptionsVerdict, UnionSelectorVerdict};
use super::{array, each_once, invalid, known, listed, kept_fields::{self, AddFields, BindingFlags, DeltaFields, Ends, HolderRow, PutTimes, SelectorRow, TotalForm, ValidEnds}, proto, required, unboxed};
use super::column_types::{column_type, column_type_said};
pub(crate) use super::stored_deadlines::{cancelled_deadline, row_deadline, row_deadline_cancelled};
use super::stored_deadlines::{address_said, cancelled_schedule_said, row_deadline_cancelled_said, row_deadline_edit, row_deadline_edit_said, row_deadline_said};
pub(crate) use super::stored_values::value;
use super::stored_values::{columns, columns_said, value_said, values_said};
use super::words::{self, column, compare, instant, on_expire, overflow, table, version_at};
pub(crate) use super::words::{branch, window as history_window};
use super::proto::{erase_units::Spared, typed_index_def::total::Limit, typed_table_def::VisibleBy, write::delete::Valid};
use rtdb_wire::told::reach::{limit_of, reach, Reach};
use rtdb_typed::submit::{BoundGroup, ExpiredEvent, AdmittedBoundFit, ScopedFinalHolder, ScopedHolder, ScopedTuple, ScopedUnique, UniqueCondition, UniqueGroup};
use rtdb_typed::submit::{AddResult, Alternative, AssertionGroup, Blinding, BoundedAdd, BoundedAddGroup, Branch, Condition, DeleteValidTime, EraseUnits, Guard, HeldUnit, HistoryWindow, Hold, HoldAt, Instant, Lineage, Mutation, PutRow, RowDeadlineCancelled, RowDeadlineEdit, RowDeadlineEdited, Submit, Term, VersionAt, Write};
use rtdb_typed::filter::{IndexedMembership, MembershipInterval, MembershipIntervalSet, MembershipRegistry, MembershipSelector, PlaceSetSelector, PlaceSetUnion};
use rtdb_index::lifecycle::StageLease;
use rtdb_value::place::Clearance;
use rtdb_typed::{filter::{Column, Compare, Filter, Keyset, OrderKey, Predicate, ValidSelect}, model::{ColumnDef, ColumnType, F64, IndexDef, IndexKind, Row, StagedIndex, TableDef, TableName, ValidTime, Value}};

pub(crate) fn table_name_of(table: Option<proto::TypedTable>) -> Result<TableName> {
    let table = required(table, "a typed table")?;
    let schema = required(table.schema, "a typed table's schema")?;
    let name = required(table.name, "a typed table's name")?;
    known(TableName::new(&schema, &name), "A typed table is app.<name> or sys.<name>")
}

/// `members` as the family carries a set: ascending, each once.
pub(crate) fn set(members: &BTreeSet<Vec<u8>>) -> Vec<Vec<u8>> { members.iter().cloned().collect() }

/// The set `members` carries, refusing a member carried twice.
pub(crate) fn set_of(members: Vec<Vec<u8>>, name: &str) -> Result<BTreeSet<Vec<u8>>> {
    each_once(members, Ok, BTreeSet::len, name)
}

pub(crate) fn value_of(value: Option<proto::TypedValue>) -> Result<Value> {
    value_said(required(value, "a typed value")?).map_err(invalid)
}

fn values_of(values: Vec<proto::TypedValue>) -> Result<Vec<Value>> { values_said(values).map_err(invalid) }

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

fn column_type_of(ty: Option<proto::TypedColumnType>) -> Result<ColumnType> {
    column_type_said(&required(ty, "a column type")?).map_err(invalid)
}

fn index_def_kind(kind: &IndexKind) -> proto::typed_index_def::Kind {
    use proto::typed_index_def::{Kind, Ordered, Total};
    match kind {
        IndexKind::Ordered { columns } => Kind::Ordered(Ordered { columns: columns.clone() }),
        IndexKind::Total { group_by, sums, keeps_erased, overflow, on_expire, bound } => Kind::Total(Total {
            group_by: group_by.clone(), sums: sums.clone(), keeps_erased: Some(*keeps_erased),
            limit: Some(match bound {
                None => Limit::Unbounded(proto::Empty {}),
                Some(bound) => Limit::Bound(proto::typed_index_def::total::Bound {
                    sum: bound.sum.clone(), max: Some(bound.max), scope: bound.scope.clone(),
                }),
            }),
            overflow: Some(self::overflow(*overflow)),
            on_expire: Some(self::on_expire(*on_expire)),
        }),
        IndexKind::Text { column, .. } => Kind::Text(column.clone()),
        IndexKind::Vector { column, router: RouterScheme::LearnedPerPlace, .. } => Kind::Vector(column.clone()),
        IndexKind::Spatial { column, .. } => Kind::Spatial(column.clone()),
    }
}

fn index_def(index: &IndexDef) -> proto::TypedIndexDef {
    let mut wire = proto::TypedIndexDef {
        name: Some(index.name.clone()),
        kind: Some(index_def_kind(&index.kind)),
        ..Default::default()
    };
    match &index.kind {
        IndexKind::Text { analyzer, filter_fields, .. } => {
            wire.text_analyzer = (*analyzer != Default::default()).then(|| (*analyzer).into());
            wire.text_filter_fields = filter_fields.clone();
        }
        IndexKind::Vector { filter_fields, recall, model, .. } => {
            wire.vector_filter_fields = filter_fields.clone();
            wire.vector_recall = recall.map(|target| target.0);
            wire.vector_model = model.clone();
        }
        IndexKind::Spatial { partition_fields, .. } => wire.spatial_partition_fields = partition_fields.clone(),
        IndexKind::Ordered { .. } | IndexKind::Total { .. } => {}
    }
    wire
}

fn total_index_kind_of(total: proto::typed_index_def::Total) -> Result<IndexKind> {
    let TotalForm { keeps_erased, overflow, on_expire, bound } = kept_fields::total(&total);
    Ok(IndexKind::Total {
        keeps_erased: required(keeps_erased, "whether a total keeps what was erased")?,
        bound: limit_of("the bound of a total", bound).map_err(|refused| invalid(refused.to_string()))?.map(|bound| {
            let max = required(bound.max, "the most of a total's bound")?;
            Ok::<_, rtdb_value::error::Anomaly>(rtdb_typed::model::TotalBound::new(bound.sum.clone(), max, bound.scope.clone()))
        }).transpose()?,
        on_expire: known(words::on_expire_said(required(on_expire, "a total's expiry policy")?),
            "A total requires a recognized expiry policy")?,
        overflow: known(words::overflow_said(required(overflow, "a total's overflow policy")?),
            "A total requires a recognized overflow policy")?,
        group_by: total.group_by, sums: total.sums,
    })
}

fn index_kind_flags(kind: &proto::typed_index_def::Kind) -> (bool, bool, bool) {
    use proto::typed_index_def::Kind;
    (matches!(kind, Kind::Text(_)), matches!(kind, Kind::Vector(_)), matches!(kind, Kind::Spatial(_)))
}

fn check_index_def_options(kind: &proto::typed_index_def::Kind, index: &proto::TypedIndexDef) -> Result<()> {
    let (is_text, is_vector, is_spatial) = index_kind_flags(kind);
    let vector_opts_empty = index.vector_filter_fields.is_empty() && index.vector_recall.is_none() && index.vector_model.is_none();
    match typed_step::index_options_consistent(
        is_text, index.text_filter_fields.is_empty(), is_vector, vector_opts_empty,
        is_spatial, index.spatial_partition_fields.is_empty(),
    ) {
        IndexOptionsVerdict::Valid => Ok(()),
        IndexOptionsVerdict::RequiresText => Err(invalid("text filter fields require a text index")),
        IndexOptionsVerdict::RequiresVector => Err(invalid("vector options require a vector index")),
        IndexOptionsVerdict::RequiresSpatial => Err(invalid("spatial partition fields require a spatial index")),
    }
}

fn text_index_kind_of(column: String, analyzer: Option<String>, filter_fields: Vec<String>) -> Result<IndexKind> {
    let analyzer = match analyzer {
        Some(raw) => raw.try_into().map_err(|message: String| invalid(message))?,
        None => Default::default(),
    };
    Ok(IndexKind::Text { column, analyzer, filter_fields })
}

fn index_def_of(index: proto::TypedIndexDef) -> Result<IndexDef> {
    use proto::typed_index_def::Kind;
    let kind = required(index.kind.clone(), "an index's kind")?;
    check_index_def_options(&kind, &index)?;
    let kind = match kind {
        Kind::Ordered(ordered) => IndexKind::Ordered { columns: ordered.columns },
        Kind::Total(total) => total_index_kind_of(total)?,
        Kind::Text(column) => text_index_kind_of(column, index.text_analyzer, index.text_filter_fields)?,
        Kind::Vector(column) => IndexKind::Vector {
            column, filter_fields: index.vector_filter_fields, recall: index.vector_recall.map(F64),
            model: index.vector_model, router: RouterScheme::LearnedPerPlace,
        },
        Kind::Spatial(column) => IndexKind::Spatial { column, partition_fields: index.spatial_partition_fields },
    };
    Ok(IndexDef { name: required(index.name, "an index's name")?, kind })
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

pub(crate) fn table_def(def: &TableDef, visibility: Option<&ScopeTagColumn>) -> proto::TypedTableDef {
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
        rewind_exempt: Some(def.rewind_exempt),
    }
}

fn domain_of(domain: proto::TypedDomainDecl) -> Result<rtdb_value::domain::DomainDecl> {
    let partitioned = required(domain.partitioned, "a domain's partitioning")?;
    if !typed_step::domain_partition_valid(partitioned, domain.partition_columns.is_empty()) {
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
fn visibility_of(def: &proto::TypedTableDef) -> Result<Option<ScopeTagColumn>> {
    Ok(match required(def.visible_by.as_ref(), "whether a definition names a label column")? {
        VisibleBy::VisibilityColumn(column) => Some(ScopeTagColumn { column: column.clone() }),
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
        rewind_exempt: required(def.rewind_exempt, "whether a definition outlives a restore")?,
    })
}

fn uncovered_fields(fields: Vec<String>) -> Result<BTreeSet<String>> {
    each_once(fields, Ok, BTreeSet::len, "a definition's uncovered fields")
}

fn column_of(column: Option<proto::TypedColumn>) -> Result<Column> {
    Ok(words::column_said(required(required(column, "a predicate's column")?.kind, "a predicate column's kind")?))
}

fn compare_of(op: Option<i32>) -> Result<Compare> {
    known(words::compare_said(required(op, "a comparison's operator")?), "A tx outcome record names no comparison")
}

fn encode_place_set_selector(selector: &PlaceSetSelector) -> proto::filter::place_set_union::Selector {
    match selector {
        PlaceSetSelector::Indexed { family, membership } => proto::filter::place_set_union::Selector {
            family: Some(family.clone()), membership: Some(place_set(membership, None).into()),
            exact_destination: None, interval_set: None,
        },
        PlaceSetSelector::IndexedIntervals { registry, intervals } => proto::filter::place_set_union::Selector {
            family: None, membership: Some(membership_registry(registry).into()), exact_destination: None,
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
    }
}

fn encode_leaf_filter(node: &Filter) -> Option<proto::filter::Kind> {
    use proto::filter::{Compare as ProtoCompare, Contains, In, Keyset as ProtoKeyset, Kind, Prefix};
    Some(match node {
        Filter::Compare { column: on, op, value: operand } => Kind::Compare(ProtoCompare {
            column: Some(column(on)), op: Some(compare(*op)), value: Some(value(operand)),
        }),
        Filter::In { column: on, values } => Kind::In(In { column: Some(column(on)), values: values.iter().map(value).collect() }),
        Filter::Prefix { column: on, prefix } => Kind::Prefix(Prefix { column: Some(column(on)), prefix: Some(value(prefix)) }),
        Filter::IsNull(on) => Kind::IsNull(column(on)),
        Filter::Contains { column: on, value: operand } => Kind::Contains(Contains { column: Some(column(on)), value: Some(value(operand)) }),
        Filter::Keyset { order, key, side } => Kind::Keyset(ProtoKeyset {
            order: order.iter().map(|key| proto::OrderKey { column: Some(column(&key.column)), descending: Some(key.descending) }).collect(),
            key: key.0.iter().map(value).collect(), side: Some(words::side(*side)),
        }),
        _ => return None,
    })
}

fn filter(node: &Filter) -> proto::Filter {
    use proto::filter::{Filters, Kind};
    let kind = match encode_leaf_filter(node) {
        Some(kind) => kind,
        None => match node {
            Filter::And(filters) => Kind::And(Filters { filters: filters.iter().map(self::filter).collect() }),
            Filter::Or(filters) => Kind::Or(Filters { filters: filters.iter().map(self::filter).collect() }),
            Filter::Not(negated) => Kind::Not(self::filter(negated).into()),
            Filter::PlaceSet { membership, residual } => Kind::PlaceSet(place_set(membership, residual.as_deref()).into()),
            Filter::PlaceSetUnion { union, residual } => Kind::PlaceSetUnion(proto::filter::PlaceSetUnion {
                selectors: union.selectors().map(encode_place_set_selector).collect(),
                residual: residual.as_deref().map(|operand| filter(operand).into()),
            }.into()),
            Filter::Cleared { reader, except, residual } => Kind::Cleared(proto::filter::Cleared {
                reader: Some(reader.spelling().to_vec()), except: set(except), residual: Some(filter(residual).into()),
                except_count: Some(except.len() as u64),
            }.into()),
            _ => return proto::Filter { kind: None },
        },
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

    if typed_step::membership_group_conflicts_ordered(set.ordered_selector.is_some(), set.group.is_empty()) {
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

fn decode_membership_interval(interval: proto::filter::place_set_union::Interval) -> Result<MembershipInterval> {
    let family = required(interval.family, "an interval family")?;
    let (lower, upper) = membership_bounds_of(required(interval.range, "an interval range")?)?;
    Ok(MembershipInterval { family, lower, upper })
}

fn decode_indexed_intervals(
    membership: Option<proto::filter::PlaceSet>, interval_set: Option<proto::filter::place_set_union::IntervalSet>,
) -> Result<PlaceSetSelector> {
    let intervals = required(interval_set, "an interval set")?.intervals.into_iter().map(decode_membership_interval).collect::<Result<Vec<_>>>()?;
    Ok(PlaceSetSelector::IndexedIntervals {
        registry: membership_registry_of(required(membership, "a selector membership")?)?,
        intervals: MembershipIntervalSet::new(intervals).ok_or_else(|| invalid("Membership intervals must be nonempty, ordered and disjoint"))?,
    })
}

fn decode_union_selector(selector: proto::filter::place_set_union::Selector) -> Result<PlaceSetSelector> {
    let membership = selector.membership.map(unboxed::<proto::filter::PlaceSet>);
    let (residual_none, ordered_none, group_empty) = membership.as_ref().map_or((true, true, true), |m| {
        (m.residual.is_none(), m.ordered_selector.is_none(), m.group.is_empty())
    });
    let family_empty = selector.family.as_ref().map_or(true, Vec::is_empty);
    match typed_step::union_selector_verdict(
        selector.exact_destination.is_some(), selector.family.is_some(), family_empty, membership.is_some(),
        selector.interval_set.is_some(), residual_none, ordered_none, group_empty,
    ) {
        UnionSelectorVerdict::ExactDestination => Ok(PlaceSetSelector::ExactDestination(required(selector.exact_destination, "an exact destination")?)),
        UnionSelectorVerdict::Indexed => Ok(PlaceSetSelector::Indexed {
            family: required(selector.family, "a selector family")?,
            membership: indexed_membership_of(required(membership, "a selector membership")?)?,
        }),
        UnionSelectorVerdict::IndexedIntervals => decode_indexed_intervals(membership, selector.interval_set),
        UnionSelectorVerdict::InvalidResidual => Err(invalid("A union selector has no residual")),
        UnionSelectorVerdict::InvalidIntervalMembership => Err(invalid("A membership interval set must supply only registry fields in membership")),
        UnionSelectorVerdict::InvalidShape => Err(invalid("A union selector needs an exact destination or a family and registry interval")),
    }
}

fn decode_keyset_filter(keyset: proto::filter::Keyset) -> Result<Filter> {
    let order = keyset.order.into_iter().map(|key| Ok(OrderKey {
        column: column_of(key.column)?, descending: required(key.descending, "an order key's direction")?,
    })).collect::<Result<_>>()?;
    let side = known(words::side_said(required(keyset.side, "a keyset's side")?), "A tx outcome record names no keyset side")?;
    Ok(Filter::Keyset { order, key: Keyset(values_of(keyset.key)?), side })
}

fn decode_place_set_union(set: proto::filter::PlaceSetUnion) -> Result<Filter> {
    let selectors = set.selectors.into_iter().map(decode_union_selector).collect::<Result<Vec<_>>>()?;
    Ok(Filter::PlaceSetUnion {
        union: PlaceSetUnion::new(selectors).ok_or_else(|| invalid("An empty place-set union"))?,
        residual: residual_of(set.residual)?,
    })
}

fn decode_cleared(cleared: proto::filter::Cleared) -> Result<Filter> {
    let reader = Clearance::read(&required(cleared.reader, "a cleared selection's reader")?)
        .ok_or_else(|| invalid("A cleared selection's reader is no label"))?;
    let except = set_of(listed(cleared.except_count, cleared.except, "a cleared selection's other places")?, "a cleared selection's other places")?;
    let residual = residual_of(cleared.residual)?.ok_or_else(|| invalid("A cleared selection has a residual filter"))?;
    Ok(Filter::Cleared { reader, except, residual })
}

fn decode_compound_filter(kind: proto::filter::Kind) -> Result<Filter> {
    use proto::filter::Kind;
    let filters = |list: Vec<proto::Filter>| list.into_iter().map(filter_of).collect::<Result<Vec<_>>>();
    Ok(match kind {
        Kind::And(and) => Filter::And(filters(and.filters)?),
        Kind::Or(or) => Filter::Or(filters(or.filters)?),
        Kind::Not(negated) => Filter::Not(Box::new(filter_of(unboxed::<proto::Filter>(negated))?)),
        Kind::PlaceSet(set) => {
            let mut set = unboxed::<proto::filter::PlaceSet>(set);
            let residual = residual_of(set.residual.take())?;
            Filter::PlaceSet { membership: indexed_membership_of(set)?, residual }
        }
        Kind::PlaceSetUnion(set) => decode_place_set_union(unboxed::<proto::filter::PlaceSetUnion>(set))?,
        Kind::Cleared(cleared) => decode_cleared(unboxed::<proto::filter::Cleared>(cleared))?,
        _ => return Err(invalid("a filter's kind")),
    })
}

fn filter_of(filter: proto::Filter) -> Result<Filter> {
    use proto::filter::Kind;
    Ok(match required(filter.kind, "a filter's kind")? {
        Kind::Compare(compare) => Filter::Compare {
            column: column_of(compare.column)?, op: compare_of(compare.op)?, value: value_of(compare.value)?,
        },
        Kind::In(within) => Filter::In { column: column_of(within.column)?, values: values_of(within.values)? },
        Kind::Prefix(prefix) => Filter::Prefix { column: column_of(prefix.column)?, prefix: value_of(prefix.prefix)? },
        Kind::IsNull(on) => Filter::IsNull(column_of(Some(on))?),
        Kind::Contains(contains) => Filter::Contains { column: column_of(contains.column)?, value: value_of(contains.value)? },
        Kind::Keyset(keyset) => decode_keyset_filter(keyset)?,
        other => decode_compound_filter(other)?,
    })
}

fn valid_select(valid: ValidSelect) -> proto::ValidSelect { words::valid_select(valid, valid_time) }

fn valid_select_of(valid: proto::ValidSelect) -> Result<ValidSelect> {
    words::valid_select_said(required(valid.kind, "a valid selection's kind")?, |time: proto::TypedValidTime| valid_time_of(Some(time)))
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

fn instant_of(instant: proto::Instant) -> Result<Instant> {
    Ok(words::instant_said(required(instant.kind, "an instant's kind")?))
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
        overflow: Some(overflow(add.overflow)),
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
        overflow: known(words::overflow_said(required(add.overflow, "an add's overflow")?), "A tx outcome record names no overflow")?,
        expires,
        units_on_create: set_of(add.units_on_create, "a counter's creation units")?,
        bound_debits: bound_debits_of(add.bound_debits)?,
        bindings: binding_refs_of(add.bindings)?,
    })
}

fn row_deadline_edit_of(edit: proto::RowDeadlineEdit) -> Result<RowDeadlineEdit> { row_deadline_edit_said(edit).map_err(invalid) }

pub(super) fn stage_lease(owner: &[u8], expires_at_micros: i64) -> proto::TypedStageLease {
    proto::TypedStageLease { owner: Some(owner.to_vec()), expires_at_micros: Some(expires_at_micros) }
}

pub(super) fn stage_lease_of(lease: Option<proto::TypedStageLease>) -> Result<StageLease> {
    let lease = required(lease, "a stage lease")?;
    let owner = required(lease.owner, "a stage owner")?;
    if !typed_step::stage_owner_len_valid(owner.len(), StageLease::MAX_OWNER_BYTES) {
        return Err(invalid("A stage owner exceeds the lease owner limit"));
    }
    Ok(StageLease { owner, expires_at_micros: required(lease.expires_at_micros, "a stage lease's expiry")? })
}

fn encode_wakeup_enroll(interest: &rtdb_typed::submit::wakeup_lane::WakeupInterest) -> proto::reaction_edit::Edit {
    use proto::reaction_edit::{Edit, Enroll, EnrollKeyed, KeyHashRange, Places, enroll::Members, enroll_keyed::By};
    use rtdb_typed::changes::KeySelector;
    use rtdb_value::place::Selector;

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

fn wakeup(edit: &rtdb_typed::submit::wakeup_lane::WakeupMutation) -> proto::ReactionEdit {
    use proto::reaction_edit::{Advance, Edit, Repartition, Withdraw, withdraw::Owed};
    use rtdb_typed::submit::wakeup_lane::{OwedWork, WakeupMutation};

    let edit = match edit {
        WakeupMutation::Enroll(interest) => encode_wakeup_enroll(interest),
        WakeupMutation::Withdraw { id, owed } => Edit::Withdraw(Withdraw {
            id: Some(id.as_bytes().to_vec()),
            owed: Some(match owed { OwedWork::Refuse => Owed::Refuse, OwedWork::GiveUp => Owed::GiveUp } as i32),
        }),
        WakeupMutation::Advance { interest, place, event, through, lost } => Edit::Advance(Advance {
            id: Some(interest.as_bytes().to_vec()), place: Some(place.clone()),
            event_id: Some(event.as_bytes().to_vec()), through: Some(through.0), lost: lost.map(lost_history),
        }),
        WakeupMutation::Repartition { id, expected_generation, lane_count } => Edit::Repartition(Repartition {
            id: Some(id.as_bytes().to_vec()), expected_generation: Some(expected_generation.0), lane_count: Some(lane_count.get()),
        }),
        WakeupMutation::Lane(edit) => Edit::Lane(wakeup_lane(edit)),
    };
    proto::ReactionEdit { edit: Some(edit) }
}

fn wakeup_uuid_of(bytes: Option<Vec<u8>>) -> Result<uuid::Uuid> {
    Ok(uuid::Uuid::from_bytes(array(required(bytes, "wakeup id")?, "wakeup id")?))
}

fn wakeup_members_of(members: Option<proto::reaction_edit::enroll::Members>) -> Result<Option<rtdb_value::place::Selector>> {
    use proto::reaction_edit::enroll::Members;
    use rtdb_value::place::Selector;
    match required(members, "a wakeup's members")? {
        Members::Places(places) => Ok(Some(Selector::Places(set_of(places.place, "wakeup member places")?))),
        Members::Family(family) => Ok(Some(Selector::Family(family))),
        Members::EveryPlace(_) => Ok(None),
    }
}

fn wakeup_hash_range_of(range: proto::reaction_edit::KeyHashRange) -> Result<rtdb_domain::cell::KeyHashRange> {
    rtdb_domain::cell::KeyHashRange::new(required(range.start, "hash range start")?, required(range.end, "hash range end")?)
        .ok_or_else(|| invalid("Invalid wakeup hash range"))
}

fn wakeup_enroll_keyed_of(enroll: proto::reaction_edit::EnrollKeyed) -> Result<rtdb_typed::submit::wakeup_lane::WakeupMutation> {
    use proto::reaction_edit::{Enroll, enroll_keyed::By};
    use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::wakeup_lane::{WakeupInterest, WakeupMutation}};

    let Enroll { id: interest, table, members: places, range: ordered } = required(enroll.enrollment, "a keyed wakeup enrollment")?;
    if ordered.is_some() { return Err(invalid("A keyed enrollment cannot include an ordinary wakeup range")); }
    let key = match required(enroll.by, "a wakeup key selector")? {
        By::RowId(_) => KeySelector::RowId,
        By::DeclaredColumn(column) => KeySelector::DeclaredColumn(column),
    };
    Ok(WakeupMutation::Enroll(WakeupInterest::new_keyed(
        wakeup_uuid_of(interest)?, table_name_of(table)?, wakeup_members_of(places)?,
        key, LaneCount::try_from(required(enroll.lane_count, "a keyed wakeup lane count")?)?,
    )?))
}

fn wakeup_withdraw_of(withdraw: proto::reaction_edit::Withdraw) -> Result<rtdb_typed::submit::wakeup_lane::WakeupMutation> {
    use proto::reaction_edit::withdraw::Owed;
    use rtdb_typed::submit::wakeup_lane::{OwedWork, WakeupMutation};

    let owed = match Owed::try_from(required(withdraw.owed, "what happens to work still owed")?) {
        Ok(Owed::Refuse) => OwedWork::Refuse,
        Ok(Owed::GiveUp) => OwedWork::GiveUp,
        _ => return Err(invalid("A withdrawal states what happens to work still owed")),
    };
    Ok(WakeupMutation::Withdraw { id: wakeup_uuid_of(withdraw.id)?, owed })
}

fn wakeup_of(wire: proto::ReactionEdit) -> Result<rtdb_typed::submit::wakeup_lane::WakeupMutation> {
    use proto::reaction_edit::Edit;
    use rtdb_typed::{changes::lanes::LaneCount, submit::wakeup_lane::{WakeupInterest, WakeupMutation}};
    use rtdb_value::coord::Version;

    let edit = match required(wire.edit, "a wakeup edit")? {
        Edit::Enroll(enroll) => WakeupMutation::Enroll(WakeupInterest::new(
            wakeup_uuid_of(enroll.id)?, table_name_of(enroll.table)?,
            wakeup_members_of(enroll.members)?, enroll.range.map(wakeup_hash_range_of).transpose()?,
        )?),
        Edit::EnrollKeyed(enroll) => wakeup_enroll_keyed_of(enroll)?,
        Edit::Withdraw(withdraw) => wakeup_withdraw_of(withdraw)?,
        Edit::Advance(advance) => WakeupMutation::Advance {
            interest: wakeup_uuid_of(advance.id)?, place: required(advance.place, "a wakeup member place")?,
            event: wakeup_uuid_of(advance.event_id)?, through: Version(required(advance.through, "a wakeup cursor position")?),
            lost: advance.lost.map(lost_history_of).transpose()?,
        },
        Edit::Repartition(repartition) => WakeupMutation::Repartition {
            id: wakeup_uuid_of(repartition.id)?,
            expected_generation: Version(required(repartition.expected_generation, "the expected layout generation")?),
            lane_count: LaneCount::try_from(required(repartition.lane_count, "a keyed wakeup lane count")?)?,
        },
        Edit::Lane(lane) => WakeupMutation::Lane(wakeup_lane_of(lane)?),
    };
    edit.check()?;
    Ok(edit)
}

fn lost_history(lost: rtdb_typed::changes::LostHistory) -> proto::reaction_edit::LostHistory {
    proto::reaction_edit::LostHistory { through: Some(lost.through.0), reason: Some(words::loss(lost.reason)) }
}

fn lost_history_of(wire: proto::reaction_edit::LostHistory) -> Result<rtdb_typed::changes::LostHistory> {
    Ok(rtdb_typed::changes::LostHistory {
        through: Version(required(wire.through, "the last version given up")?),
        reason: known(words::loss_said(required(wire.reason, "the reason of a loss")?), "A loss names a known reason")?,
    })
}

fn wakeup_lane(edit: &rtdb_typed::submit::wakeup_lane::WakeupLaneMutation) -> proto::reaction_edit::Lane {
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
    Lane { reaction: Some(edit.wakeup.as_bytes().to_vec()), place: Some(edit.place.clone()), edit: Some(encoded) }
}

fn wakeup_lane_of(wire: proto::reaction_edit::Lane) -> Result<rtdb_typed::submit::wakeup_lane::WakeupLaneMutation> {
    use proto::reaction_edit::lane::{Cursor, Edit, Guard};
    use rtdb_typed::{changes::{WriterChangeCursor, lanes::{LaneCommit, LaneGuard}}, submit::wakeup_lane::WakeupLaneMutation};
    use rtdb_value::coord::Version;

    let id = |bytes| Ok::<_, rtdb_value::error::Anomaly>(uuid::Uuid::from_bytes(array(required(bytes, "wakeup id")?, "wakeup id")?));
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
    Ok(WakeupLaneMutation { wakeup: id(wire.reaction)?, place: required(wire.place, "lane member place")?, commit })
}

#[cfg(test)]
#[test]
fn canonical_lane_edits_keep_the_guard_firing_and_receipt() {
    use rtdb_typed::{
        changes::{LossReason, LostHistory, WriterChangeCursor, lanes::{LaneCommit, LaneGuard}},
        submit::wakeup_lane::{WakeupLaneMutation, WakeupMutation},
    };
    use rtdb_value::coord::Version;

    let lane = LaneGuard { start: 17, layout_generation: Version(1), revised_at: Version(2) };
    let firing = uuid::Uuid::from_u128(3);
    let through = WriterChangeCursor::event(Version(4), [5; 32]);
    for commit in [LaneCommit::Advance { lane, firing, through, lost: None },
        LaneCommit::Advance { lane, firing, through, lost: Some(LostHistory { through: Version(2), reason: LossReason::BelowFloor }) },
        LaneCommit::Advance { lane, firing, through, lost: Some(LostHistory { through: Version(2), reason: LossReason::Inherited }) },
        LaneCommit::CheckFiring { lane, firing, through }] {
        let edit = WakeupMutation::Lane(WakeupLaneMutation {
            wakeup: uuid::Uuid::from_u128(1), place: b"queue".to_vec(), commit,
        });
        assert_eq!(wakeup_of(wakeup(&edit)).unwrap(), edit);
    }
}

fn valid_global_key(key: Vec<u8>) -> Result<Vec<u8>> {
    if !typed_step::global_key_len_valid(key.len(), rtdb_typed::model::MAX_KEY_BYTES) {
        return Err(invalid("A named global needs a nonempty bounded key"));
    }
    Ok(key)
}

fn encode_erase_units(erase: &EraseUnits) -> proto::EraseUnits {
    use proto::legal_hold::At;
    proto::EraseUnits {
        units: set(&erase.units),
        permit: Some(erase.permit.to_vec()),
        spared: Some(match reach(erase.hold.as_ref()) {
            Reach::Everything => Spared::NoHold(proto::Empty {}),
            Reach::To(hold) => Spared::Hold(proto::LegalHold {
                id: Some(hold.id.clone()),
                at: Some(match &hold.at { HoldAt::Place(place) => At::Place(place.clone()), HoldAt::Source => At::SourcePlace(proto::Empty {}) }),
                on: hold.on.iter().map(|(unit, held)| proto::legal_hold::On { unit: Some(unit.clone()), stands: Some(*held == HeldUnit::Stands) }).collect(),
                rows: hold.rows.iter().map(|(named, id)| proto::legal_hold::Row { table: Some(table(named)), id: Some(id.clone()) }).collect(),
            }),
        }),
        requested_at: erase.requested_at.map(|at| at.0),
    }
}

fn encode_schema_mutation(mutation: &Mutation) -> Option<proto::mutation::Kind> {
    use proto::mutation::{DropTable, Kind};
    Some(match mutation {
        Mutation::Define(def) => Kind::Define(table_def(def, None)),
        Mutation::DefineGoverned { def, visibility } => Kind::Define(table_def(def, Some(visibility))),
        Mutation::DefineWithCoverage { def, visibility, uncovered_fields } => Kind::Define(proto::TypedTableDef {
            uncovered_fields: uncovered_fields.iter().cloned().collect(), ..table_def(def, visibility.as_ref())
        }),
        Mutation::PrepareIndex { def, lease } => Kind::PrepareIndex(proto::mutation::PrepareIndex {
            def: Some(table_def(def, None)), lease: Some(stage_lease(&lease.owner, lease.expires_at_micros)),
        }),
        Mutation::ExpireIndexStage(expiry) => Kind::ExpireIndexStage(proto::mutation::ExpireIndexStage {
            table: Some(table(&expiry.table)), name: Some(expiry.name.clone()),
            expires_at_micros: Some(expiry.expires_at_micros), stamp: Some(expiry.stamp.to_vec()),
        }),
        Mutation::DropTable { table: dropped, permit } => Kind::DropTable(DropTable {
            table: Some(table(dropped)), permit: Some(permit.to_vec()),
        }),
        _ => return None,
    })
}

fn encode_row_mutation(mutation: &Mutation) -> Option<proto::mutation::Kind> {
    use proto::mutation::{Delete, Kind, Put, Retract};
    Some(match mutation {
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
        _ => return None,
    })
}

fn encode_control_mutation(mutation: &Mutation) -> Option<proto::mutation::Kind> {
    use proto::mutation::Kind;
    Some(match mutation {
        Mutation::SetGlobal { key, value_digest } => Kind::SetGlobal(proto::SetGlobal { key: Some(key.clone()), value_digest: Some(value_digest.to_vec()) }),
        Mutation::Fence(operation) => Kind::Fence(rtdb_fold_persisted::history::encode_fence_operation(operation)),
        Mutation::Erase(erase) => Kind::Erase(encode_erase_units(erase)),
        Mutation::RowDeadline(edit) => Kind::RowDeadline(row_deadline_edit(edit)),
        Mutation::Wakeup(edit) => Kind::Reaction(wakeup(edit)),
        Mutation::RequireUnique(condition) => Kind::RequireUnique(unique(condition)),
        Mutation::Observe(observation) => Kind::Observe(guard(observation)),
        _ => return None,
    })
}

fn encode_maintenance_mutation(mutation: &Mutation) -> Option<proto::mutation::Kind> {
    use proto::mutation::Kind;
    Some(match mutation {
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
        Mutation::AddOwnerCounter(add) => Kind::AddOwnerCounter(rtdb_fold_persisted::history::encode_owner_counter_add(add)),
        Mutation::SettleOwnerCounter(settlement) => Kind::SettleOwnerCounter(
            rtdb_fold_persisted::history::encode_owner_counter_settlement(settlement)),
        Mutation::InstantSeries(edit) => Kind::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::encode_edit(edit)),
        _ => return None,
    })
}

pub(crate) fn mutation(mutation: &Mutation) -> proto::Mutation {
    let kind = encode_schema_mutation(mutation)
        .or_else(|| encode_row_mutation(mutation))
        .or_else(|| encode_control_mutation(mutation))
        .or_else(|| encode_maintenance_mutation(mutation));
    let bound_debits = match mutation {
        Mutation::Put { row, .. } | Mutation::PutBound { row, .. } => bound_debits(&row.bound_debits),
        _ => Vec::new(),
    };
    proto::Mutation { kind, bound_debits }
}

fn decode_define_mutation(mut def: proto::TypedTableDef) -> Result<Mutation> {
    let visibility = visibility_of(&def)?;
    let uncovered_fields = uncovered_fields(std::mem::take(&mut def.uncovered_fields))?;
    let def = table_def_of(Some(def))?;
    Ok(match typed_step::define_mutation_kind(uncovered_fields.is_empty(), visibility.is_some()) {
        DefineMutationKind::WithCoverage => Mutation::DefineWithCoverage { def, visibility, uncovered_fields },
        DefineMutationKind::Governed => Mutation::DefineGoverned { def, visibility: required(visibility, "a visibility column")? },
        DefineMutationKind::Plain => Mutation::Define(def),
    })
}

fn decode_prepare_index_mutation(stage: proto::mutation::PrepareIndex) -> Result<Mutation> {
    let definition = required(stage.def, "a stage's target definition")?;
    if !typed_step::prepare_index_coverage_valid(visibility_of(&definition)?.is_some(), definition.uncovered_fields.is_empty()) {
        return Err(invalid("A stage retains the table's visibility and coverage"));
    }
    Ok(Mutation::PrepareIndex { def: table_def_of(Some(definition))?, lease: stage_lease_of(stage.lease)? })
}

fn decode_retention_hold(hold: proto::LegalHold) -> Result<Hold> {
    use proto::legal_hold::At;
    let at = match required(hold.at, "a retention hold's placement")? {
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
    Ok(Hold { id: required(hold.id, "a retention hold's id")?, at, on: on.into_iter().collect(), rows: rows.into_iter().collect() })
}

fn decode_erase_mutation(erase: proto::EraseUnits) -> Result<Mutation> {
    let hold = limit_of("the hold of an erase", kept_fields::erase_hold(&erase))
        .map_err(|refused| invalid(refused.to_string()))?.cloned().map(decode_retention_hold).transpose()?;
    Ok(Mutation::Erase(EraseUnits {
        hold,
        units: set_of(erase.units, "an erase's units")?,
        permit: array(required(erase.permit, "an erase's permit")?, "erase permit")?,
        requested_at: erase.requested_at.map(Timestamp),
    }))
}

fn decode_retract_mutation(retract: proto::mutation::Retract) -> Result<Mutation> {
    let Ends { from, to } = kept_fields::retract(&retract);
    let limit = |field, told| limit_of(field, told).map_err(|refused| invalid(refused.to_string()));
    Ok(Mutation::Retract {
        table: table_name_of(retract.table)?, place: required(retract.place, "a retract's place")?,
        id: required(retract.id, "a retract's id")?, from: limit("a retract's start", from)?,
        to: limit("a retract's end", to)?, units: removal_units(retract.units)?,
    })
}

fn decode_row_mutation(kind: proto::mutation::Kind, debits: rtdb_typed::submit::BoundDebits) -> Result<Mutation> {
    use proto::mutation::Kind;
    Ok(match kind {
        Kind::Put(put) => Mutation::Put { table: table_name_of(put.table)?, row: PutRow { bound_debits: debits, ..put_row_of(put.row)? } },
        Kind::PutBound(bound) => {
            let carrier = required(bound.carrier, "a bound put's carrier")?;
            Mutation::PutBound { table: table_name_of(carrier.table)?, row: PutRow { bound_debits: debits, ..put_row_of(carrier.row)? }, bindings: binding_refs_of(bound.bindings)? }
        }
        Kind::Delete(delete) => Mutation::Delete {
            table: table_name_of(delete.table)?, place: required(delete.place, "a delete's place")?,
            id: required(delete.id, "a delete's id")?, units: removal_units(delete.units)?,
        },
        Kind::Retract(retract) => decode_retract_mutation(retract)?,
        Kind::Delta(d) => {
            let DeltaFields { delta, min_bound, max_bound } = kept_fields::delta(&d);
            Mutation::Delta(rtdb_typed::submit::FieldDelta {
                table: table_name_of(d.table)?, place: required(d.place, "delta place")?, id: required(d.id, "delta id")?,
                column: required(d.column, "delta column")?, delta: required(delta, "delta amount")?, min_bound, max_bound,
            })
        }
        Kind::Add(add) => Mutation::Add(bounded_add_of(add)?),
        other => decode_control_mutation(other)?,
    })
}

fn decode_control_mutation(kind: proto::mutation::Kind) -> Result<Mutation> {
    use proto::mutation::Kind;
    Ok(match kind {
        Kind::SetGlobal(wire) => Mutation::SetGlobal {
            key: valid_global_key(required(wire.key, "a named global key")?)?,
            value_digest: array(required(wire.value_digest, "a named global value digest")?, "global value digest")?,
        },
        Kind::Fence(operation) => Mutation::Fence(rtdb_fold_persisted::history::decode_fence_operation(operation)?),
        Kind::Erase(erase) => decode_erase_mutation(erase)?,
        Kind::RowDeadline(edit) => Mutation::RowDeadline(row_deadline_edit_of(edit)?),
        Kind::Reaction(edit) => Mutation::Wakeup(wakeup_of(edit)?),
        Kind::RequireUnique(condition) => Mutation::RequireUnique(unique_of(condition)?),
        Kind::Observe(observation) => Mutation::Observe(guard_of(observation)?),
        other => decode_maintenance_mutation(other)?,
    })
}

fn decode_maintenance_mutation(kind: proto::mutation::Kind) -> Result<Mutation> {
    use proto::mutation::Kind;
    Ok(match kind {
        Kind::AddOwnerCounter(add) => Mutation::AddOwnerCounter(rtdb_fold_persisted::history::decode_owner_counter_add(add)?),
        Kind::SettleOwnerCounter(settlement) => Mutation::SettleOwnerCounter(rtdb_fold_persisted::history::decode_owner_counter_settlement(settlement)?),
        Kind::ReclaimBounds(page) => Mutation::ReclaimBounds(page.rows.into_iter().map(|row| {
            Ok(rtdb_typed::submit::LedgerRow { table: table_name_of(row.table)?, key: required(row.key, "a bound row's key")? })
        }).collect::<Result<_>>()?),
        Kind::SeedBound(page) => Mutation::SeedBound(rtdb_typed::submit::BoundSeedPage {
            table: table_name_of(page.table)?, index: required(page.index, "a seeded bound's index")?,
            generation: required(page.generation, "a seeded bound's generation")?, basis: required(page.basis, "a seeding page's basis")?,
            after: page.after, through: page.through, keys: page.keys,
        }),
        Kind::SweepExpired(sweep) => Mutation::SweepExpired(sweep.entries.into_iter().map(|entry| Ok(rtdb_typed::submit::ExpiryEntry {
            table: table_name_of(entry.table)?, key: required(entry.key, "an expiry's key")?,
            expires: required(entry.expires, "an expiry's instant")?,
        })).collect::<Result<_>>()?),
        Kind::InstantSeries(edit) => Mutation::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::decode_edit(edit)?),
        _ => return Err(invalid("a mutation's kind")),
    })
}

pub(crate) fn mutation_of(mutation: proto::Mutation) -> Result<Mutation> {
    use proto::mutation::Kind;
    let kind = required(mutation.kind, "a mutation's kind")?;
    if !typed_step::outer_bound_debits_allowed(mutation.bound_debits.is_empty(), matches!(&kind, Kind::Put(_) | Kind::PutBound(_))) {
        return Err(invalid("Outer bound debits require a put"));
    }
    let debits = bound_debits_of(mutation.bound_debits)?;
    Ok(match kind {
        Kind::Define(def) => decode_define_mutation(def)?,
        Kind::PrepareIndex(stage) => decode_prepare_index_mutation(stage)?,
        Kind::ExpireIndexStage(expiry) => Mutation::ExpireIndexStage(rtdb_typed::model::IndexStageExpiry {
            table: table_name_of(expiry.table)?, name: required(expiry.name, "an expiring stage's name")?,
            expires_at_micros: required(expiry.expires_at_micros, "a stage expiry's time")?,
            stamp: required(expiry.stamp, "an expiring stage's stamp")?.try_into().map_err(|_| invalid("A stage stamp has 32 bytes"))?,
        }),
        Kind::DropTable(drop) => Mutation::DropTable {
            table: table_name_of(drop.table)?, permit: array(required(drop.permit, "a drop's permit")?, "drop permit")?,
        },
        other => decode_row_mutation(other, debits)?,
    })
}


pub(crate) fn history_window_of(window: proto::HistoryWindow) -> Result<HistoryWindow> {
    words::window_said(required(window.kind, "a history window's kind")?, |sides: proto::history_window::Between| -> Result<HistoryWindow> {
        let not_before = Timestamp(required(sides.not_before, "a history window's start")?);
        let before = Timestamp(required(sides.before, "a history window's end")?);
        known(HistoryWindow::between(not_before, before), "A history window requires not_before < before")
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
    if typed_step::scoped_unique_is_awaiting(condition.held_log.is_some(), condition.held_through.is_some(), tuples.is_empty()) {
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
    if !typed_step::has_request_premises(submit.guards.is_empty(), submit.alternative.is_some()) { return None; }
    Some(proto::RequestPremises {
        guards: submit.guards.iter().map(guard).collect(),
        condition: submit.alternative.as_ref().map(|alternative| {
            let mut condition = condition(&alternative.condition);
            if let Wire::Adds(group) = &mut condition { group.adds.clear(); }
            proto::Alternative { condition: Some(condition), on_false: Vec::new() }
        }),
    })
}

pub(crate) fn branch_of(branch: Option<i32>) -> Result<Branch> {
    known(words::branch_said(required(branch, "an applied branch")?), "A tx outcome record names no branch")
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

pub(crate) fn row_deadline_of(edited: proto::RowDeadlineEdited) -> Result<RowDeadlineEdited> { row_deadline_said(edited).map_err(invalid) }

pub(crate) fn row_deadline_cancelled_of(cancelled: proto::RowDeadlineCancelled) -> Result<RowDeadlineCancelled> {
    row_deadline_cancelled_said(cancelled).map_err(invalid)
}

pub(crate) fn cancelled_deadline_of(cancelled: proto::CancelledDeadline) -> Result<rtdb_typed::submit::CancelledDeadline> {
    let armed = cancelled_schedule_said(cancelled.armed).map_err(invalid)?;
    if !typed_step::cancelled_deadline_valid(armed.event_id.is_nil(), rtdb_history::row_deadline::valid_time(armed.at_micros)) {
        return Err(invalid("A cancelled deadline's schedule is invalid"));
    }
    Ok(rtdb_typed::submit::CancelledDeadline { address: address_said(cancelled.address).map_err(invalid)?, armed })
}

/// The columns of a row, each under its own name.
fn columns_of(columns: Vec<proto::typed_value::Field>) -> Result<BTreeMap<String, Value>> { columns_said(columns).map_err(invalid) }

pub(crate) fn row(row: &Row) -> proto::TypedRow {
    proto::TypedRow {
        id: Some(row.id.clone()),
        place: Some(row.place.clone()),
        units_count: Some(row.units.len() as u64),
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
        units: set_of(listed(row.units_count, row.units, "a row's units")?, "a row's units")?,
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
            let unique_staged = staged.iter().map(|stage| &stage.index.name).collect::<BTreeSet<_>>().len();
            if !typed_step::staged_indexes_unique(unique_staged, staged.len()) {
                return Err(invalid("A tx outcome record stages one index twice"));
            }
            let bounds = each_once(evolves.bounds, |bound| Ok((
                required(bound.index, "a bound's index")?, required(bound.position, "a bound's generation")?,
            )), BTreeMap::len, "the bounds")?;
            Lineage::Evolves { added, adds, staged, bounds }
        }
    })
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
    let place_matches = rtdb_value::index_key::split_ordered_place(&ordered_group).is_some_and(|(name, _)| name == place);
    if !typed_step::kept_group_valid(place_matches, group.sums_i128.len(), rtdb_typed::model::MAX_COLUMNS) {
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

fn decode_expired_event(
    event: proto::folded_expiry::Event, place: &[u8], prior_key: Option<&[u8]>,
) -> Result<ExpiredEvent> {
    let key = required(event.key, "an expired event's key")?;
    let (place_matches, id_len) = rtdb_value::place::split_key(&key).map_or((false, 0), |(name, id)| (name == place, id.len()));
    let strictly_ascending = prior_key.is_none_or(|prior| prior < key.as_slice());
    if !typed_step::folded_expiry_key_valid(place_matches, id_len, rtdb_typed::model::MAX_KEY_BYTES, strictly_ascending) {
        return Err(invalid("An expiry fold's keys must be distinct, ordered and at its place"));
    }
    let source = version_at_of(required(event.version, "an expired event's version")?)?;
    let version = rtdb_index::projection::VersionId {
        iid: array(required(event.iid, "an expired event's iid")?, "iid")?,
        system_from: source.system_from.0, version: source.version, ordinal: source.ordinal,
    };
    let group = event.group.map(|group| kept_group_of(group, place)).transpose()?;
    Ok(ExpiredEvent { key, version, deadline: required(event.deadline_micros, "an expired event's deadline")?, group })
}

pub(crate) fn folded_expiry_of(fold: proto::FoldedExpiry) -> Result<(TableName, Vec<u8>, [u8; 32], BTreeSet<ExpiredEvent>)> {
    let place = required(fold.place, "an expiry fold's place")?;
    if !typed_step::folded_expiry_header_valid(place.len(), rtdb_typed::model::MAX_KEY_BYTES, fold.events.is_empty()) {
        return Err(invalid("An expiry fold needs a place and at least one event"));
    }
    let mut events = BTreeSet::<ExpiredEvent>::new();
    for event in fold.events {
        let decoded = decode_expired_event(event, &place, events.last().map(|prior| prior.key.as_slice()))?;
        events.insert(decoded);
    }
    Ok((table_name_of(fold.table)?, place, array(required(fold.projection, "an expiry fold's projection")?, "projection")?, events))
}

fn encode_delete_write(written: &TableName, key: &[u8], valid: DeleteValidTime, units: &BTreeSet<Vec<u8>>) -> proto::write::Delete {
    proto::write::Delete {
        units_count: Some(units.len() as u64), units: set(units), table: Some(table(written)), key: Some(key.to_vec()),
        valid: Some(match valid {
            DeleteValidTime::Interval(valid) => Valid::ValidInterval(valid_time(valid)),
            DeleteValidTime::All => Valid::All(proto::Empty {}),
            DeleteValidTime::FromCommit => Valid::FromCommit(proto::Empty {}),
        }),
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_erase_write(
    written: &TableName, key: &[u8], permit: &[u8; 32], units: &BTreeSet<Vec<u8>>,
    versions: &[VersionAt], ends_visible: bool, expiries: &BTreeSet<i64>, spans: &BTreeSet<[u8; 32]>,
) -> proto::write::Erase {
    proto::write::Erase {
        table: Some(table(written)), key: Some(key.to_vec()), permit: Some(permit.to_vec()),
        units: set(units), versions: versions.iter().map(version_at).collect(), ends_visible: Some(ends_visible),
        expiries: expiries.iter().copied().collect(), units_count: Some(units.len() as u64),
        versions_count: Some(versions.len() as u64), expiries_count: Some(expiries.len() as u64),
        spans: spans.iter().map(|span| span.to_vec()).collect(), spans_count: Some(spans.len() as u64),
    }
}

fn encode_meta_write(write: &Write) -> Option<proto::write::Kind> {
    use proto::write::{EndExpiries, Kind};
    Some(match write {
        Write::InstantSeries(edit) => Kind::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::encode_edit(edit)),
        Write::SetGlobal { key, value_digest } => Kind::SetGlobal(proto::SetGlobal { key: Some(key.clone()), value_digest: Some(value_digest.to_vec()) }),
        Write::EndExpiries { table: ended, key, expiries } => Kind::EndExpiries(EndExpiries {
            table: Some(table(ended)), key: Some(key.clone()), expiries: expiries.iter().copied().collect(),
        }),
        Write::FoldExpired { table, place, projection, events } => Kind::FoldedExpiry(folded_expiry(table, place, projection, events)),
        _ => return None,
    })
}

/// `write` as a submit frame carries it.
pub(crate) fn write(write: &Write) -> proto::Write {
    use proto::write::{Define, Kind, Put};
    let kind = match write {
        Write::Define { def, lineage: stands, visibility, uncovered_fields } => Some(Kind::Define(Define {
            def: Some(proto::TypedTableDef { uncovered_fields: uncovered_fields.iter().cloned().collect(), ..table_def(def, visibility.as_ref()) }),
            lineage: Some(lineage(stands)),
        })),
        Write::Drop(dropped) => Some(Kind::Drop(table(dropped))),
        Write::Put { table: written, row: version } => Some(Kind::Put(Put { table: Some(table(written)), row: Some(row(version)) })),
        Write::Delete { table: written, key, valid, units } => Some(Kind::Delete(encode_delete_write(written, key, *valid, units))),
        Write::Erase { table: written, key, permit, units, versions, ends_visible, expiries, spans } =>
            Some(Kind::Erase(encode_erase_write(written, key, permit, units, versions, *ends_visible, expiries, spans))),
        other => encode_meta_write(other),
    };
    proto::Write { kind }
}

/// The units a removal carries: none, or a canonical set.
fn removal_units(units: Vec<Vec<u8>>) -> Result<BTreeSet<Vec<u8>>> {
    set_of(units, "a removal's units")
}

/// The ends that a write names travel ascending and distinct.
fn ends_of(ends: Vec<i64>) -> Result<BTreeSet<i64>> {
    if !ends.is_sorted_by(|left, right| left < right) { return Err(invalid("A write's ended expiries are ascending and distinct")); }
    Ok(ends.into_iter().collect())
}

/// The digests of the spans that an erase names travel ascending and distinct.
fn spans_of(spans: Vec<Vec<u8>>) -> Result<BTreeSet<[u8; 32]>> {
    let spans = spans.into_iter().map(|span| array(span, "span digest")).collect::<Result<Vec<[u8; 32]>>>()?;
    if !spans.is_sorted_by(|left, right| left < right) { return Err(invalid("An erase's spans are ascending and distinct")); }
    Ok(spans.into_iter().collect())
}

fn decode_define_write(define: proto::write::Define) -> Result<Write> {
    let mut def = required(define.def, "a typed table definition")?;
    let visibility = visibility_of(&def)?;
    let uncovered_fields = uncovered_fields(std::mem::take(&mut def.uncovered_fields))?;
    let def = table_def_of(Some(def))?;
    def.validate().map_err(invalid)?;
    Ok(Write::Define { def, lineage: lineage_of(define.lineage)?, visibility, uncovered_fields })
}

fn decode_delete_write(delete: proto::write::Delete) -> Result<Write> {
    let valid = match required(delete.valid, "the valid time that a delete ends")? {
        Valid::All(_) => DeleteValidTime::All,
        Valid::FromCommit(_) => DeleteValidTime::FromCommit,
        Valid::ValidInterval(wire) => {
            let valid = valid_time_of(Some(wire))?;
            let to = match valid.to { Some(to) => to, None => i64::MAX };
            if !typed_step::retract_interval_nonempty(valid.from, to) { return Err(invalid("A retract interval must be nonempty")); }
            DeleteValidTime::Interval(valid)
        }
    };
    Ok(Write::Delete {
        table: table_name_of(delete.table)?, key: required(delete.key, "a delete's key")?,
        units: removal_units(listed(delete.units_count, delete.units, "a delete's units")?)?, valid,
    })
}

fn decode_erase_write(erase: proto::write::Erase) -> Result<Write> {
    Ok(Write::Erase {
        table: table_name_of(erase.table)?, key: required(erase.key, "an erase's key")?,
        permit: array(required(erase.permit, "an erase's permit")?, "erase permit")?,
        units: set_of(listed(erase.units_count, erase.units, "an erase's units")?, "an erase's units")?,
        versions: listed(erase.versions_count, erase.versions, "an erase's versions")?.into_iter().map(version_at_of).collect::<Result<_>>()?,
        ends_visible: required(erase.ends_visible, "an erase's visibility flag")?,
        expiries: ends_of(listed(erase.expiries_count, erase.expiries, "an erase's expiries")?)?,
        spans: spans_of(listed(erase.spans_count, erase.spans, "an erase's spans")?)?,
    })
}

fn decode_end_expiries_write(ended: proto::write::EndExpiries) -> Result<Write> {
    if !typed_step::end_expiries_nonempty(ended.expiries.len()) {
        return Err(invalid("A sweep's end of expiry entries names at least one"));
    }
    Ok(Write::EndExpiries {
        table: table_name_of(ended.table)?, key: required(ended.key, "an ended expiry's key")?, expiries: ends_of(ended.expiries)?,
    })
}

fn decode_meta_write(kind: proto::write::Kind) -> Result<Write> {
    use proto::write::Kind;
    Ok(match kind {
        Kind::InstantSeries(edit) => Write::InstantSeries(rtdb_fold_persisted::persisted::timeseries_store::decode_edit(edit)?),
        Kind::SetGlobal(change) => Write::SetGlobal {
            key: valid_global_key(required(change.key, "a named global key")?)?,
            value_digest: array(required(change.value_digest, "a named global value digest")?, "global value digest")?,
        },
        Kind::EndExpiries(ended) => decode_end_expiries_write(ended)?,
        Kind::FoldedExpiry(fold) => {
            let (table, place, projection, events) = folded_expiry_of(fold)?;
            Write::FoldExpired { table, place, projection, events }
        }
        _ => return Err(invalid("a write's kind")),
    })
}

pub(crate) fn write_of(write: proto::Write) -> Result<Write> {
    use proto::write::Kind;
    Ok(match required(write.kind, "a write's kind")? {
        Kind::Define(define) => decode_define_write(define)?,
        Kind::Drop(dropped) => Write::Drop(table_name_of(Some(dropped))?),
        Kind::Put(put) => Write::Put { table: table_name_of(put.table)?, row: row_of(put.row)? },
        Kind::Delete(delete) => decode_delete_write(delete)?,
        Kind::Erase(erase) => decode_erase_write(erase)?,
        other => decode_meta_write(other)?,
    })
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use rtdb_index::total::Overflow;
    use bytes::Bytes;
    use rtdb_typed::{filter::KeysetSide, model::{F32, FieldType}, submit::{Key, RowDeadlineAddress}};

    use super::*;

    #[test]
    fn a_number_that_no_word_has_is_refused() {
        for code in [0, 7, -1, i32::MAX] {
            assert!(compare_of(Some(code)).is_err() && branch_of(Some(code)).is_err());
            let lost = proto::reaction_edit::LostHistory { through: Some(1), reason: Some(code) };
            assert!(lost_history_of(lost).is_err());
        }
    }

    #[test]
    fn a_retired_bound_movement_cannot_decode_as_a_mutation() {
        let encoded = [0x5a, 2, 0x0a, 0];
        let wire = proto::Mutation::decode(encoded.as_slice()).unwrap();
        assert_eq!(mutation_of(wire).unwrap_err().code, crate::errors::INVALID_FAMILY_RECORD);
    }

    #[test]
    fn a_cleared_selection_keeps_its_reader_and_the_places_it_leaves_out_in_the_outcome() {
        let selected = Filter::Cleared {
            reader: Clearance::read(br#"["org",["team:a","team:b"]]"#).unwrap(), except: [b"[]".to_vec(), br#"["org"]"#.to_vec()].into(),
            residual: Box::new(Filter::Compare { column: Column::Field("_span".into()), op: Compare::Eq, value: Value::Binary(b"holder".to_vec()) }),
        };
        let encoded = filter(&selected);
        assert_eq!(filter_of(encoded.clone()).unwrap(), selected);
        let Some(proto::filter::Kind::Cleared(cleared)) = encoded.kind else { unreachable!() };
        let cleared = unboxed::<proto::filter::Cleared>(cleared);
        for lost in [
            proto::filter::Cleared { reader: None, ..cleared.clone() },
            proto::filter::Cleared { reader: Some(b"no label".to_vec()), ..cleared.clone() },
            proto::filter::Cleared { except: vec![b"[]".to_vec()], ..cleared.clone() },
            proto::filter::Cleared { residual: None, ..cleared.clone() },
        ] {
            assert!(decode_cleared(lost).is_err());
        }
    }

    #[test]
    fn an_erase_keeps_the_spans_that_go_and_refuses_a_lost_one() {
        let erase = Write::Erase {
            table: TableName::new("app", "grants").unwrap(), key: b"k".to_vec(), permit: [1; 32], units: BTreeSet::new(), versions: Vec::new(),
            ends_visible: false, expiries: BTreeSet::new(), spans: [[1; 32], [2; 32]].into(),
        };
        let encoded = write(&erase);
        assert_eq!(write_of(encoded.clone()).unwrap(), erase);
        let Some(proto::write::Kind::Erase(wire)) = encoded.kind else { unreachable!() };
        let without = |spans: Vec<Vec<u8>>, spans_count| decode_erase_write(proto::write::Erase { spans, spans_count, ..wire.clone() });
        assert!(without(vec![vec![1; 32]], Some(2)).is_err() && without(Vec::new(), None).is_err());
        assert!(without(vec![vec![2; 32], vec![1; 32]], Some(2)).is_err() && without(vec![vec![1; 31]], Some(1)).is_err());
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
            rewind_exempt: false,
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
                Mutation::DefineGoverned { def, visibility: ScopeTagColumn { column: "_place".into() } },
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
                let silent = proto::Mutation { bound_debits: Vec::new(), kind: Some(proto::mutation::Kind::PutBound(silent)) };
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
    fn frozen_wakeup_withdrawal_bytes_require_an_interest_id_and_a_word_on_owed_work() {
        let interest = uuid::Uuid::from_bytes([7; 16]);
        let input = Mutation::Wakeup(rtdb_typed::submit::wakeup_lane::WakeupMutation::Withdraw {
            id: interest, owed: rtdb_typed::submit::wakeup_lane::OwedWork::GiveUp,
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
    fn wakeup_mutations_round_trip_in_the_canonical_request() {
        use rtdb_domain::cell::KeyHashRange;
        use rtdb_typed::{changes::{KeySelector, lanes::LaneCount}, submit::wakeup_lane::{OwedWork, WakeupInterest, WakeupMutation}};
        use rtdb_value::{coord::Version, place::Selector};
        let id = uuid::Uuid::from_u128(73);
        let edits = [
            WakeupMutation::Enroll(WakeupInterest::new(id, TableName::new("app", "jobs").unwrap(),
                Some(Selector::Family(b"orders".to_vec())), KeyHashRange::new(1, 1 << 32)).unwrap()),
            WakeupMutation::Enroll(WakeupInterest::new_keyed(id, TableName::new("app", "jobs").unwrap(),
                Some(Selector::Family(b"orders".to_vec())), KeySelector::DeclaredColumn("tenant".into()),
                LaneCount::try_from(16).unwrap()).unwrap()),
            WakeupMutation::Repartition { id, expected_generation: Version(3), lane_count: LaneCount::ONE },
            WakeupMutation::Withdraw { id, owed: OwedWork::Refuse },
            WakeupMutation::Withdraw { id, owed: OwedWork::GiveUp },
            WakeupMutation::Advance { interest: id, place: b"one".to_vec(), event: uuid::Uuid::from_u128(2), through: Version(8),
                lost: Some(rtdb_typed::changes::LostHistory { through: Version(5), reason: rtdb_typed::changes::LossReason::Unsigned }) },
            WakeupMutation::Advance { interest: id, place: Vec::new(), event: uuid::Uuid::from_u128(2), through: Version(8),
                lost: Some(rtdb_typed::changes::LostHistory { through: Version(8), reason: rtdb_typed::changes::LossReason::Erased }) },
        ];
        for edit in edits {
            let input = Mutation::Wakeup(edit);
            assert_eq!(mutation_of(mutation(&input)).unwrap(), input);
        }
        let everywhere = Mutation::Wakeup(WakeupMutation::Enroll(
            WakeupInterest::new(id, TableName::new("app", "jobs").unwrap(), None, None).unwrap()));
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
    use rtdb_typed::model::retention_hold_definition;
    #[test]
    fn committed_mode_requires_a_known_tag_and_its_physical_schema() {
        use rtdb_typed::model::ValidMode;
        let mut def = retention_hold_definition();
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
        let mut def = retention_hold_definition();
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
        let lost = proto::TypedTableDef { rewind_exempt: None, ..table_def(&def, None) };
        assert!(table_def_of(Some(lost)).is_err(), "a lost word about restores does not give the rows to one");
        let exempt = TableDef { rewind_exempt: true, ..def.clone() };
        assert_eq!(table_def_of(Some(table_def(&exempt, None))).unwrap(), exempt);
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
        let mut def = retention_hold_definition();
        def.columns.push(ColumnDef {
            name: "amount".into(), ty: ColumnType::Decimal { precision: 38, scale: 4 }, nullable: false,
            backfill: Some(Value::Decimal { scale: 4, unscaled: -10i128.pow(37) }),
        });
        def.indexes.push(IndexDef {
            name: "total".into(),
            kind: IndexKind::Total { group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false, overflow: rtdb_index::total::Overflow::Clamp, on_expire: Default::default(), bound: None, },
        });
        let bytes = table_def(&def, None).encode_to_vec();
        let decoded = table_def_of(Some(proto::TypedTableDef::decode(bytes.as_slice()).unwrap())).unwrap();
        assert_eq!(decoded, def);
    }

}
