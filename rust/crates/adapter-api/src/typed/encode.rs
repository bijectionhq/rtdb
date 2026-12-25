use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_typed::{
    filter::{Column, Compare, Filter, IndexedMembership, KeysetSide, MembershipRegistry, MembershipSelector, OrderKey, PlaceSetSelector, Predicate, ValidSelect},
    interest::{ChangeProjection, Selection},
    query::{Measure, Nearness, Projection, Query, Shape, SpatialArea, Staged},
    submit::Guard,
};
use tonic::Status;

use crate::carried::{self, SelectorRow};
use super::{
    SealedSectionCursor, invalid, keyset_to_wire, proto, ranked_cursor_to_wire,
    supports_section_cursor, table_to_wire, value_to_wire, Value,
};

fn column_to_wire(column: &Column) -> proto::Column {
    use proto::column::Column as Wire;
    let empty = proto::Empty {};
    let column = match column {
        Column::Id => Wire::Id(empty),
        Column::Units => Wire::Units(empty),
        Column::ValidFrom => Wire::ValidFrom(empty),
        Column::ValidTo => Wire::ValidTo(empty),
        Column::Expires => Wire::Expires(empty),
        Column::Field(name) => Wire::Field(name.clone()),
    };
    proto::Column {
        column: Some(column),
    }
}

fn order_to_wire(order: &[OrderKey]) -> Vec<proto::OrderKey> {
    order
        .iter()
        .map(|key| proto::OrderKey {
            column: Some(column_to_wire(&key.column)),
            descending: Some(key.descending),
        })
        .collect()
}

pub fn filter_to_wire(filter: &Filter) -> proto::Filter {
    use proto::filter::{
        Compare as WireCompare, Contains, Filter as Wire, Filters, In, KeysetBound, Prefix,
    };
    let filters = |terms: &[Filter]| Filters {
        filters: terms.iter().map(filter_to_wire).collect(),
    };
    let filter = match filter {
        Filter::Compare { column, op, value } => Wire::Compare(WireCompare {
            column: Some(column_to_wire(column)),
            op: Some(match op {
                Compare::Eq => proto::CompareOp::Eq,
                Compare::Ne => proto::CompareOp::Ne,
                Compare::Lt => proto::CompareOp::Lt,
                Compare::Le => proto::CompareOp::Le,
                Compare::Gt => proto::CompareOp::Gt,
                Compare::Ge => proto::CompareOp::Ge,
            } as i32),
            value: Some(value_to_wire(value)),
        }),
        Filter::In { column, values } => Wire::In(In {
            column: Some(column_to_wire(column)),
            values: values.iter().map(value_to_wire).collect(),
        }),
        Filter::Prefix { column, prefix } => Wire::Prefix(Prefix {
            column: Some(column_to_wire(column)),
            prefix: Some(value_to_wire(prefix)),
        }),
        Filter::Contains { column, value } => Wire::Contains(Contains {
            column: Some(column_to_wire(column)),
            value: Some(value_to_wire(value)),
        }),
        Filter::IsNull(column) => Wire::IsNull(column_to_wire(column)),
        Filter::Keyset { order, key, side } => Wire::Keyset(KeysetBound {
            order: order_to_wire(order),
            key: Some(keyset_to_wire(key)),
            side: Some(match side {
                KeysetSide::After => proto::KeysetSide::After,
                KeysetSide::Through => proto::KeysetSide::Through,
            } as i32),
        }),
        Filter::And(terms) => Wire::And(filters(terms)),
        Filter::Or(terms) => Wire::Or(filters(terms)),
        Filter::Not(term) => Wire::Not(Box::new(filter_to_wire(term))),
        Filter::PlaceSet { membership, residual } => Wire::PlaceSet(place_set_to_wire(membership, residual.as_deref()).into()),
        Filter::PlaceSetUnion { union, residual } => Wire::PlaceSetUnion(proto::filter::PlaceSetUnion {
            selectors: union.selectors().map(|selector| match selector {
                PlaceSetSelector::Indexed { family, membership } => proto::filter::place_set_union::Selector {
                    family: Bytes::copy_from_slice(family),
                    membership: Some(place_set_to_wire(membership, None).into()),
                    exact_destination: None, interval_set: None,
                },
                PlaceSetSelector::IndexedIntervals { registry, intervals } => proto::filter::place_set_union::Selector {
                    family: Bytes::new(),
                    membership: Some(registry_to_wire(registry).into()),
                    exact_destination: None,
                    interval_set: Some(proto::filter::place_set_union::IntervalSet {
                        intervals: intervals.iter().map(|interval| proto::filter::place_set_union::Interval {
                            family: Bytes::copy_from_slice(&interval.family),
                            range: Some(membership_range_to_wire(interval.lower.as_deref(), interval.upper.as_deref())),
                        }).collect(),
                    }),
                },
                PlaceSetSelector::ExactDestination(place) => proto::filter::place_set_union::Selector {
                    family: Bytes::new(), membership: None, exact_destination: Some(Bytes::copy_from_slice(place)), interval_set: None,
                },
            }).collect(),
            residual: residual.as_deref().map(|operand| filter_to_wire(operand).into()),
        }.into()),
    };
    proto::Filter {
        filter: Some(filter),
    }
}

fn place_set_to_wire(membership: &IndexedMembership, residual: Option<&Filter>) -> proto::filter::PlaceSet {
    use proto::filter::place_set::OrderedSelector;

    let mut set = registry_to_wire(&membership.registry);
    set.residual = residual.map(|operand| filter_to_wire(operand).into());
    match &membership.selector {
        MembershipSelector::Group(group) => set.group = membership_tuple_to_wire(group).values,
        MembershipSelector::Prefix(prefix) => set.ordered_selector = Some(OrderedSelector::Prefix(membership_tuple_to_wire(prefix))),
        MembershipSelector::Range { lower, upper } => {
            set.ordered_selector = Some(OrderedSelector::Range(membership_range_to_wire(lower.as_deref(), upper.as_deref())));
        }
    }
    set
}

fn membership_tuple_to_wire(values: &[Value]) -> proto::filter::place_set::Tuple {
    proto::filter::place_set::Tuple { values: values.iter().map(value_to_wire).collect() }
}

fn membership_range_to_wire(lower: Option<&[Value]>, upper: Option<&[Value]>) -> proto::filter::place_set::OrderedRange {
    proto::filter::place_set::OrderedRange {
        lower: lower.map(membership_tuple_to_wire),
        upper: upper.map(membership_tuple_to_wire),
    }
}

fn registry_to_wire(registry: &MembershipRegistry) -> proto::filter::PlaceSet {
    proto::filter::PlaceSet {
        table: Some(table_to_wire(&registry.table)),
        index: registry.index.clone(),
        place: Bytes::copy_from_slice(&registry.place),
        group: Vec::new(),
        residual: None,
        valid: registry.valid.map(valid_select_to_wire),
        ordered_selector: None,
        member_column: registry.member_column.clone(),
    }
}

pub(super) fn keys_to_wire(keys: &BTreeSet<Vec<u8>>) -> Vec<Bytes> {
    keys.iter().map(|key| Bytes::copy_from_slice(key)).collect()
}

fn valid_select_to_wire(valid: ValidSelect) -> proto::ValidSelect {
    use proto::valid_select::{Range, Select};
    let select = match valid {
        ValidSelect::All => Select::All(proto::Empty {}),
        ValidSelect::At(at) => Select::AtMicros(at),
        ValidSelect::Present(at) => Select::PresentMicros(at),
        ValidSelect::Overlaps(range) => Select::Overlaps(Range {
            from_micros: Some(range.from),
            to_micros: range.to,
        }),
    };
    proto::ValidSelect { select: Some(select) }
}

pub fn predicate_to_wire(predicate: &Predicate) -> proto::Predicate {
    carried::guarded_message(
        table_to_wire(&predicate.table),
        SelectorRow { places: keys_to_wire(&predicate.places), families: keys_to_wire(&predicate.families) },
        valid_select_to_wire(predicate.valid),
        predicate.filter.as_ref().map(filter_to_wire),
    )
}

pub fn selection_to_wire(selection: &Selection) -> proto::Selection {
    carried::selected_message(
        table_to_wire(&selection.table),
        SelectorRow { places: keys_to_wire(&selection.places), families: keys_to_wire(&selection.families) },
        selection.filter.as_ref().map(filter_to_wire),
        selection.projection == ChangeProjection::Ids,
        match &selection.projection {
            ChangeProjection::Columns(names) => Some(proto::ChangeColumns { names: names.iter().cloned().collect() }),
            ChangeProjection::Full | ChangeProjection::Ids => None,
        },
    )
}

pub fn guard_to_wire(guard: &Guard) -> Result<proto::Guard, tonic::Status> {
    use proto::guard::Guard as Wire;
    let answer_recipe = match guard {
        Guard::Answer { recipe, .. } => Bytes::copy_from_slice(recipe),
        _ => Bytes::new(),
    };
    let guard = match guard {
        Guard::Absent { predicate } => Wire::Absent(predicate_to_wire(predicate)),
        Guard::Unchanged { predicate, since } => Wire::Unchanged(proto::Unchanged {
            predicate: Some(predicate_to_wire(predicate)),
            since: *since,
        }),
        Guard::Witnessed { sealed } => Wire::Witnessed(Bytes::copy_from_slice(sealed)),
        Guard::Answer { sealed, .. } => Wire::Answer(Bytes::copy_from_slice(sealed)),
        Guard::Global { .. } => return Err(super::invalid("a global expectation belongs directly on Submit")),
    };
    Ok(proto::Guard { guard: Some(guard), answer_recipe })
}

fn projection_to_wire(project: &Projection) -> proto::Projection {
    use proto::projection::{Columns, Projection as Wire};
    let projection = match project {
        Projection::All => Wire::All(proto::Empty {}),
        Projection::Columns(columns) => Wire::Columns(Columns {
            names: columns.iter().cloned().collect(),
        }),
        Projection::Expiry => Wire::Expiry(proto::Empty {}),
    };
    proto::Projection {
        projection: Some(projection),
    }
}

fn nearness_to_wire(near: Nearness) -> proto::query::vector::Nearness {
    use proto::query::vector::Nearness as Wire;
    match near {
        Nearness::Exact => Wire::Exact(proto::Empty {}),
        Nearness::Approximate { recall } => Wire::Recall(recall.0),
    }
}

pub(crate) fn join_cursor_to_wire(cursor: &rtdb_typed::query::JoinCursor) -> proto::query::JoinCursor {
    proto::query::JoinCursor {
        cut: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(&cursor.cut.database_id()),
            position: Some(cursor.cut.position()),
            time_micros: None,
        }),
        generation: Bytes::copy_from_slice(&cursor.generation),
        left: cursor.left.as_ref().map(ranked_cursor_to_wire),
        skip: Some(cursor.skip),
        right: cursor.right.as_ref().map(ranked_cursor_to_wire),
    }
}

fn staged_to_wire(staged: &Staged) -> Result<Option<proto::query::Staged>, Status> {
    if staged.is_empty() {
        return Ok(None);
    }
    if !staged.instant_series.is_empty() {
        if staged.changes().next().is_some() {
            return Err(Status::invalid_argument("series edits cannot be mixed with row replacements"));
        }
        return Ok(Some(proto::query::Staged {
            instant_series: staged.instant_series.iter().map(super::instant_edit_to_wire).collect(),
            ..Default::default()
        }));
    }
    let arrow_ipc = super::wire_ipc::encode_staged(staged)?;
    Ok(Some(proto::query::Staged {
        additions: Vec::new(),
        retractions: Vec::new(),
        instant_series: Vec::new(),
        arrow_ipc,
    }))
}

#[cfg(test)]
pub(super) fn typed_row_to_wire(row: &rtdb_typed::model::Row) -> proto::query::staged::Row {
    proto::query::staged::Row {
        key: Some(proto::query::staged::Key {
            id: Bytes::copy_from_slice(&row.id),
            place: Bytes::copy_from_slice(&row.place),
        }),
        units: keys_to_wire(&row.units),
        valid_from_micros: Some(row.valid.from),
        valid_to_micros: row.valid.to,
        expires_micros: row.expires,
        columns: row.columns.iter().map(|(name, value)| proto::typed_value::Field {
            name: name.clone(),
            value: Some(value_to_wire(value)),
        }).collect(),
    }
}

/// Encode a typed query with a previously sealed section continuation when the read is resumed.
pub fn query_to_wire(
    query: &Query,
    section_after: Option<&SealedSectionCursor>,
) -> Result<proto::Query, Status> {
    use proto::{measure::Measure as WireMeasure, query as q};
    if let Some(after) = &query.section_after {
        if section_after.is_none_or(|sealed| sealed.cut() != after.cut) {
            return Err(invalid(
                "a typed section continuation requires its authenticated position",
            ));
        }
    }
    if section_after.is_some() && !supports_section_cursor(&query.shape) {
        return Err(invalid(
            "the section cursor must accompany a section-paged query",
        ));
    }
    let projected = |project: &Projection| Some(projection_to_wire(project));
    let shape = match &query.shape {
        Shape::Describe => {
            if !query.predicate.every_place() || query.predicate.filter.is_some()
                || query.predicate.valid != ValidSelect::All || !query.staged.is_empty() || query.section_after.is_some()
            {
                return Err(invalid("Describe selects only a table"));
            }
            return Ok(super::describe_to_wire(&query.predicate.table));
        }
        Shape::Rows {
            project,
            order,
            limit,
            after,
        } => q::Shape::Rows(q::Rows {
            project: projected(project),
            order: order_to_wire(order),
            limit: *limit,
            after: after.as_ref().map(keyset_to_wire),
        }),
        Shape::UnitRows { project, limit, after } => q::Shape::UnitRows(q::UnitRows {
            project: projected(project),
            limit: *limit,
            after: after.as_ref().map(keyset_to_wire),
        }),
        Shape::InstantSeries { ids, prefix, limit, after } => q::Shape::InstantSeries(q::InstantSeries {
            ids: ids.iter().cloned().map(Into::into).collect(),
            prefix: prefix.clone().map(Into::into),
            limit: *limit,
            after: after.as_ref().map(keyset_to_wire),
        }),
        Shape::PrimaryRows {
            project,
            limit,
            after,
            include_system_from,
        } => q::Shape::PrimaryRows(q::PrimaryRows {
            project: projected(project),
            limit: *limit,
            after: after.as_ref().map(keyset_to_wire),
            include_system_from: *include_system_from,
        }),
        Shape::StrictScan { cells, project, limit } => q::Shape::StrictScan(q::StrictScan {
            cells: Some(proto::CellWindow { start: Some(cells.start), end: cells.end }),
            project: projected(project),
            limit: *limit,
        }),
        Shape::Count => q::Shape::Count(proto::Empty {}),
        Shape::CompleteCount => q::Shape::CompleteCount(proto::Empty {}),
        Shape::LiveMin { index, column } => q::Shape::LiveMin(q::LiveMin { index: index.clone(), column: column.clone() }),
        Shape::EmptyRange { index, after, lower, upper } => q::Shape::EmptyRange(q::EmptyRange {
            index: index.clone(), after: Some(after.0), lower: Bytes::copy_from_slice(lower), upper: Bytes::copy_from_slice(upper),
        }),
        Shape::FirstExpiry { after, through } => q::Shape::FirstExpiry(q::FirstExpiry {
            after_micros: Some(*after), through_micros: *through,
        }),
        Shape::CountContributors(request) => q::Shape::CountContributors(q::CountContributors {
            handle: Bytes::copy_from_slice(&request.handle), answer_recipe: Bytes::copy_from_slice(&request.answer_recipe),
            columns: request.columns.iter().cloned().collect(),
            after: request.after.as_ref().map(super::answer::contributor_position_to_wire),
        }),
        Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures } => {
            let aggregate = q::Aggregate {
                group_by: group_by.clone(),
                measures: measures.iter().map(|measure| proto::Measure {
                    measure: Some(match measure {
                        Measure::Count => WireMeasure::Count(proto::Empty {}),
                        Measure::Sum(column) => WireMeasure::Sum(column.clone()),
                        Measure::Min(column) => WireMeasure::Min(column.clone()),
                        Measure::Max(column) => WireMeasure::Max(column.clone()),
                    }),
                }).collect(),
            };
            if matches!(query.shape, Shape::CompleteGroups { .. }) {
                q::Shape::CompleteGroups(aggregate)
            } else {
                q::Shape::Aggregate(aggregate)
            }
        }
        Shape::Total { index, group, frame } => q::Shape::Total(q::Total {
            index: index.clone(),
            group: group.iter().map(value_to_wire).collect(),
            frame: frame.map(|frame| q::total::Frame {
                live_at_micros: Some(frame.live_at.0),
                moving_valid_time: Some(frame.moving_valid_time),
            }),
        }),
        Shape::Text {
            index,
            query,
            project,
            limit,
            after,
        } => q::Shape::Text(q::Text {
            index: index.clone(),
            query: query.clone(),
            project: projected(project),
            limit: *limit,
            after: after.as_ref().map(ranked_cursor_to_wire),
        }),
        Shape::Vector {
            index,
            vector,
            near,
            project,
            limit,
            after,
            within,
        } => q::Shape::Vector(q::Vector {
            index: index.clone(),
            vector: vector.iter().map(|value| value.0).collect(),
            project: projected(project),
            limit: *limit,
            nearness: near.map(nearness_to_wire),
            after: after.as_ref().map(ranked_cursor_to_wire),
            within: within.map(|within| within.0),
        }),
        Shape::Spatial {
            index,
            area,
            project,
            limit,
            after,
        } => q::Shape::Spatial(q::Spatial {
            index: index.clone(),
            area: Some(match area {
                SpatialArea::Within {
                    west,
                    south,
                    east,
                    north,
                } => q::spatial::Area::Within(q::Within {
                    west: Some(west.0),
                    south: Some(south.0),
                    east: Some(east.0),
                    north: Some(north.0),
                }),
                SpatialArea::Near { lon, lat, radius_m } => q::spatial::Area::Near(q::Near {
                    lon: Some(lon.0),
                    lat: Some(lat.0),
                    radius_m: Some(radius_m.0),
                }),
                SpatialArea::Intersects { wkb, distance_m } => q::spatial::Area::Intersects(q::Intersects {
                    wkb: Bytes::copy_from_slice(wkb),
                    distance_m: distance_m.map(|distance| distance.0),
                }),
                SpatialArea::Knn { lon, lat } => q::spatial::Area::Knn(q::Knn {
                    lon: Some(lon.0),
                    lat: Some(lat.0),
                }),
            }),
            project: projected(project),
            limit: *limit,
            after: after.as_ref().map(ranked_cursor_to_wire),
        }),
        Shape::Fuse { components, limit, after } => {
            use q::fuse::{Component, component::Rank};
            use rtdb_typed::query::FuseRank;
            query.check_fuse().map_err(tonic::Status::invalid_argument)?;
            let components = components.iter().map(|component| {
                let p = predicate_to_wire(&component.predicate);
                let rank = match &component.rank {
                    FuseRank::Text { index, query } => Rank::Text(q::Text {
                        index: index.clone(), query: query.clone(), limit: 0, project: None, after: None,
                    }),
                    FuseRank::Vector { index, vector, near, within } => Rank::Vector(q::Vector {
                        index: index.clone(), vector: vector.iter().map(|value| value.0).collect(),
                        limit: 0, nearness: near.map(nearness_to_wire), project: None, after: None,
                        within: within.map(|within| within.0),
                    }),
                };
                Ok(Component { table: p.table, places: p.places, families: p.families, valid: p.valid, filter: p.filter,
                    project: projected(&component.project), rank: Some(rank), weight: Some(component.weight.0), staged: staged_to_wire(&component.staged)? })
            }).collect::<Result<Vec<_>, Status>>()?;
            q::Shape::Fuse(q::Fuse { components, limit: *limit,
                after: after.as_ref().map(ranked_cursor_to_wire) })
        }
        Shape::SpatialJoin { index, area, right, distance_m, project, limit, after } => {
            use q::spatial_join::{Area, Right};
            let area = match area {
                SpatialArea::Within { west, south, east, north } =>
                    Area::Within(q::Within { west: Some(west.0), south: Some(south.0), east: Some(east.0), north: Some(north.0) }),
                SpatialArea::Near { lon, lat, radius_m } =>
                    Area::Near(q::Near { lon: Some(lon.0), lat: Some(lat.0), radius_m: Some(radius_m.0) }),
                SpatialArea::Intersects { wkb, distance_m } => Area::Intersects(q::Intersects {
                    wkb: Bytes::copy_from_slice(wkb), distance_m: distance_m.map(|distance| distance.0),
                }),
                SpatialArea::Knn { lon, lat } => Area::Knn(q::Knn { lon: Some(lon.0), lat: Some(lat.0) }),
            };
            let p = predicate_to_wire(&right.predicate);
            q::Shape::SpatialJoin(q::SpatialJoin {
                index: index.clone(),
                area: Some(area),
                right: Some(Right {
                    table: p.table, places: p.places, filter: p.filter, families: p.families, valid: p.valid,
                    staged: staged_to_wire(&right.staged)?, index: right.index.clone(), project: projected(&right.project),
                }),
                distance_m: distance_m.map(|distance| distance.0),
                project: projected(project),
                limit: *limit,
                after: after.as_ref().map(join_cursor_to_wire),
            })
        }
        Shape::NearestJoin { left, origin, right, radius_m, per, after } => {
            use q::nearest_join::Left;
            let ranked = Query { predicate: query.predicate.clone(), shape: left.as_ref().clone(), staged: Default::default(), section_after: None };
            let left = match query_to_wire(&ranked, None)?.shape {
                Some(q::Shape::Text(text)) => Left::Text(text),
                Some(q::Shape::Vector(vector)) => Left::Vector(vector),
                Some(q::Shape::Spatial(spatial)) => Left::Spatial(spatial),
                _ => return Err(invalid("a correlated nearest read ranks its left facts by text, vector or spatial index")),
            };
            let p = predicate_to_wire(&right.predicate);
            q::Shape::NearestJoin(q::NearestJoin {
                left: Some(left),
                origin: origin.clone(),
                right: Some(q::spatial_join::Right {
                    table: p.table, places: p.places, filter: p.filter, families: p.families, valid: p.valid,
                    staged: staged_to_wire(&right.staged)?, index: right.index.clone(), project: projected(&right.project),
                }),
                radius_m: Some(radius_m.0),
                per: *per,
                after: after.as_ref().map(join_cursor_to_wire),
            })
        }
    };
    Ok(proto::Query {
        predicate: (!matches!(query.shape, Shape::Fuse { .. })).then(|| predicate_to_wire(&query.predicate)),
        shape: Some(shape),
        staged: staged_to_wire(&query.staged)?,
        section_after: section_after.map(SealedSectionCursor::to_wire),
    })
}
