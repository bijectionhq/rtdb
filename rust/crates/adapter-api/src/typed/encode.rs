use std::collections::BTreeSet;

use bytes::Bytes;
use prost::Message;
use rtdb_read::{
    filter::{Column, Filter, IndexedMembership, Keyset, KeysetSide, MembershipRegistry, MembershipSelector, OrderKey, KeySource, Predicate, ValidSelect},
    query::{FuseComponent, FuseRank, JoinLeft, JoinRight, Measure, Nearness, Projection, Query, Shape, SpatialArea, SpatialRelation, Staged},
};
use rtdb_changes::interest::{ChangeProjection, Selection};
use rtdb_submit::submit::Guard;
use rtdb_wire::status::Status;

use crate::carried::{self, SelectorRow};
use super::{
    SealedSectionCursor, invalid, keyset_to_wire, proto, ranked_cursor_to_wire,
    supports_section_cursor, table_to_wire, value_to_wire, Value,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod encode_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod shape_step;

use super::spatial_step::relation_tag_step;
use encode_step::{ChangeFields, ContinuationFault, JoinName, StagedForm, join_name_step};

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
    use proto::filter::{Filter as Wire, Filters};
    use shape_step::FilterForm;
    let filters = |terms: &[Filter]| Filters {
        filters: terms.iter().map(filter_to_wire).collect(),
    };
    let filter = match shape_step::filter_step(filter) {
        FilterForm::Column(column, test) => column_filter(column, test),
        FilterForm::Spatial(column, area) => Wire::Spatial(proto::filter::Spatial {
            column: column.clone(), area: Some(filter_area(area)),
        }),
        FilterForm::Keyset { order, key, side } => Wire::Keyset(keyset_bound_to_wire(order, key, side)),
        FilterForm::And(terms) => Wire::And(filters(terms)),
        FilterForm::Or(terms) => Wire::Or(filters(terms)),
        FilterForm::Not(term) => Wire::Not(Box::new(filter_to_wire(term))),
        FilterForm::KeyIn { union, residual } => Wire::KeyIn(proto::filter::KeyIn {
            sources: union.selectors().map(selector_to_wire).collect(),
            residual: residual.as_deref().map(|operand| filter_to_wire(operand).into()),
        }.into()),
    };
    proto::Filter { filter: Some(filter) }
}

fn column_filter(column: &Column, test: shape_step::ColumnTest<'_>) -> proto::filter::Filter {
    use proto::filter::{Compare as WireCompare, Contains, Filter as Wire, In, Prefix};
    use shape_step::ColumnTest;
    let column = column_to_wire(column);
    match test {
        ColumnTest::Compare(op, value) => Wire::Compare(WireCompare {
            column: Some(column), op: Some(op), value: Some(value_to_wire(value)),
        }),
        ColumnTest::In(values) => Wire::In(In {
            column: Some(column), values: values.iter().map(value_to_wire).collect(),
        }),
        ColumnTest::Prefix(prefix) => Wire::Prefix(Prefix {
            column: Some(column), prefix: Some(value_to_wire(prefix)),
        }),
        ColumnTest::Contains(value) => Wire::Contains(Contains {
            column: Some(column), value: Some(value_to_wire(value)),
        }),
        ColumnTest::IsNull => Wire::IsNull(column),
    }
}

fn filter_area(area: &SpatialArea) -> proto::filter::spatial::Area {
    use proto::filter::spatial::Area;
    match area {
        SpatialArea::Within { west, south, east, north } => Area::Within(proto::Within {
            west: Some(west.0), south: Some(south.0), east: Some(east.0), north: Some(north.0),
        }),
        SpatialArea::CoveredByBox { west, south, east, north } => Area::CoveredByBox(proto::Within {
            west: Some(west.0), south: Some(south.0), east: Some(east.0), north: Some(north.0),
        }),
        SpatialArea::Near { lon, lat, radius_m } => Area::Near(proto::Near {
            lon: Some(lon.0), lat: Some(lat.0), radius_m: Some(radius_m.0),
        }),
        SpatialArea::NearGeometry { wkb, radius_m } => Area::NearGeometry(proto::NearGeometry {
            wkb: Bytes::copy_from_slice(wkb), radius_m: radius_m.map(|radius| radius.0),
        }),
        SpatialArea::Intersects { wkb, relation, distance_m } => Area::Intersects(proto::Intersects {
            relation: Some(relation_tag_step(*relation)),
            wkb: Bytes::copy_from_slice(wkb), distance_m: distance_m.map(|distance| distance.0),
        }),
        SpatialArea::Knn { lon, lat } => Area::Knn(proto::Knn { lon: Some(lon.0), lat: Some(lat.0) }),
    }
}

const _: () = {
    assert!(proto::KeysetSide::After as i32 == 0);
    assert!(proto::KeysetSide::Through as i32 == 1);
};

fn keyset_bound_to_wire(order: &[OrderKey], key: &Keyset, side: KeysetSide) -> proto::filter::KeysetBound {
    let (key, side) = shape_step::wire_keyset_step(keyset_to_wire(key), side);
    proto::filter::KeysetBound { order: order_to_wire(order), key, side }
}

fn selector_to_wire(selector: &KeySource) -> proto::filter::key_in::Source {
    use proto::filter::key_in::{Interval, Ranges, Scan, Source, source::Input};
    let input = match selector {
        KeySource::Literal(value) => Input::Value(Bytes::copy_from_slice(value)),
        KeySource::Indexed { output_prefix, membership } => Input::Scan(Scan {
            query: Some(index_scan_to_wire(membership)),
            output_prefix: Bytes::copy_from_slice(output_prefix),
        }),
        KeySource::IndexedIntervals { registry, intervals } => Input::Ranges(Ranges {
            query: Some(registry_to_wire(registry)),
            intervals: intervals.iter().map(|interval| Interval {
                output_prefix: Bytes::copy_from_slice(&interval.output_prefix),
                range: Some(membership_range_to_wire(interval.lower.as_deref(), interval.upper.as_deref())),
            }).collect(),
        }),
    };
    Source { input: Some(input) }
}

fn index_scan_to_wire(membership: &IndexedMembership) -> proto::filter::IndexScan {
    use proto::filter::index_scan::OrderedSelector;

    let mut set = registry_to_wire(&membership.registry);
    match &membership.selector {
        MembershipSelector::Group(group) => set.group = membership_tuple_to_wire(group).values,
        MembershipSelector::Prefix(prefix) => set.ordered_selector = Some(OrderedSelector::Prefix(membership_tuple_to_wire(prefix))),
        MembershipSelector::Range { lower, upper } => {
            set.ordered_selector = Some(OrderedSelector::Range(membership_range_to_wire(lower.as_deref(), upper.as_deref())));
        }
    }
    set
}

fn membership_tuple_to_wire(values: &[Value]) -> proto::filter::index_scan::Tuple {
    proto::filter::index_scan::Tuple { values: values.iter().map(value_to_wire).collect() }
}

fn membership_range_to_wire(lower: Option<&[Value]>, upper: Option<&[Value]>) -> proto::filter::index_scan::OrderedRange {
    proto::filter::index_scan::OrderedRange {
        lower: lower.map(membership_tuple_to_wire),
        upper: upper.map(membership_tuple_to_wire),
    }
}

fn registry_to_wire(registry: &MembershipRegistry) -> proto::filter::IndexScan {
    proto::filter::IndexScan {
        table: Some(table_to_wire(&registry.table)),
        index: registry.index.clone(),
        partition_key: Bytes::copy_from_slice(&registry.partition_key),
        group: Vec::new(),
        valid: registry.valid.map(valid_select_to_wire),
        ordered_selector: None,
        project: registry.member_column.clone(),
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
        SelectorRow { partition_in: keys_to_wire(&predicate.partition_in), partition_prefixes: keys_to_wire(&predicate.partition_prefixes) },
        valid_select_to_wire(predicate.valid),
        predicate.filter.as_ref().map(filter_to_wire),
    )
}

pub fn selection_to_wire(selection: &Selection) -> proto::Selection {
    let (ids_only, columns) = encode_step::change_fields(match &selection.projection {
        ChangeProjection::Full => ChangeFields::Full,
        ChangeProjection::Ids => ChangeFields::Ids,
        ChangeProjection::Columns(names) => ChangeFields::Columns(names),
    });
    carried::selected_message(
        table_to_wire(&selection.table),
        SelectorRow { partition_in: keys_to_wire(&selection.partition_in), partition_prefixes: keys_to_wire(&selection.partition_prefixes) },
        selection.filter.as_ref().map(filter_to_wire),
        ids_only,
        columns.map(|names| proto::projection::Columns { names: names.iter().cloned().collect() }),
    )
}

pub fn guard_to_wire(guard: &Guard) -> Result<proto::Guard, rtdb_wire::status::Status> {
    use proto::guard::Guard as Wire;
    let guard = match guard {
        Guard::Absent { predicate } => Wire::Absent(predicate_to_wire(predicate)),
        Guard::Unchanged { predicate, since } => Wire::Unchanged(proto::Unchanged {
            predicate: Some(predicate_to_wire(predicate)), since: *since,
        }),
        Guard::Witnessed { sealed } => Wire::Witnessed(Bytes::copy_from_slice(sealed)),
        Guard::Query(rtdb_read::query_witness::QueryWitness { sealed, recipe }) => Wire::Query(proto::QueryWitness {
            token: Bytes::copy_from_slice(sealed), recipe: Bytes::copy_from_slice(recipe),
        }),
        Guard::Global { .. } => return Err(invalid("a guard on a typed global is judged only by the embedded library")),
    };
    Ok(proto::Guard { guard: Some(guard) })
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

pub(super) fn join_left_to_wire(left: &JoinLeft) -> proto::RankedCursor {
    match left {
        JoinLeft::Ranked(cursor) => ranked_cursor_to_wire(cursor),
        JoinLeft::Rows(key) => proto::RankedCursor {
            ranking: Bytes::from_static(super::JOIN_ROWS.as_bytes()),
            primary_key: keyset_to_wire(key).encode_to_vec().into(),
            ..Default::default()
        },
    }
}

pub(crate) fn join_cursor_to_wire(cursor: &rtdb_read::query::JoinCursor) -> proto::query::JoinCursor {
    proto::query::JoinCursor {
        cut: Some(proto::Cut {
            database_id: Bytes::copy_from_slice(&cursor.cut.database_id()),
            position: Some(cursor.cut.position()),
            time_micros: None,
        }),
        generation: Bytes::copy_from_slice(&cursor.generation),
        left: cursor.left.as_ref().map(join_left_to_wire),
        skip: Some(cursor.skip),
        right: cursor.right.as_ref().map(ranked_cursor_to_wire),
    }
}

fn staged_to_wire(staged: &Staged) -> Result<Option<proto::query::Staged>, Status> {
    let rows = staged.changes().next().map(|_| staged);
    match encode_step::staged_step(rows, &staged.instant_series) {
        StagedForm::Nothing => Ok(None),
        StagedForm::Mixed => Err(Status::invalid_argument("series edits cannot be mixed with row replacements")),
        StagedForm::Series(series) => Ok(Some(proto::query::Staged {
            instant_series: series.iter().map(super::instant_edit_to_wire).collect(),
            ..Default::default()
        })),
        StagedForm::Rows(rows) => Ok(Some(proto::query::Staged {
            arrow_ipc: super::wire_ipc::encode_staged(rows)?,
            ..Default::default()
        })),
    }
}

#[cfg(test)]
pub(super) fn typed_row_to_wire(row: &rtdb_schema::model::Row) -> proto::query::staged::Row {
    proto::query::staged::Row {
        primary_key: row.key().into(),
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

/// Return the authenticated cursor admitted for this query.
fn check_continuation<'a>(
    query: &Query, section_after: Option<&'a SealedSectionCursor>,
) -> Result<Option<&'a SealedSectionCursor>, Status> {
    let requested = query.section_after.as_ref().map(|after| (after.cut.database_id(), after.cut.position()));
    let authenticated = section_after.map(|sealed| ((sealed.cut().database_id(), sealed.cut().position()), sealed));
    encode_step::continuation_step(requested, authenticated, supports_section_cursor(&query.shape))
        .map_err(|fault| invalid(match fault {
            ContinuationFault::Unsealed => "a typed section continuation requires its authenticated position",
            ContinuationFault::Unpaged => "the section cursor must accompany a section-paged query",
        }))
}

fn describe_query(query: &Query) -> Result<proto::Query, Status> {
    shape_step::describe_step(
        &query.shape, &query.predicate, query.predicate.every_place(),
        !query.staged.is_empty(), query.section_after.is_some(),
    ).map(super::describe_to_wire).ok_or_else(|| invalid("Describe selects only a table"))
}

fn measure_to_wire(measure: &Measure) -> proto::Measure {
    use proto::measure::Measure as Wire;
    let measure = match measure {
        Measure::Count => Wire::Count(proto::Empty {}),
        Measure::Sum(column) => Wire::Sum(column.clone()),
        Measure::Min(column) => Wire::Min(column.clone()),
        Measure::Max(column) => Wire::Max(column.clone()),
    };
    proto::Measure { measure: Some(measure) }
}

fn aggregate_to_wire(group_by: &[String], measures: &[Measure]) -> proto::query::Aggregate {
    proto::query::Aggregate { group_by: group_by.to_vec(), measures: measures.iter().map(measure_to_wire).collect() }
}

fn spatial_relation_to_wire(relation: SpatialRelation, distance_m: Option<super::F64>) -> Result<i32, Status> {
    relation.check_distance(distance_m).map_err(invalid)?;
    Ok(relation_tag_step(relation))
}

fn area_to_wire(area: &SpatialArea) -> Result<proto::query::spatial::Area, Status> {
    use proto::query::spatial::Area;
    Ok(match area {
        SpatialArea::Within { west, south, east, north } =>
            Area::Within(proto::Within { west: Some(west.0), south: Some(south.0), east: Some(east.0), north: Some(north.0) }),
        SpatialArea::CoveredByBox { west, south, east, north } =>
            Area::CoveredByBox(proto::Within { west: Some(west.0), south: Some(south.0), east: Some(east.0), north: Some(north.0) }),
        SpatialArea::Near { lon, lat, radius_m } =>
            Area::Near(proto::Near { lon: Some(lon.0), lat: Some(lat.0), radius_m: Some(radius_m.0) }),
        SpatialArea::NearGeometry { wkb, radius_m } =>
            Area::NearGeometry(proto::NearGeometry { wkb: Bytes::copy_from_slice(wkb), radius_m: radius_m.map(|radius| radius.0) }),
        SpatialArea::Intersects { wkb, relation, distance_m } => Area::Intersects(proto::Intersects {
            relation: Some(spatial_relation_to_wire(*relation, *distance_m)?),
            wkb: Bytes::copy_from_slice(wkb), distance_m: distance_m.map(|distance| distance.0),
        }),
        SpatialArea::Knn { lon, lat } => Area::Knn(proto::Knn { lon: Some(lon.0), lat: Some(lat.0) }),
    })
}

/// The same area as the left side of a join states it.
fn join_area_to_wire(area: &SpatialArea) -> Result<proto::query::spatial_join::Area, Status> {
    use proto::query::{spatial::Area as Alone, spatial_join::Area};
    Ok(match area_to_wire(area)? {
        Alone::Within(within) => Area::Within(within),
        Alone::CoveredByBox(area) => Area::CoveredByBox(area),
        Alone::Near(near) => Area::Near(near),
        Alone::NearGeometry(near_geometry) => Area::NearGeometry(near_geometry),
        Alone::Intersects(intersects) => Area::Intersects(intersects),
        Alone::Knn(knn) => Area::Knn(knn),
    })
}

fn rank_to_wire(rank: &FuseRank) -> Result<proto::query::fuse::component::Rank, Status> {
    use proto::query::{self as q, fuse::component::Rank};
    Ok(match rank {
        FuseRank::Text { index, query } => Rank::Text(q::Text {
            index: index.clone(), query: query.clone(), limit: 0, project: None, after: None,
        }),
        FuseRank::Spatial { index, area } => Rank::Spatial(q::Spatial {
            index: index.clone(), area: Some(area_to_wire(area)?), limit: 0, project: None, after: None,
        }),
        FuseRank::Vector { index, vector, near, within } => Rank::Vector(q::Vector {
            index: index.clone(), vector: vector.iter().map(|value| value.0).collect(),
            limit: 0, nearness: near.map(nearness_to_wire), project: None, after: None,
            within: within.map(|within| within.0),
        }),
    })
}

fn component_to_wire(component: &FuseComponent) -> Result<proto::query::fuse::Component, Status> {
    let p = predicate_to_wire(&component.predicate);
    Ok(proto::query::fuse::Component {
        table: p.table, partition_in: p.partition_in, partition_prefixes: p.partition_prefixes, valid: p.valid, filter: p.filter,
        project: Some(projection_to_wire(&component.project)), rank: Some(rank_to_wire(&component.rank)?),
        weight: Some(component.weight.0), staged: staged_to_wire(&component.staged)?,
    })
}

fn join_right_to_wire(right: &JoinRight) -> Result<proto::query::spatial_join::Right, Status> {
    let p = predicate_to_wire(&right.predicate);
    Ok(proto::query::spatial_join::Right {
        table: p.table, partition_in: p.partition_in, filter: p.filter, partition_prefixes: p.partition_prefixes, valid: p.valid,
        staged: staged_to_wire(&right.staged)?, index: right.index.clone(), project: Some(projection_to_wire(&right.project)),
    })
}

/// Keep the row order distinct from text queries and reject nested compositions before encoding.
fn join_selection_to_wire(shape: &Shape) -> Result<proto::query::nearest_join::Left, Status> {
    use encode_step::JoinSelection;
    use proto::query::nearest_join::Left;
    match encode_step::join_selection_step(shape_step::join_source_step(shape), rtdb_read::query::JOIN_LEFT_ROWS, super::JOIN_ROWS.as_bytes()) {
        JoinSelection::Rows((project, order), limit) => Ok(Left::Text(proto::query::Text {
            index: super::JOIN_ROWS.into(),
            query: serde_json::to_string(order).map_err(|_| invalid("invalid join row order"))?,
            project: Some(projection_to_wire(project)), limit, after: None,
        })),
        JoinSelection::Rank(rank) => {
            rank.join_left_limit().map_err(Status::invalid_argument)?;
            let page = shape_step::rank_page_step(rank).ok_or_else(|| invalid("invalid join left ranking"))?;
            single_rank_to_wire(page)
        }
        JoinSelection::Reserved => Err(invalid("reserved join row tag")),
        JoinSelection::Unsupported => Err(invalid("a join left page requires ordered rows or a single ranking without a cursor")),
    }
}

fn single_rank_to_wire(page: shape_step::RankPage<'_>) -> Result<proto::query::nearest_join::Left, Status> {
    use proto::query::{self as q, nearest_join::Left};
    use shape_step::RankSource;
    let index = page.index.clone();
    let project = Some(projection_to_wire(page.project));
    let limit = page.limit;
    let after = page.after.as_ref().map(ranked_cursor_to_wire);
    Ok(match page.source {
        RankSource::Text(query) => Left::Text(q::Text { index, query: query.clone(), project, limit, after }),
        RankSource::Vector { probe, near, within } => Left::Vector(q::Vector {
            index, vector: probe.iter().map(|value| value.0).collect(), project, limit, after,
            nearness: near.map(nearness_to_wire), within: within.map(|distance| distance.0),
        }),
        RankSource::Spatial(area) => Left::Spatial(q::Spatial {
            index, area: Some(area_to_wire(area)?), project, limit, after,
        }),
    })
}

/// Encode a typed query with a previously sealed section continuation when the read is resumed.
pub fn query_to_wire(
    query: &Query,
    section_after: Option<&SealedSectionCursor>,
) -> Result<proto::Query, Status> {
    let section_after = check_continuation(query, section_after)?;
    if let Some(shape) = row_shape(&query.shape)
        .or_else(|| summary_shape(&query.shape))
        .or_else(|| aggregate_shape(&query.shape))
    {
        return data_query(query, shape, section_after);
    }
    if let Some(shape) = ranked_shape(query)? {
        return data_query(query, shape, section_after);
    }
    match join_shape(query)? {
        Some(shape) => data_query(query, shape, section_after),
        None => describe_query(query),
    }
}

fn row_shape(shape: &Shape) -> Option<proto::query::Shape> {
    use proto::query as q;
    use shape_step::RowSource;
    let (project, limit, source) = shape_step::row_page_step(shape)?;
    let project = Some(projection_to_wire(project));
    Some(match source {
        RowSource::Ordered(order, after) => q::Shape::Rows(q::Rows {
            project, order: order_to_wire(order), limit, after: after.as_ref().map(keyset_to_wire),
        }),
        RowSource::Unit(after) => q::Shape::UnitRows(q::UnitRows {
            project, limit, after: after.as_ref().map(keyset_to_wire),
        }),
        RowSource::Primary { after, include_system_from } => q::Shape::PrimaryRows(q::PrimaryRows {
            project, limit, after: after.as_ref().map(keyset_to_wire), include_system_from,
        }),
        RowSource::Strict { start, end } => q::Shape::StrictScan(q::StrictScan {
            cells: Some(proto::CellWindow { start: Some(start), end }), project, limit,
        }),
    })
}

fn summary_shape(shape: &Shape) -> Option<proto::query::Shape> {
    use proto::query as q;
    use shape_step::Summary;
    Some(match shape_step::summary_step(shape)? {
        Summary::Count => q::Shape::Count(proto::Empty {}),
        Summary::CompleteCount => q::Shape::CompleteCount(proto::Empty {}),
        Summary::Contributors { token, recipe, columns, after } => q::Shape::CountContributors(q::CountContributors {
            witness: Some(proto::QueryWitness {
                token: Bytes::copy_from_slice(token), recipe: Bytes::copy_from_slice(recipe),
            }),
            columns: columns.iter().cloned().collect(),
            after: after.as_ref().map(super::answer::contributor_position_to_wire),
        }),
    })
}

fn aggregate_shape(shape: &Shape) -> Option<proto::query::Shape> {
    use proto::query as q;
    Some(match shape {
        Shape::Aggregate { group_by, measures } => q::Shape::Aggregate(aggregate_to_wire(group_by, measures)),
        Shape::CompleteGroups { group_by, measures } => q::Shape::CompleteGroups(aggregate_to_wire(group_by, measures)),
        Shape::Total { index, group, frame } => q::Shape::Total(q::Total {
            index: index.clone(),
            group: group.iter().map(value_to_wire).collect(),
            frame: frame.map(|frame| {
                let (live_at_micros, moving_valid_time) = super::total_frame::fields(frame.live_at.0, frame.moving_valid_time);
                q::total::Frame { live_at_micros, moving_valid_time }
            }),
        }),
        Shape::InstantSeries { ids, prefix, limit, after, direction, reduction } => q::Shape::InstantSeries(q::InstantSeries {
            reduction: reduction.as_ref().map(super::series::encode),
            direction: shape_step::series_direction_step(direction),
            ids: ids.iter().cloned().map(Into::into).collect(),
            prefix: prefix.clone().map(Into::into),
            limit: *limit,
            after: after.as_ref().map(keyset_to_wire),
        }),
        _ => return None,
    })
}

fn ranked_shape(query: &Query) -> Result<Option<proto::query::Shape>, Status> {
    use proto::query::{self as q, nearest_join::Left};
    Ok(Some(match &query.shape {
        Shape::Fuse { components, limit, after } => {
            query.check_fuse().map_err(rtdb_wire::status::Status::invalid_argument)?;
            q::Shape::Fuse(q::Fuse {
                components: components.iter().map(component_to_wire).collect::<Result<_, _>>()?,
                limit: *limit, after: after.as_ref().map(ranked_cursor_to_wire),
            })
        }
        shape => {
            let Some(page) = shape_step::rank_page_step(shape) else { return Ok(None) };
            match single_rank_to_wire(page)? {
                Left::Text(text) => q::Shape::Text(text),
                Left::Vector(vector) => q::Shape::Vector(vector),
                Left::Spatial(spatial) => q::Shape::Spatial(spatial),
            }
        }
    }))
}

fn join_shape(query: &Query) -> Result<Option<proto::query::Shape>, Status> {
    use proto::query as q;
    let projected = |project: &Projection| Some(projection_to_wire(project));
    Ok(Some(match &query.shape {
        Shape::SpatialJoin { index, area, right, relation, distance_m, project, limit, after } => q::Shape::SpatialJoin(q::SpatialJoin {
            relation: Some(spatial_relation_to_wire(*relation, *distance_m)?),
            index: index.clone(),
            area: Some(join_area_to_wire(area)?),
            right: Some(join_right_to_wire(right)?),
            distance_m: distance_m.map(|distance| distance.0),
            project: projected(project),
            limit: *limit,
            after: after.as_ref().map(join_cursor_to_wire),
        }),
        Shape::CorrelatedSpatialJoin { left, origin, right, relation, distance_m, limit, after } => {
            let origin = join_name_step(origin, JoinName::SpatialOrigin)
                .ok_or_else(|| invalid("missing correlated spatial origin"))?;
            let code = spatial_relation_to_wire(*relation, *distance_m)?;
            correlated_join_to_wire(
                left, format!("{}{code}:{origin}", super::JOIN_REGION), right,
                *distance_m, *limit, after.as_ref(),
            )?
        }
        Shape::NearestJoin { left, origin, right, radius_m, per, after } => {
            let origin = join_name_step(origin, JoinName::NearestOrigin(super::JOIN_REGION.as_bytes()))
                .ok_or_else(|| invalid("reserved correlated spatial origin"))?;
            correlated_join_to_wire(left, origin.to_owned(), right, *radius_m, *per, after.as_ref())?
        }
        _ => return Ok(None),
    }))
}

fn correlated_join_to_wire(
    left: &Shape, origin: String, right: &JoinRight,
    radius: Option<super::F64>, per: u32, after: Option<&rtdb_read::query::JoinCursor>,
) -> Result<proto::query::Shape, Status> {
    Ok(proto::query::Shape::NearestJoin(proto::query::NearestJoin {
        left: Some(join_selection_to_wire(left)?),
        origin,
        right: Some(join_right_to_wire(right)?),
        radius_m: radius.map(|distance| distance.0),
        per,
        after: after.map(join_cursor_to_wire),
    }))
}

fn data_query(
    query: &Query, shape: proto::query::Shape, section_after: Option<&SealedSectionCursor>,
) -> Result<proto::Query, Status> {
    Ok(proto::Query {
        predicate: shape_step::predicate_step(&query.shape, &query.predicate).map(predicate_to_wire),
        shape: Some(shape),
        staged: staged_to_wire(&query.staged)?,
        section_after: section_after.map(SealedSectionCursor::to_wire),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn join_markers_reserve_an_exact_index_and_a_whole_origin_prefix() {
        use super::super::{JOIN_REGION, JOIN_ROWS};
        let index = |name| join_name_step(name, JoinName::TextIndex(JOIN_ROWS.as_bytes()));
        let nearest = |name| join_name_step(name, JoinName::NearestOrigin(JOIN_REGION.as_bytes()));
        let extended = format!("{JOIN_ROWS}x");
        let tagged = format!("{JOIN_REGION}2:point");
        assert_eq!(index(JOIN_ROWS), None);
        assert_eq!(index(&extended), Some(extended.as_str()));
        assert_eq!(nearest(JOIN_REGION), None);
        assert_eq!(nearest(&tagged), None);
        assert_eq!(nearest(""), Some(""));
        assert_eq!(join_name_step("", JoinName::SpatialOrigin), None);
        assert_eq!(join_name_step(&tagged, JoinName::SpatialOrigin), Some(tagged.as_str()));
    }

    #[test]
    fn only_a_table_description_can_omit_the_data_envelope() {
        let table = rtdb_schema::model::TableName::new("app", "counts").unwrap();
        let mut query = Query::from(rtdb_read::read::Read::Describe { table: table.clone() });
        assert_eq!(describe_query(&query).unwrap(), super::super::describe_to_wire(&table));
        query.predicate.valid = ValidSelect::Present(0);
        assert!(describe_query(&query).is_err());
        query.predicate.valid = ValidSelect::All;
        query.shape = Shape::Count;
        assert!(describe_query(&query).is_err());
    }

    #[test]
    fn contributors_keep_the_witness_projection_and_resume_position_together() {
        use proto::query::Shape as Wire;
        use rtdb_read::count_contributors::{Position, Request};

        let position = Position { key: vec![5], valid_from: -7, delivered: 11 };
        let request = Request {
            witness: rtdb_read::query_witness::QueryWitness { sealed: vec![1, 2], recipe: vec![3] },
            columns: BTreeSet::from(["amount".into()]),
            after: Some(position.clone()),
        };
        let Some(Wire::CountContributors(page)) = summary_shape(&Shape::CountContributors(request)) else { panic!() };
        assert_eq!(page.witness, Some(proto::QueryWitness {
            token: Bytes::from_static(&[1, 2]), recipe: Bytes::from_static(&[3]),
        }));
        assert_eq!(page.columns, ["amount"]);
        assert_eq!(page.after, Some(super::super::answer::contributor_position_to_wire(&position)));
        assert!(matches!(summary_shape(&Shape::Count), Some(Wire::Count(_))));
        assert!(matches!(summary_shape(&Shape::CompleteCount), Some(Wire::CompleteCount(_))));
        assert!(summary_shape(&Shape::Describe).is_none());
    }

    #[test]
    fn row_pages_keep_explicit_empty_cursors_and_open_cell_windows() {
        use proto::query::Shape as Wire;

        let primary = Shape::PrimaryRows {
            project: Projection::Expiry, limit: 7, after: Some(Keyset(vec![])), include_system_from: true,
        };
        let Some(Wire::PrimaryRows(page)) = row_shape(&primary) else { panic!() };
        assert_eq!(page.project, Some(projection_to_wire(&Projection::Expiry)));
        assert_eq!(page.limit, 7);
        assert!(page.include_system_from);
        assert_eq!(page.after, Some(proto::Keyset { values: vec![] }));

        let strict = Shape::StrictScan {
            cells: rtdb_domain::cell::CellRange::new(0, None).unwrap(), project: Projection::All, limit: 1,
        };
        let Some(Wire::StrictScan(scan)) = row_shape(&strict) else { panic!() };
        assert_eq!(scan.cells, Some(proto::CellWindow { start: Some(0), end: None }));
        assert_eq!(scan.limit, 1);
        assert!(row_shape(&Shape::Count).is_none());
    }

    #[test]
    fn nearest_ordered_rows_are_bounded_and_unpaged() {
        use encode_step::nearest_rows;
        use rtdb_read::query::JOIN_LEFT_ROWS as MAX;
        assert!(!nearest_rows(0, MAX, false));
        assert!(nearest_rows(1, MAX, false));
        assert!(nearest_rows(MAX, MAX, false));
        assert!(!nearest_rows(MAX + 1, MAX, false));
        assert!(!nearest_rows(MAX, MAX, true));
    }

    #[test]
    fn join_selection_preserves_the_original_rows_or_ranking() {
        use encode_step::{JoinSelection, JoinSource, join_selection_step};
        let select = |source: JoinSource<'_, u8, u8>| join_selection_step(source, 7, b"rows");
        let rows = |limit, continued| select(JoinSource::Rows { fields: 17, limit, continued });
        assert!(matches!(rows(7, false), JoinSelection::Rows(17, 7)));
        assert!(matches!(rows(8, false), JoinSelection::Unsupported));
        assert!(matches!(rows(1, true), JoinSelection::Unsupported));
        assert!(matches!(select(JoinSource::Text("rows", 3)), JoinSelection::Reserved));
        assert!(matches!(select(JoinSource::Text("rows2", 3)), JoinSelection::Rank(3)));
        assert!(matches!(select(JoinSource::Spatial(5)), JoinSelection::Rank(5)));
        assert!(matches!(select(JoinSource::Vector(9)), JoinSelection::Rank(9)));
        assert!(matches!(select(JoinSource::Other), JoinSelection::Unsupported));
    }

    #[test]
    fn left_selection_checks_the_typed_cursor_and_index() {
        use encode_step::{JoinSelection, join_selection_step};
        fn select(shape: &Shape) -> JoinSelection<(&Projection, &[OrderKey]), &Shape> {
            join_selection_step(shape_step::join_source_step(shape), 7, b"rows")
        }

        let rows = |after| Shape::Rows {
            project: Projection::Expiry,
            order: vec![OrderKey { column: Column::Id, descending: true }],
            limit: 7,
            after,
        };
        let page = rows(None);
        let JoinSelection::Rows((project, order), limit) = select(&page) else { panic!() };
        assert_eq!(project, &Projection::Expiry);
        assert_eq!(order, &[OrderKey { column: Column::Id, descending: true }]);
        assert_eq!(limit, 7);
        assert!(matches!(select(&rows(Some(Keyset(vec![])))), JoinSelection::Unsupported));

        let text = |index: &str| Shape::Text {
            index: index.to_owned(), query: "rows".into(), project: Projection::All, limit: 2, after: None,
        };
        assert!(matches!(select(&text("rows")), JoinSelection::Reserved));
        let ranking = text("rows2");
        assert!(matches!(select(&ranking), JoinSelection::Rank(original) if original == &ranking));
        assert!(matches!(select(&Shape::Count), JoinSelection::Unsupported));
    }

    #[test]
    fn exact_vector_pages_keep_the_same_probe_and_ceiling_on_a_join() {
        use proto::query::{Shape as Wire, nearest_join::Left};
        use rtdb_schema::model::{F32, F64, TableName};

        let query = Query {
            predicate: Predicate {
                table: TableName::new("app", "vectors").unwrap(),
                partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(),
                valid: ValidSelect::All, filter: None,
            },
            shape: Shape::Vector {
                index: "embedding".into(), vector: vec![F32(1.0), F32(-0.5)],
                near: Some(Nearness::Exact), within: Some(F64(0.0)),
                project: Projection::Expiry, limit: 3, after: None,
            },
            staged: Default::default(), section_after: None,
        };
        let Some(Wire::Vector(page)) = query_to_wire(&query, None).unwrap().shape else { panic!() };
        assert_eq!(page.index, "embedding");
        assert_eq!(page.vector, vec![1.0, -0.5]);
        assert_eq!(page.nearness, Some(nearness_to_wire(Nearness::Exact)));
        assert_eq!(page.within, Some(0.0));
        assert_eq!(page.project, Some(projection_to_wire(&Projection::Expiry)));
        assert_eq!(page.limit, 3);
        assert_eq!(join_selection_to_wire(&query.shape).unwrap(), Left::Vector(page));
        assert!(shape_step::rank_page_step(&Shape::Fuse { components: vec![], limit: 3, after: None }).is_none());
    }

    #[test]
    fn only_fusion_omits_the_outer_predicate() {
        let fusion = Shape::Fuse { components: vec![], limit: 1, after: None };
        let text = Shape::Text {
            index: "title".into(), query: "rows".into(), project: Projection::All, limit: 1, after: None,
        };
        assert_eq!(shape_step::predicate_step(&fusion, 7), None);
        assert_eq!(shape_step::predicate_step(&text, 7), Some(7));
        assert_eq!(shape_step::predicate_step(&Shape::Count, 0), Some(0));
    }

    #[test]
    fn staged_edits_preserve_the_only_payload_and_refuse_both() {
        use encode_step::staged_step;
        let edits = [3u8, 1, 3];
        assert!(matches!(staged_step::<u8, u8>(None, &[]), StagedForm::Nothing));
        assert!(matches!(staged_step::<_, u8>(Some(7u8), &[]), StagedForm::Rows(7)));
        assert!(matches!(staged_step::<u8, _>(None, &edits), StagedForm::Series(original) if original == edits.as_slice()));
        assert!(matches!(staged_step(Some(7u8), &edits), StagedForm::Mixed));
    }

    #[test]
    fn only_answer_guards_carry_recipes_and_globals_stay_local() {
        use proto::guard::Guard as Wire;
        use rtdb_submit::submit::GlobalRef;
        use rtdb_storage_encoding::coord::Version;

        let sealed = vec![1, 2];
        let answer = guard_to_wire(&Guard::Query(rtdb_read::query_witness::QueryWitness { sealed: sealed.clone(), recipe: vec![3, 4] })).unwrap();
        assert_eq!(answer.guard, Some(Wire::Query(proto::QueryWitness {
            token: Bytes::from_static(&[1, 2]), recipe: Bytes::from_static(&[3, 4]),
        })));
        let witnessed = guard_to_wire(&Guard::Witnessed { sealed }).unwrap();
        assert_eq!(witnessed.guard, Some(Wire::Witnessed(Bytes::from_static(&[1, 2]))));
        assert!(guard_to_wire(&Guard::Global { record: GlobalRef::Named(vec![5]), generation: Version(1) }).is_err());
    }

    #[test]
    fn section_seals_bind_both_cut_coordinates_before_shape_admission() {
        use encode_step::continuation_step;
        let cut = ([1; 16], u64::MAX);
        let cursor = b"original";
        let sealed = Some((cut, cursor));
        for other in [None, Some((([2; 16], u64::MAX), cursor)), Some((([1; 16], 0), cursor))] {
            for paged in [false, true] {
                assert!(matches!(continuation_step(Some(cut), other, paged), Err(ContinuationFault::Unsealed)));
            }
        }
        for requested in [None, Some(cut)] {
            assert!(matches!(continuation_step(requested, sealed, true), Ok(Some(value)) if value == cursor));
            assert!(matches!(continuation_step(requested, sealed, false), Err(ContinuationFault::Unpaged)));
        }
        assert!(matches!(continuation_step::<u8>(None, None, false), Ok(None)));
    }

    #[test]
    fn nested_membership_preserves_boolean_structure_and_column_operands() {
        use rtdb_read::filter::{Compare, KeyInputs};
        let column = Column::Field("n".into());
        let filter = Filter::KeyIn {
            union: KeyInputs::new([KeySource::Literal(vec![3]), KeySource::Literal(vec![1])]).unwrap(),
            residual: Some(Box::new(Filter::And(vec![
                Filter::Compare { column: column.clone(), op: Compare::Ge, value: Value::Int64(7) },
                Filter::Or(vec![
                    Filter::In { column: column.clone(), values: vec![Value::Int64(9), Value::Int64(8)] },
                    Filter::Not(Box::new(Filter::IsNull(column))),
                ]),
                Filter::Prefix { column: Column::Id, prefix: Value::Binary(vec![4]) },
                Filter::Contains { column: Column::Units, value: Value::Binary(vec![5]) },
            ]))),
        };
        let bytes = filter_to_wire(&filter).encode_to_vec();
        let wire = proto::Filter::decode(bytes.as_slice()).unwrap();
        assert_eq!(super::super::filter(&wire).unwrap(), filter);
    }

    #[test]
    fn both_keyset_sides_carry_the_key_and_an_explicit_tag() {
        let key = Keyset(vec![Value::Id(vec![4, 2])]);
        for (side, tag) in [(KeysetSide::After, 0), (KeysetSide::Through, 1)] {
            let filter = Filter::Keyset { order: Vec::new(), key: key.clone(), side };
            let Some(proto::filter::Filter::Keyset(bound)) = filter_to_wire(&filter).filter else { panic!() };
            assert_eq!(bound.key, Some(keyset_to_wire(&key)));
            assert_eq!(bound.side, Some(tag));
        }
    }

    #[test]
    fn instant_series_directions_are_explicit_and_distinct() {
        use rtdb_read::query::SeriesDirection;
        assert_eq!(shape_step::series_direction_step(&SeriesDirection::Ascending), 1);
        assert_eq!(shape_step::series_direction_step(&SeriesDirection::Descending), 2);
    }

    #[test]
    fn only_a_missing_or_zero_relation_defaults_to_intersection() {
        use super::super::spatial_relation;

        for raw in [None, Some(0)] {
            assert_eq!(spatial_relation(raw, Some(1.0)).unwrap(), SpatialRelation::Intersects);
        }
        for tag in [i32::MIN, -1, 9, i32::MAX] {
            assert_eq!(spatial_relation(Some(tag), None).unwrap_err().message(), "unknown spatial relation");
        }
        for tag in 1..=8 {
            assert!(spatial_relation(Some(tag), Some(0.0)).is_err());
        }
    }

    #[test]
    fn every_spatial_relation_round_trips_its_wire_tag() {
        for tag in 0..=8 {
            let relation = super::super::spatial_relation(Some(tag), None).unwrap();
            assert_eq!(relation_tag_step(relation), tag);
        }
    }
}
