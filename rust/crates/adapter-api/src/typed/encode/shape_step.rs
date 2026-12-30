//! Bind the wire decisions to the original typed query and filter variants.

use std::collections::BTreeSet;

use rtdb_read::{
    count_contributors::Position,
    filter::{Column, Filter, KeyInputs, Keyset, KeysetSide, OrderKey, Predicate, ValidSelect},
    query::{Nearness, Projection, RankedCursor, SeriesDirection, Shape, SpatialArea},
};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_schema::model::{F32, F64, TableName, Value};
use super::super::comparison_step;
use super::encode_step::{self, JoinSource};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ColumnTest<'a> {
    Compare(i32, &'a Value),
    In(&'a [Value]),
    Prefix(&'a Value),
    Contains(&'a Value),
    IsNull,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FilterForm<'a> {
    Column(&'a Column, ColumnTest<'a>),
    Spatial(&'a String, &'a SpatialArea),
    Keyset { order: &'a [OrderKey], key: &'a Keyset, side: KeysetSide },
    And(&'a [Filter]),
    Or(&'a [Filter]),
    Not(&'a Filter),
    KeyIn { union: &'a KeyInputs, residual: &'a Option<Box<Filter>> },
}

/// Every node selects exactly one wire arm, retaining its operands in source order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *filter {
        Filter::Compare { column, op, value } =>
            out matches FilterForm::Column(c, ColumnTest::Compare(tag, v))
                && *c == column && comparison_step::comparison_code(op, tag) && *v == value,
        Filter::In { column, values } =>
            out matches FilterForm::Column(c, ColumnTest::In(vs)) && *c == column && vs@ == values@,
        Filter::Prefix { column, prefix } =>
            out matches FilterForm::Column(c, ColumnTest::Prefix(p)) && *c == column && *p == prefix,
        Filter::Contains { column, value } =>
            out matches FilterForm::Column(c, ColumnTest::Contains(v)) && *c == column && *v == value,
        Filter::IsNull(column) => out matches FilterForm::Column(c, ColumnTest::IsNull) && *c == column,
        Filter::Spatial { column, area } => out matches FilterForm::Spatial(c, a) && *c == column && *a == area,
        Filter::Keyset { order, key, side } =>
            out matches FilterForm::Keyset { order: keys, key: k, side: s } && keys@ == order@ && *k == key && s == side,
        Filter::And(terms) => out matches FilterForm::And(all) && all@ == terms@,
        Filter::Or(terms) => out matches FilterForm::Or(any) && any@ == terms@,
        Filter::Not(term) => out matches FilterForm::Not(t) && *t == *term,
        Filter::KeyIn { union, residual } =>
            out matches FilterForm::KeyIn { union: u, residual: r } && *u == union && *r == residual,
    },
))]
pub(super) fn filter_step(filter: &Filter) -> FilterForm<'_> {
    match filter {
        Filter::Compare { column, op, value } =>
            FilterForm::Column(column, ColumnTest::Compare(comparison_step::tag(*op), value)),
        Filter::In { column, values } => FilterForm::Column(column, ColumnTest::In(values.as_slice())),
        Filter::Prefix { column, prefix } => FilterForm::Column(column, ColumnTest::Prefix(prefix)),
        Filter::Contains { column, value } => FilterForm::Column(column, ColumnTest::Contains(value)),
        Filter::IsNull(column) => FilterForm::Column(column, ColumnTest::IsNull),
        Filter::Spatial { column, area } => FilterForm::Spatial(column, area),
        Filter::Keyset { order, key, side } => FilterForm::Keyset { order: order.as_slice(), key, side: *side },
        Filter::And(terms) => FilterForm::And(terms.as_slice()),
        Filter::Or(terms) => FilterForm::Or(terms.as_slice()),
        Filter::Not(term) => FilterForm::Not(term),
        Filter::KeyIn { union, residual } => FilterForm::KeyIn { union, residual },
    }
}

/// Only fusion reads its predicates from the components instead of the request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (*shape) is Fuse { None } else { Some(predicate) },
))]
pub(super) fn predicate_step<P>(shape: &Shape, predicate: P) -> Option<P> {
    encode_step::outer_predicate(matches!(shape, Shape::Fuse { .. }), predicate)
}

/// A table description cannot stand in for a data query or discard a selection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if (*shape) is Describe && every_place && predicate.valid is All
        && predicate.filter is None && !staged && !continued {
        Some(&predicate.table)
    } else { None },
))]
pub(super) fn describe_step<'a>(
    shape: &Shape, predicate: &'a Predicate, every_place: bool, staged: bool, continued: bool,
) -> Option<&'a TableName> {
    if !matches!(shape, Shape::Describe) {
        return None;
    }
    encode_step::describe_table_step(
        &predicate.table, every_place, matches!(predicate.valid, ValidSelect::All),
        predicate.filter.is_some(), staged, continued,
    )
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Summary<'a> {
    Count,
    CompleteCount,
    Contributors {
        token: &'a [u8],
        recipe: &'a [u8],
        columns: &'a BTreeSet<String>,
        after: &'a Option<Position>,
    },
}

/// A contributor page reopens the original count with both halves of its witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *shape {
        Shape::Count => out == Some(Summary::Count),
        Shape::CompleteCount => out == Some(Summary::CompleteCount),
        Shape::CountContributors(request) =>
            out matches Some(Summary::Contributors { token, recipe, columns, after })
                && token@ == request.witness.sealed@ && recipe@ == request.witness.recipe@
                && *columns == request.columns && *after == request.after,
        _ => out is None,
    },
))]
pub(super) fn summary_step(shape: &Shape) -> Option<Summary<'_>> {
    match shape {
        Shape::Count => Some(Summary::Count),
        Shape::CompleteCount => Some(Summary::CompleteCount),
        Shape::CountContributors(request) => Some(Summary::Contributors {
            token: request.witness.sealed.as_slice(),
            recipe: request.witness.recipe.as_slice(),
            columns: &request.columns,
            after: &request.after,
        }),
        Shape::Rows { .. } | Shape::UnitRows { .. } | Shape::PrimaryRows { .. } | Shape::StrictScan { .. }
        | Shape::Describe | Shape::InstantSeries { .. } | Shape::Aggregate { .. } | Shape::CompleteGroups { .. }
        | Shape::Total { .. } | Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. }
        | Shape::Fuse { .. } | Shape::SpatialJoin { .. } | Shape::CorrelatedSpatialJoin { .. }
        | Shape::NearestJoin { .. } => None,
    }
}

/// A strict scan resumes by cell window. The other pages carry keysets.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RowSource<'a> {
    Ordered(&'a [OrderKey], &'a Option<Keyset>),
    Unit(&'a Option<Keyset>),
    Primary { after: &'a Option<Keyset>, include_system_from: bool },
    Strict { start: u64, end: Option<u64> },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *shape {
        Shape::Rows { project, order, limit, after } =>
            out matches Some((p, n, RowSource::Ordered(keys, cursor)))
                && *p == project && n == limit && keys@ == order@ && *cursor == after,
        Shape::UnitRows { project, limit, after } =>
            out matches Some((p, n, RowSource::Unit(cursor)))
                && *p == project && n == limit && *cursor == after,
        Shape::PrimaryRows { project, limit, after, include_system_from } =>
            out matches Some((p, n, RowSource::Primary { after: cursor, include_system_from: stamp }))
                && *p == project && n == limit && *cursor == after && stamp == include_system_from,
        Shape::StrictScan { cells, project, limit } =>
            out matches Some((p, n, RowSource::Strict { start, end }))
                && *p == project && n == limit && start == cells.start && end == cells.end,
        _ => out is None,
    },
))]
pub(super) fn row_page_step(shape: &Shape) -> Option<(&Projection, u32, RowSource<'_>)> {
    match shape {
        Shape::Rows { project, order, limit, after } =>
            Some((project, *limit, RowSource::Ordered(order.as_slice(), after))),
        Shape::UnitRows { project, limit, after } => Some((project, *limit, RowSource::Unit(after))),
        Shape::PrimaryRows { project, limit, after, include_system_from } =>
            Some((project, *limit, RowSource::Primary { after, include_system_from: *include_system_from })),
        Shape::StrictScan { cells, project, limit } =>
            Some((project, *limit, RowSource::Strict { start: cells.start, end: cells.end })),
        Shape::Describe | Shape::InstantSeries { .. } | Shape::Count | Shape::CompleteCount
        | Shape::CountContributors(_) | Shape::Aggregate { .. } | Shape::CompleteGroups { .. }
        | Shape::Total { .. } | Shape::Text { .. } | Shape::Vector { .. } | Shape::Spatial { .. }
        | Shape::Fuse { .. } | Shape::SpatialJoin { .. } | Shape::CorrelatedSpatialJoin { .. }
        | Shape::NearestJoin { .. } => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RankSource<'a> {
    Text(&'a String),
    Vector { probe: &'a [F32], near: Option<Nearness>, within: Option<F64> },
    Spatial(&'a SpatialArea),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct RankPage<'a> {
    pub index: &'a String,
    pub project: &'a Projection,
    pub limit: u32,
    pub after: &'a Option<RankedCursor>,
    pub source: RankSource<'a>,
}

/// A standalone ranking and the left ranking of a join carry the same page.
/// Fusion has component predicates and cannot stand for a single ranking.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *shape {
        Shape::Text { index, query, project, limit, after } =>
            out matches Some(page) && *page.index == index && *page.project == project
                && page.limit == limit && *page.after == after
                && (page.source matches RankSource::Text(text) && *text == query),
        Shape::Vector { index, vector, near, project, limit, after, within } =>
            out matches Some(page) && *page.index == index && *page.project == project
                && page.limit == limit && *page.after == after
                && (page.source matches RankSource::Vector { probe, near: mode, within: bound }
                    && probe@ == vector@ && mode == near && bound == within),
        Shape::Spatial { index, area, project, limit, after } =>
            out matches Some(page) && *page.index == index && *page.project == project
                && page.limit == limit && *page.after == after
                && (page.source matches RankSource::Spatial(region) && *region == area),
        _ => out is None,
    },
))]
pub(super) fn rank_page_step(shape: &Shape) -> Option<RankPage<'_>> {
    match shape {
        Shape::Text { index, query, project, limit, after } => Some(RankPage {
            index, project, limit: *limit, after, source: RankSource::Text(query),
        }),
        Shape::Vector { index, vector, near, project, limit, after, within } => Some(RankPage {
            index, project, limit: *limit, after,
            source: RankSource::Vector { probe: vector.as_slice(), near: *near, within: *within },
        }),
        Shape::Spatial { index, area, project, limit, after } => Some(RankPage {
            index, project, limit: *limit, after, source: RankSource::Spatial(area),
        }),
        Shape::Fuse { .. } | Shape::Rows { .. } | Shape::UnitRows { .. } | Shape::PrimaryRows { .. }
        | Shape::StrictScan { .. } | Shape::Describe | Shape::InstantSeries { .. } | Shape::Count
        | Shape::CompleteCount | Shape::CountContributors(_) | Shape::Aggregate { .. }
        | Shape::CompleteGroups { .. } | Shape::Total { .. } | Shape::SpatialJoin { .. }
        | Shape::CorrelatedSpatialJoin { .. } | Shape::NearestJoin { .. } => None,
    }
}

/// A row cursor belongs to the left page, even when its key is empty.
/// A text ranking reserves its own index name and retains the complete ranking.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *shape {
        Shape::Rows { project, order, limit, after } => match out {
            JoinSource::Rows { fields, limit: bound, continued } =>
                *fields.0 == project && fields.1@ == order@ && bound == limit && (continued <==> after is Some),
            _ => false,
        },
        Shape::Text { index, .. } =>
            out matches JoinSource::Text(name, rank) && name@ == index@ && rank == shape,
        Shape::Vector { .. } => out == JoinSource::Vector(shape),
        Shape::Spatial { .. } => out == JoinSource::Spatial(shape),
        _ => out is Other,
    },
))]
pub(super) fn join_source_step(shape: &Shape) -> JoinSource<'_, (&Projection, &[OrderKey]), &Shape> {
    match shape {
        Shape::Rows { project, order, limit, after } => JoinSource::Rows {
            fields: (project, order.as_slice()), limit: *limit, continued: after.is_some(),
        },
        Shape::Text { index, .. } => JoinSource::Text(index.as_str(), shape),
        Shape::Vector { .. } => JoinSource::Vector(shape),
        Shape::Spatial { .. } => JoinSource::Spatial(shape),
        Shape::InstantSeries { .. } | Shape::Count | Shape::Aggregate { .. } | Shape::Total { .. }
        | Shape::Fuse { .. } | Shape::Describe | Shape::UnitRows { .. } | Shape::PrimaryRows { .. }
        | Shape::CompleteCount | Shape::CountContributors(_) | Shape::CompleteGroups { .. }
        | Shape::StrictScan { .. } | Shape::SpatialJoin { .. } | Shape::NearestJoin { .. }
        | Shape::CorrelatedSpatialJoin { .. } => JoinSource::Other,
    }
}

/// Keep the key and an explicit side, including the zero tag for an exclusive lower bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == Some(key),
    out.1 == match side {
        KeysetSide::After => Some(0i32),
        KeysetSide::Through => Some(1i32),
    },
))]
pub(super) fn wire_keyset_step<K>(key: K, side: KeysetSide) -> (Option<K>, Option<i32>) {
    let through = match side {
        KeysetSide::After => false,
        KeysetSide::Through => true,
    };
    encode_step::keyset_bound_step(key, through)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match *direction {
        SeriesDirection::Ascending => out == 1,
        SeriesDirection::Descending => out == 2,
    },
))]
pub(super) fn series_direction_step(direction: &SeriesDirection) -> i32 {
    let descending = match direction {
        SeriesDirection::Ascending => false,
        SeriesDirection::Descending => true,
    };
    encode_step::series_direction(descending)
}
