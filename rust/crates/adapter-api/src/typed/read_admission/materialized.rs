//! Native projections of decoded rows for the same typed page rules used by
//! columnar consumers. This layer never reparses the Arrow stream.
use bytes::Bytes;
use rtdb_typed_model::{
    count_contributors,
    filter::{Column, Keyset, OrderKey, Predicate},
    query::{AggregateFragment, Answer, FuseComponent, FuseRank, JoinLeft, JoinRight, Projection, Query, RankedCursor, RankedHitKey, RankedPage, RankedPageOrder, Shape, SpatialArea, SpatialRowScorer, Staged, effective_limit, page_admission::{self, Component, Fusion, Hit, JoinPage, RankedSelection, Ranking}, row_admission::{OrderedPage, StoragePage}, row_admission_step, series_admission::{Sample, SeriesPage}},
    read::{AdapterOrigin, AdapterRow, primary_order},
};
use rtdb_series::instant;
use rtdb_schema::model::{F64, IndexKind, Row, TableDef, TableName, Value};
use rtdb_storage_encoding::coord::Cut;
use rtdb_wire::status::Status;

use super::{Slot, invalid};
use crate::typed::DecodedAnswer;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod materialized_w40_step;
use materialized_w40_step::RowOrder;

impl Slot<'_> {
    /// Called after `answer` on a slot that has materialized its rows.
    pub(super) fn materialized(&self, decoded: &DecodedAnswer) -> Result<(), Status> {
        let valid = match &self.request.shape {
            Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::UnitRows { .. } | Shape::StrictScan { .. }
                | Shape::InstantSeries { reduction: None, .. } => self.rows_answer(decoded),
            Shape::Aggregate { .. } | Shape::CompleteGroups { .. }
                | Shape::InstantSeries { reduction: Some(_), .. } => self.groups_answer(decoded),
            Shape::Count | Shape::CompleteCount | Shape::CountContributors(_) | Shape::Total { .. }
                | Shape::Describe => self.fact_answer(decoded),
            Shape::Text { .. } | Shape::Spatial { .. } | Shape::Vector { .. } => self.ranked_answer(decoded),
            Shape::Fuse { .. } => self.fused_answer(decoded)?,
            Shape::SpatialJoin { .. } | Shape::CorrelatedSpatialJoin { .. } => self.spatial_join(decoded),
            Shape::NearestJoin { .. } => self.nearest_join(decoded),
        };
        if !valid { return Err(invalid("the rows do not answer the request at this cut")); }
        Ok(())
    }

    fn rows_answer(&self, decoded: &DecodedAnswer) -> bool {
        let (query, def) = (self.request, self.def.as_ref());
        match (&query.shape, &decoded.answer) {
            (_, Answer::Rows { rows, resume }) => row_page(query, def, rows, resume.as_ref(), self.cut),
            (Shape::Rows { .. } | Shape::StrictScan { .. }, Answer::SectionRows { rows, .. }) => row_page(query, def, rows, None, self.cut),
            _ => false,
        }
    }

    fn groups_answer(&self, decoded: &DecodedAnswer) -> bool {
        match (&self.request.shape, &decoded.answer) {
            (Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures }, Answer::Groups(groups)) =>
                page_admission::groups(group_by.len(), measures, groups, |_| true),
            (Shape::Aggregate { group_by, measures }, Answer::SectionAggregate { fragment: AggregateFragment::Groups(groups), .. }) =>
                page_admission::fragments(group_by.len(), measures, groups, |_| true),
            (Shape::InstantSeries { reduction: Some(plan), .. }, Answer::Groups(groups)) =>
                plan.admits_groups(groups.iter().map(|g| (g.key.as_slice(), g.measures.as_slice()))),
            _ => false,
        }
    }

    fn fact_answer(&self, decoded: &DecodedAnswer) -> bool {
        match (&self.request.shape, &decoded.answer) {
            (Shape::CountContributors(request), Answer::Count(count)
                | Answer::SectionAggregate { fragment: AggregateFragment::Count(count), .. }) => self.contributors(request, *count, decoded),
            (Shape::Total { .. }, Answer::Total { count, sums }) =>
                row_admission_step::total_answer_valid(*count, sums.iter().all(|s| *s == 0)),
            (Shape::Describe, Answer::Described(description)) => description.def == **self.def,
            (Shape::Count | Shape::CompleteCount, Answer::Count(_))
                | (Shape::Count, Answer::SectionAggregate { fragment: AggregateFragment::Count(_), .. }) => true,
            _ => false,
        }
    }

    fn contributors(&self, request: &count_contributors::Request, count: u64, decoded: &DecodedAnswer) -> bool {
        let Some(page) = &decoded.count_contributors else { return false };
        count_contributors::admits_page(count, request.after.as_ref(), &page.contributors, page.next.as_ref(),
            |c| (rtdb_storage_encoding::row_key::row_key(&c.place, &c.id), c.valid.from()))
            && page.contributors.iter().all(|c| self.request.predicate.admits_place(&c.place)
                && c.columns.keys().all(|column| request.columns.contains(column))
                && c.occurrence.as_ref().is_none_or(|o| committed(self.cut, o.database, o.position)))
    }

    fn ranked_answer(&self, decoded: &DecodedAnswer) -> bool {
        match (&self.request.shape, &decoded.answer) {
            (Shape::Text { .. } | Shape::Spatial { .. }, Answer::Ranked(page))
                | (Shape::Vector { .. }, Answer::Nearest { page, .. }) => ranked_page(self.request, page, self.cut),
            _ => false,
        }
    }

    fn fused_answer(&self, decoded: &DecodedAnswer) -> Result<bool, Status> {
        let (Shape::Fuse { components, limit, after }, Answer::Fused { page, served, truncated, .. }) = (&self.request.shape, &decoded.answer)
        else { return Ok(false) };
        let projections = Projection::fused_by_table(components.iter().map(|c| (&c.predicate.table, &c.project)));
        if !page.rows.iter().all(|(hit, _)| projections.get(&hit.table).is_some_and(|p| projected(p, &hit.row))) {
            return Err(invalid("RTDB returned a fused hit outside its source projection"));
        }
        let legs: Vec<_> = components.iter().map(fused_leg).collect();
        let fusion = Fusion { components: &legs, limit: *limit, after: after.as_ref() };
        Ok(fusion.admits(&page.rows, served, truncated, page.resume.as_ref(),
            |(hit, score)| Hit { key: key(&hit.row, *score, Some(&hit.table)), ranks: &hit.ranks },
            |(hit, _), n| components.get(n).is_some_and(|leg| origin(self.cut, &leg.predicate, &leg.staged, &hit.row)),
        ))
    }

    fn spatial_join(&self, decoded: &DecodedAnswer) -> bool {
        let (query, cut) = (self.request, self.cut);
        let (Shape::SpatialJoin { limit, after, right: side, .. } | Shape::CorrelatedSpatialJoin { limit, after, right: side, .. }) =
            &query.shape else { return false };
        let Answer::Joined { left, right, right_def, resume } = &decoded.answer else { return false };
        let join = JoinPage { left_len: left.rows.len(), left_resume: left.resume.as_ref(), right, resume: resume.as_ref() };
        let Some(column) = query.join_origin(self.def) else { return false };
        let Some(IndexKind::Spatial { column: other, .. }) = right_def.index(&side.index).map(|i| &i.kind) else { return false };
        let mut facts = left.rows.iter();
        query.check_join(self.def.as_ref(), right_def).is_ok()
            && join.spatial(after.as_ref(), *limit,
                |position| join_left(query, self.def, left, position, cut),
                |p| (p.rows.len(), p.resume.as_ref()),
                |page, prior| facts.next().is_some_and(|((row, _), _)| {
                    spatial_right(query, side, cut, (row, column), other, page, prior)
                }))
    }

    fn nearest_join(&self, decoded: &DecodedAnswer) -> bool {
        let (query, cut) = (self.request, self.cut);
        let (Shape::NearestJoin { after, per, radius_m, right: side, .. }, Answer::Joined { left, right, right_def, resume }) =
            (&query.shape, &decoded.answer) else { return false };
        let join = JoinPage { left_len: left.rows.len(), left_resume: left.resume.as_ref(), right, resume: resume.as_ref() };
        query.check_nearest(self.def.as_ref(), right_def).is_ok()
            && join_left(query, self.def, left, resume.as_ref().and_then(|c| c.left.as_ref()), cut)
                .is_some_and(|limit| join.nearest(after.as_ref(), true, limit, *per, *radius_m))
            && right.iter().all(|page| nearest_page(cut, side, page, *per, *radius_m))
    }
}

fn spatial_right(
    query: &Query, side: &JoinRight, cut: Cut, left: (&Row, &str), other: &str,
    page: &RankedPage<AdapterRow, Bytes>, prior: Option<&RankedCursor>,
) -> bool {
    RankedPageOrder::SpatialRegion.admits_page(prior,
        page.rows.iter().map(|(r, score)| key(r, *score, None)), page.resume.as_ref())
        && page.rows.iter().all(|(r, _)| joined_row(cut, side, r))
        && region_order(query, left, other, page, prior)
}

fn fused_leg(leg: &FuseComponent) -> Component<'_> {
    Component {
        table: &leg.predicate.table, weight: leg.weight,
        ranking: match &leg.rank {
            FuseRank::Text { .. } => Ranking::Text,
            FuseRank::Spatial { .. } => Ranking::SpatialDistance,
            FuseRank::Vector { near, within, .. } => Ranking::Vector { near: *near, within: *within },
        },
    }
}

/// Check the outer position against the same selection that produced this page.
fn join_left(
    query: &Query, def: &TableDef, page: &RankedPage<AdapterRow, Bytes>, resume: Option<&JoinLeft>, cut: Cut,
) -> Option<u32> {
    let Ok(selection) = query.join_selection() else { return None };
    match &selection.shape {
        Shape::Rows { limit, .. } => ordered_left(&selection, def, page, resume, cut).then_some(*limit),
        Shape::Text { limit, .. } | Shape::Spatial { limit, .. } | Shape::Vector { limit, .. } => {
            let next = match resume {
                Some(JoinLeft::Ranked(cursor)) => Some(cursor),
                Some(JoinLeft::Rows(_)) => return None,
                None => None,
            };
            ranked_rows(&selection, page, cut, next).then_some(*limit)
        }
        _ => None,
    }
}

fn ordered_left(
    query: &Query, def: &TableDef, page: &RankedPage<AdapterRow, Bytes>, resume: Option<&JoinLeft>, cut: Cut,
) -> bool {
    let key = match resume {
        Some(JoinLeft::Rows(key)) => Some(key),
        Some(JoinLeft::Ranked(_)) => return false,
        None => None,
    };
    page.rows.iter().all(|(r, score)| *score == F64(0.0) && origin(cut, &query.predicate, &query.staged, r))
        && ordered_rows(query, def, page.rows.iter().map(|(r, _)| r), key)
}

fn joined_row(cut: Cut, side: &JoinRight, row: &AdapterRow) -> bool {
    origin(cut, &side.predicate, &side.staged, row) && projected(&side.project, row)
}

/// Region hits omit their physical cells. Compare the observable position prefix
/// when points or both operands of a shape probe survive projection.
fn region_order(
    query: &Query, (left, column): (&Row, &str), other: &str,
    page: &RankedPage<AdapterRow, Bytes>, prior: Option<&RankedCursor>,
) -> bool {
    let (Shape::SpatialJoin { right, .. } | Shape::CorrelatedSpatialJoin { right, .. }) = &query.shape else { return false };
    let Some(project) = query.join_projection() else { return false };
    if !right.project.keeps(other) { return true; }
    fn position(cursor: &RankedCursor) -> (u64, &[u8], &[u8]) {
        materialized_w40_step::region_prefix(cursor.position.cell, &cursor.position.key.prefix, &cursor.position.key.suffix)
    }
    let mut previous = prior.map(position);
    let end = page.resume.as_ref().map(position);
    let mut scorer = None;
    for ((row, _), _) in &page.rows {
        let cell = match region_cell(query, (left, column), project, row, other, &mut scorer) {
            RegionCell::Hidden => continue,
            RegionCell::Invalid => return false,
            RegionCell::Visible(cell) => cell,
        };
        let current = materialized_w40_step::region_prefix(cell, &row.key.prefix, &row.key.suffix);
        if !materialized_w40_step::region_position(previous.map(|p| p > current), end.map(|p| p < current)) {
            return false;
        }
        previous = Some(current);
    }
    true
}

enum RegionCell {
    Hidden,
    Invalid,
    Visible(u64),
}

fn region_cell(
    query: &Query, left: (&Row, &str), project: &Projection, row: &Row, other: &str,
    scorer: &mut Option<SpatialRowScorer>,
) -> RegionCell {
    let cell = match row.columns.get(other) {
        Some(Value::Point { lon, lat }) => rtdb_typed_model::query::spatial::point_leaf([lon.0, lat.0]),
        Some(Value::Geometry(_)) if !project.keeps(left.1) => return RegionCell::Hidden,
        Some(Value::Geometry(_)) => geometry_cell(query, left, row, other, scorer),
        _ => return RegionCell::Invalid,
    };
    match cell {
        Some(cell) => RegionCell::Visible(cell),
        None => RegionCell::Invalid,
    }
}

fn geometry_cell(
    query: &Query, (left, column): (&Row, &str), row: &Row, other: &str, scorer: &mut Option<SpatialRowScorer>,
) -> Option<u64> {
    if scorer.is_none() {
        let Ok(Some(probe)) = query.join_right(left, column, None, 1) else { return None };
        let Shape::Spatial { area, .. } = probe.shape else { return None };
        let Ok(prepared) = SpatialRowScorer::new(&area, other) else { return None };
        *scorer = Some(prepared);
    }
    let Ok(Some(rank)) = scorer.as_ref()?.score_row(row) else { return None };
    Some(rank.cell)
}

fn nearest_page(cut: Cut, side: &JoinRight, page: &RankedPage<AdapterRow, Bytes>, per: u32, radius_m: Option<F64>) -> bool {
    // Only the radius and rank kind affect admission, even for an unprojected origin.
    let area = SpatialArea::nearest_point(F64(0.0), F64(0.0), radius_m);
    rtdb_storage_encoding::request_limit::is_whole_list(page.rows.len(), page.resume.is_some(), per as usize)
        && RankedSelection::Spatial(&area).admits(per, None,
            page.rows.iter().map(|(row, score)| key(row, *score, None)), page.resume.as_ref())
        && page.rows.iter().all(|(row, _)| joined_row(cut, side, row))
}

fn committed(cut: Cut, database: Option<[u8; 16]>, position: u64) -> bool {
    materialized_w40_step::is_committed(database.is_some_and(|id| id != cut.database_id()), position, cut.position())
}

fn origin(cut: Cut, predicate: &Predicate, staged: &Staged, (row, source): &AdapterRow) -> bool {
    if !predicate.admits_place(&row.key.prefix) { return false; }
    let series = instant::Edit::deciding(&staged.instant_series, &predicate.table, &row.key.prefix, &row.key.suffix, row.valid.from());
    match source {
        AdapterOrigin::Committed { database, position } => materialized_w40_step::is_untouched(
            committed(cut, *database, *position), series.is_some(), !staged.is_empty() && staged.edits(&row.key())),
        AdapterOrigin::Staged => matches!(series, Some(instant::Op::Put(_)))
            || staged.changes().any(|(_, changed)| changed.is_some_and(|original| as_sent(original, row))),
    }
}

/// Whether a staged row shows what was sent.
fn as_sent(original: &Row, row: &Row) -> bool {
    original.key == row.key && original.valid == row.valid && original.expires == row.expires
        && original.units == row.units
        && row.columns.iter().all(|(name, value)|
            materialized_w40_step::is_as_sent(original.columns.get(name).map(|sent| sent == value), value.is_null()))
}

fn projected(project: &Projection, (row, _): &AdapterRow) -> bool {
    row.columns.keys().all(|name| project.keeps(name))
}

fn all_projected(rows: &[AdapterRow], project: &Projection) -> bool { rows.iter().all(|r| projected(project, r)) }

/// The rows of a page that shows at most `limit` of them.
fn payload(rows: &[AdapterRow], project: &Projection, limit: u32) -> bool {
    rows.len() <= effective_limit(limit) && all_projected(rows, project)
}

fn storage(rows: &[AdapterRow], page: Option<StoragePage<'_>>) -> bool {
    page.is_some_and(|mut page| rows.iter().all(|(row, _)| page.push(&row.key.prefix, &row.key.suffix, row.valid.from())) && page.finish())
}

fn row_page(query: &Query, def: &TableDef, rows: &[AdapterRow], resume: Option<&Keyset>, cut: Cut) -> bool {
    rows.iter().all(|r| origin(cut, &query.predicate, &query.staged, r)) && shaped_rows(query, def, rows, resume)
}

fn shaped_rows(query: &Query, def: &TableDef, rows: &[AdapterRow], resume: Option<&Keyset>) -> bool {
    match &query.shape {
        Shape::Rows { .. } => ordered_rows(query, def, rows.iter(), resume),
        Shape::PrimaryRows { .. } => primary_rows(query, def, rows, resume),
        Shape::UnitRows { after, project, limit } =>
            all_projected(rows, project) && storage(rows, StoragePage::unit(&query.predicate, *limit, after.as_ref(), resume)),
        Shape::StrictScan { project, .. } => resume.is_none() && all_projected(rows, project),
        Shape::InstantSeries { .. } => series_rows(query, rows, resume),
        _ => false,
    }
}

fn ordered_rows<'a>(
    query: &Query, def: &TableDef, rows: impl ExactSizeIterator<Item = &'a AdapterRow>, resume: Option<&Keyset>,
) -> bool {
    let (Shape::Rows { project, limit, order, after }, predicate) = (&query.shape, &query.predicate) else { return false };
    if rows.len() > effective_limit(*limit) || query.check_row_page(def, resume).is_err() { return false; }
    match materialized_w40_step::row_order(primary_order(predicate, order), hides_key(project, order)) {
        RowOrder::Storage => {
            let page = StoragePage::primary(predicate, order.first().is_some_and(|k| k.descending), after.as_ref(), resume);
            ordered_storage_rows(page, project, rows)
        }
        RowOrder::Unseen => unseen_rows(OrderedPage::new(predicate, order, after.as_ref()), order, project, rows, resume),
        RowOrder::Keyed => keyed_rows(OrderedPage::new(predicate, order, after.as_ref()), order, project, rows, resume),
    }
}

fn ordered_storage_rows<'a>(
    page: Option<StoragePage<'_>>, project: &Projection, mut rows: impl Iterator<Item = &'a AdapterRow>,
) -> bool {
    page.is_some_and(|mut page| rows.all(|r| projected(project, r)
        && page.push(&r.0.key.prefix, &r.0.key.suffix, r.0.valid.from())) && page.finish())
}

fn unseen_rows<'a>(
    page: Option<OrderedPage<'_>>, order: &[OrderKey], project: &Projection,
    rows: impl Iterator<Item = &'a AdapterRow>, resume: Option<&Keyset>,
) -> bool {
    let mut last = None;
    for row in rows {
        if !projected(project, row) { return false; }
        last = Some(&row.0);
    }
    page.is_some_and(|page| page.finish(resume))
        && resume.is_none_or(|key| last.is_some_and(|row| resume_ties(key, order, row)))
}

/// A hidden sort field still leaves the row identity and all retained ties visible.
fn resume_ties(key: &Keyset, order: &[OrderKey], row: &Row) -> bool {
    materialized_w40_step::visible_ties(
        matches!(key.0.get(order.len()), Some(Value::Id(id)) if id == &row.key.suffix),
        key.place(order).map(|place| place == row.key.prefix.as_slice()),
        key.valid_start(order).map(|start| start == row.valid.from()),
    )
}

/// An unprojected sort key is not available for a value comparison.
fn hides_key(project: &Projection, order: &[OrderKey]) -> bool {
    order.iter().any(|key| matches!(&key.column, Column::Field(name) if !project.keeps(name)))
}

fn keyed_rows<'a>(
    page: Option<OrderedPage<'_>>, order: &[OrderKey], project: &Projection,
    mut rows: impl Iterator<Item = &'a AdapterRow>, resume: Option<&Keyset>,
) -> bool {
    page.is_some_and(|mut page| rows.all(|r| projected(project, r)
        && page.push(Keyset::of(order, &r.0), &r.0.key.prefix, r.0.valid.from())) && page.finish(resume))
}

fn primary_rows(query: &Query, def: &TableDef, rows: &[AdapterRow], resume: Option<&Keyset>) -> bool {
    let Shape::PrimaryRows { after, project, limit, .. } = &query.shape else { return false };
    payload(rows, project, *limit) && query.check_row_page(def, resume).is_ok()
        && storage(rows, StoragePage::primary(&query.predicate, false, after.as_ref(), resume))
}

/// A reduction answers with groups, never with samples.
fn series_rows(query: &Query, rows: &[AdapterRow], resume: Option<&Keyset>) -> bool {
    let Shape::InstantSeries { ids, prefix, limit, after, direction, reduction: None } = &query.shape else { return false };
    let series = SeriesPage {
        direction,
        predicate: &query.predicate, ids, prefix: prefix.as_deref(), limit: *limit, after: after.as_ref(), edits: &query.staged.instant_series,
    };
    series.admits(rows.iter().map(|(r, _)| Sample {
        place: &r.key.prefix, id: &r.key.suffix, from: r.valid.from(), to: r.valid.to(), expires: r.expires,
    }), resume)
}

fn key<'a>((row, _): &'a AdapterRow, score: F64, table: Option<&'a TableName>) -> RankedHitKey<'a> {
    RankedHitKey { score, table, id: &row.key.suffix, place: &row.key.prefix, valid_from: row.valid.from() }
}

fn ranked_page(query: &Query, page: &RankedPage<AdapterRow, Bytes>, cut: Cut) -> bool {
    ranked_rows(query, page, cut, page.resume.as_ref())
}

fn ranked_rows(query: &Query, page: &RankedPage<AdapterRow, Bytes>, cut: Cut, resume: Option<&RankedCursor>) -> bool {
    let (selection, project, limit, after) = match &query.shape {
        Shape::Text { project, limit, after, .. } => (RankedSelection::Text, project, limit, after),
        Shape::Spatial { area, project, limit, after, .. } => (RankedSelection::Spatial(area), project, limit, after),
        Shape::Vector { within, project, limit, after, .. } => (RankedSelection::Vector(*within), project, limit, after),
        _ => return false,
    };
    selection.admits(*limit, after.as_ref(), page.rows.iter().map(|(row, score)| key(row, *score, None)), resume)
        && page.rows.iter().all(|(row, _)| origin(cut, &query.predicate, &query.staged, row) && projected(project, row))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::ValidTime;
    use rtdb_typed_model::query::{ReadFootprint, SpatialArea};

    #[test]
    fn hidden_sort_fields_preserve_identity_and_each_retained_tie() {
        use materialized_w40_step::visible_ties;
        assert!(visible_ties(true, None, None));
        assert!(visible_ties(true, Some(true), Some(true)));
        assert!(!visible_ties(false, None, None));
        assert!(!visible_ties(true, Some(false), None));
        assert!(!visible_ties(true, Some(true), Some(false)));
    }

    #[test]
    fn region_order_uses_place_only_to_break_an_id_tie_in_the_same_cell() {
        use materialized_w40_step::region_prefix;
        let hit = region_prefix(7, b"b", b"y");
        assert!(hit < region_prefix(8, b"a", b"x"));
        assert!(hit < region_prefix(7, b"a", b"z"));
        assert!(hit < region_prefix(7, b"c", b"y"));
    }

    #[test]
    fn region_prefixes_admit_equality_and_missing_bounds() {
        use materialized_w40_step::region_position;
        assert!(region_position(None, None));
        assert!(region_position(Some(false), Some(false)));
        assert!(!region_position(Some(true), None));
        assert!(!region_position(None, Some(true)));
    }

    #[test]
    fn spatial_distance_admission_orders_projected_prefixes_and_distinguishes_valid_slices() {
        let predicate = Predicate {
            table: TableName::new("app", "places").unwrap(),
            partition_in: [vec![1], vec![2]].into(), partition_prefixes: Default::default(),
            valid: rtdb_typed_model::filter::ValidSelect::All, filter: None,
        };
        let query = Query {
            predicate, staged: Staged::default(), section_after: None,
            shape: Shape::Spatial {
                index: "geo".into(), area: SpatialArea::Knn { lon: F64(0.0), lat: F64(0.0) },
                project: Projection::All, limit: 4, after: None,
            },
        };
        let hit = |id, place, from, position, score| {
            let row = Row {
                key: rtdb_schema::model::PrimaryKey { prefix: vec![place], suffix: vec![id] }, valid: ValidTime::new(from, Some(from + 10)).unwrap(),
                units: Default::default(), columns: Default::default(), expires: None,
            };
            ((row, AdapterOrigin::Committed { database: None, position }), F64(score))
        };
        let admits = |rows| ranked_page(&query, &RankedPage {
            rows, resume: None, meta: None,
            footprint: ReadFootprint::from(&query.predicate).carry_derived(|_| Bytes::new()),
        }, Cut::new([1; 16], 4));
        let older = hit(2, 2, 30, 2, 1.0);
        let newer = hit(2, 2, 20, 3, 1.0);
        assert!(admits(vec![older.clone(), newer.clone()]));
        assert!(!admits(vec![older.clone(), newer, older.clone()]));
        for lower in [hit(3, 2, 20, 3, 0.5), hit(1, 2, 20, 3, 1.0), hit(2, 1, 20, 3, 1.0)] {
            assert!(!admits(vec![older.clone(), lower]));
        }
    }
}
