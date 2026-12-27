//! Native projections of decoded rows for the same typed page rules used by
//! columnar consumers. This layer never reparses the Arrow stream.
use bytes::Bytes;
use rtdb_typed::{
    count_contributors,
    filter::{Keyset, Predicate},
    instant,
    model::{F64, TableDef, TableName},
    query::{
        AggregateFragment, Answer, FirstExpiry, FuseRank, Projection, Query, RankedHitKey, RankedPage, Shape, Staged,
        effective_limit, page_admission::{self, Component, Fusion, Hit, JoinPage, RankedSelection, Ranking},
        row_admission::{OrderedPage, StoragePage}, row_admission_step, series_admission::{Sample, SeriesPage},
    },
    read::{AdapterOrigin, AdapterRow, primary_order},
};
use rtdb_value::coord::Cut;
use rtdb_wire::status::Status;

use super::{Slot, invalid};
use crate::typed::DecodedAnswer;

impl Slot<'_> {
    /// Called after `answer` on a slot that has materialized its rows.
    pub(super) fn materialized(&self, decoded: &DecodedAnswer) -> Result<(), Status> {
        let (query, def, cut) = (self.request, self.def.as_ref(), self.cut);
        let selected = &query.predicate;
        let valid = match (&query.shape, &decoded.answer) {
            (Shape::Rows { .. } | Shape::PrimaryRows { .. } | Shape::UnitRows { .. } | Shape::InstantSeries { .. }
                | Shape::StrictScan { .. }, Answer::Rows { rows, resume }) =>
                row_page(query, def, rows, resume.as_ref(), cut),
            (Shape::Rows { .. } | Shape::StrictScan { .. }, Answer::SectionRows { rows, .. }) =>
                row_page(query, def, rows, None, cut),
            (Shape::Aggregate { group_by, measures } | Shape::CompleteGroups { group_by, measures }, Answer::Groups(groups)) =>
                page_admission::groups(group_by.len(), measures, groups, |_| true),
            (Shape::Aggregate { group_by, measures }, Answer::SectionAggregate { fragment: AggregateFragment::Groups(groups), .. }) =>
                page_admission::fragments(group_by.len(), measures, groups, |_| true),
            (Shape::InstantSeries { reduction: Some(plan), .. }, Answer::Groups(groups)) => plan.admits(groups),
            (Shape::LiveMin { .. }, Answer::Groups(groups)) =>
                matches!(groups.as_slice(), [one] if one.key.is_empty() && one.measures.len() == 1),
            (Shape::CountContributors(request), Answer::Count(count)
                | Answer::SectionAggregate { fragment: AggregateFragment::Count(count), .. }) =>
                decoded.count_contributors.as_ref().is_some_and(|page| {
                    count_contributors::admits_page(*count, request.after.as_ref(), &page.contributors, page.next.as_ref(),
                        |c| (rtdb_value::place::row_key(&c.place, &c.id), c.valid.from()))
                        && page.contributors.iter().all(|c| selected.admits_place(&c.place)
                            && c.columns.keys().all(|column| request.columns.contains(column))
                            && c.occurrence.as_ref().is_none_or(|o| committed(cut, o.database, o.position)))
                }),
            (Shape::Total { .. }, Answer::Total { count, sums }) =>
                row_admission_step::total_answer_valid(*count, sums.iter().all(|s| *s == 0)),
            (Shape::FirstExpiry { after, through }, Answer::FirstExpiry(expiry)) =>
                page_admission::expiry_window(*after, *through, match expiry {
                    FirstExpiry::At(at) => Some(*at),
                    FirstExpiry::Absent => None,
                    FirstExpiry::Unknown { not_before, .. } => *not_before,
                }),
            (Shape::Describe, Answer::Described(description)) => &description.def == def,
            (Shape::Text { .. } | Shape::Spatial { .. }, Answer::Ranked(page))
                | (Shape::Vector { .. }, Answer::Nearest { page, .. }) => ranked_page(query, page, cut),
            (Shape::Fuse { components, limit, after }, Answer::Fused { page, served, truncated, .. }) => {
                let legs: Vec<_> = components.iter().map(|leg| Component {
                    table: &leg.predicate.table, weight: leg.weight,
                    ranking: match &leg.rank {
                        FuseRank::Text { .. } => Ranking::Text,
                        FuseRank::Spatial { .. } => Ranking::SpatialDistance,
                        FuseRank::Vector { near, within, .. } => Ranking::Vector { near: *near, within: *within },
                    },
                }).collect();
                let fusion = Fusion { components: &legs, limit: *limit, after: after.as_ref() };
                let projections = Projection::fused_by_table(components.iter().map(|c| (&c.predicate.table, &c.project)));
                if !page.rows.iter().all(|(hit, _)| projections.get(&hit.table).is_some_and(|p| projected(p, &hit.row))) {
                    return Err(invalid("RTDB returned a fused hit outside its source projection"));
                }
                fusion.admits(&page.rows, served, truncated, page.resume.as_ref(),
                    |(hit, score)| Hit { key: key(&hit.row, *score, Some(&hit.table)), ranks: &hit.ranks },
                    |(hit, _), n| components.get(n).is_some_and(|leg| origin(cut, &leg.predicate, &leg.staged, &hit.row)),
                )
            }
            (Shape::SpatialJoin { area, limit, after, right: side, .. }, Answer::Joined { left, right, right_def, resume }) => {
                let join = JoinPage { left_len: left.rows.len(), left_resume: left.resume.as_ref(), right, resume: resume.as_ref() };
                query.check_join(def, right_def).is_ok()
                    && query.join_left().is_ok_and(|q| ranked_page(&q, left, cut))
                    && join.spatial(area, after.as_ref(), *limit, |p| (p.rows.len(), p.resume.as_ref()),
                        |p, _| p.rows.iter().all(|(r, _)| origin(cut, &side.predicate, &side.staged, r) && projected(&side.project, r)))
            }
            (Shape::NearestJoin { after, per, radius_m, right: side, .. }, Answer::Joined { left, right, right_def, resume }) => {
                let join = JoinPage { left_len: left.rows.len(), left_resume: left.resume.as_ref(), right, resume: resume.as_ref() };
                query.check_nearest(def, right_def).is_ok() && query.nearest_left().is_ok_and(|q| {
                    let limit = match &q.shape {
                        Shape::Text { limit, .. } | Shape::Spatial { limit, .. } | Shape::Vector { limit, .. } => *limit,
                        _ => return false,
                    };
                    ranked_page(&q, left, cut) && join.nearest(after.as_ref(), true, limit, *per, *radius_m)
                }) && right.iter().all(|p| p.rows.len() <= *per as usize && p.rows.iter().all(|(r, score)| {
                    origin(cut, &side.predicate, &side.staged, r) && projected(&side.project, r)
                        && score.0 >= 0.0 && score.0 <= radius_m.0
                }))
            }
            (Shape::Count | Shape::CompleteCount, Answer::Count(_))
                | (Shape::Count, Answer::SectionAggregate { fragment: AggregateFragment::Count(_), .. })
                | (Shape::EmptyRange { .. }, Answer::EmptyRange { .. }) => true,
            _ => false,
        };
        if !valid { return Err(invalid("the rows do not answer the request at this cut")); }
        Ok(())
    }
}

fn committed(cut: Cut, database: Option<[u8; 16]>, position: u64) -> bool {
    position > 0 && (database.is_some_and(|id| id != cut.database_id()) || position <= cut.position())
}

fn origin(cut: Cut, predicate: &Predicate, staged: &Staged, (row, source): &AdapterRow) -> bool {
    if !predicate.admits_place(&row.place) { return false; }
    let series = instant::Edit::deciding(&staged.instant_series, &predicate.table, &row.place, &row.id, row.valid.from());
    match source {
        AdapterOrigin::Committed { database, position } =>
            committed(cut, *database, *position) && series.is_none() && (staged.is_empty() || !staged.edits(&row.key())),
        AdapterOrigin::Staged => matches!(series, Some(instant::Op::Put(_))) || staged.changes().any(|(_, changed)| {
            changed.is_some_and(|original| original.place == row.place && original.id == row.id
                && original.valid == row.valid && original.expires == row.expires && original.units == row.units
                && row.columns.iter().all(|(name, value)| original.columns.get(name).map_or_else(|| value.is_null(), |sent| sent == value)))
        }),
    }
}

fn projected(project: &Projection, (row, _): &AdapterRow) -> bool {
    row.columns.keys().all(|name| project.keeps(name))
}

fn row_page(query: &Query, def: &TableDef, rows: &[AdapterRow], resume: Option<&Keyset>, cut: Cut) -> bool {
    let predicate = &query.predicate;
    if !rows.iter().all(|r| origin(cut, predicate, &query.staged, r)) { return false; }
    let storage = |page: Option<StoragePage<'_>>| page.is_some_and(|mut page| {
        rows.iter().all(|(row, _)| page.push(&row.place, &row.id, row.valid.from())) && page.finish()
    });
    let payload = |project: &Projection, limit| rows.len() <= effective_limit(limit) && rows.iter().all(|r| projected(project, r));
    match &query.shape {
        Shape::Rows { project, limit, order, after } => {
            if !payload(project, *limit) || query.check_row_page(def, resume).is_err() { return false; }
            if primary_order(predicate, order) {
                return storage(StoragePage::primary(predicate, order.first().is_some_and(|k| k.descending), after.as_ref(), resume));
            }
            // An unprojected sort key is not available for a value comparison.
            if order.iter().any(|key| matches!(&key.column, rtdb_typed::filter::Column::Field(name) if !project.keeps(name))) {
                return true;
            }
            let Some(mut page) = OrderedPage::new(predicate, order, after.as_ref()) else { return false };
            rows.iter().all(|(r, _)| page.push(Keyset::of(order, r), &r.place, r.valid.from())) && page.finish(resume)
        }
        Shape::PrimaryRows { after, project, limit, .. } => payload(project, *limit)
            && query.check_row_page(def, resume).is_ok() && storage(StoragePage::primary(predicate, false, after.as_ref(), resume)),
        Shape::UnitRows { after, project, limit } =>
            rows.iter().all(|r| projected(project, r)) && storage(StoragePage::unit(predicate, *limit, after.as_ref(), resume)),
        Shape::StrictScan { project, .. } => resume.is_none() && rows.iter().all(|r| projected(project, r)),
        Shape::InstantSeries { ids, prefix, limit, after, direction, reduction } => {
            if reduction.is_some() { return false; }
            let series = SeriesPage {
                direction,
                predicate, ids, prefix: prefix.as_deref(), limit: *limit, after: after.as_ref(), edits: &query.staged.instant_series,
            };
            series.admits(rows.iter().map(|(r, _)| Sample {
                place: &r.place, id: &r.id, from: r.valid.from(), to: r.valid.to(), expires: r.expires,
            }), resume)
        }
        _ => false,
    }
}

fn key<'a>((row, _): &'a AdapterRow, score: F64, table: Option<&'a TableName>) -> RankedHitKey<'a> {
    RankedHitKey { score, table, id: &row.id, place: &row.place, valid_from: row.valid.from() }
}

fn ranked_page(query: &Query, page: &RankedPage<AdapterRow, Bytes>, cut: Cut) -> bool {
    let (selection, project, limit, after) = match &query.shape {
        Shape::Text { project, limit, after, .. } => (RankedSelection::Text, project, limit, after),
        Shape::Spatial { area, project, limit, after, .. } => (RankedSelection::Spatial(area), project, limit, after),
        Shape::Vector { within, project, limit, after, .. } => (RankedSelection::Vector(*within), project, limit, after),
        _ => return false,
    };
    selection.admits(*limit, after.as_ref(), page.rows.iter().map(|(row, score)| key(row, *score, None)), page.resume.as_ref())
        && page.rows.iter().all(|(row, _)| origin(cut, &query.predicate, &query.staged, row) && projected(project, row))
}
