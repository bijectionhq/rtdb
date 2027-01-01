//! Request-dependent evidence for a page. Callers project borrowed physical
//! identities and decide which payloads and staged origins they may disclose.
use rtdb_storage_encoding::MAX_ANSWER_ROWS;
use std::collections::BTreeSet;

use super::{
    JOIN_LEFT_ROWS, JoinCursor, JoinLeft, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, NEAREST_PER, Nearness,
    RankedCursor, RankedHitKey, RankedPageOrder, SpatialArea, VectorServed,
    answer_admission as bounds, fusion_score, valid_weights,
};
use rtdb_schema::model::{F64, TableName};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_admission_step;
use page_admission_step as step;

#[derive(Clone, Copy)]
pub enum Ranking {
    Text,
    SpatialDistance,
    Vector { near: Option<Nearness>, within: Option<F64> },
}

pub struct Component<'a> {
    pub table: &'a TableName,
    pub weight: F64,
    pub ranking: Ranking,
}

impl Component<'_> {
    fn answered(&self, report: Option<&VectorServed>) -> bool {
        match self.ranking {
            Ranking::Text | Ranking::SpatialDistance => step::leg_answered(false, report.map(|_| false)),
            Ranking::Vector { near, within } => step::leg_answered(true, report.map(|report| report.answers(near, within))),
        }
    }
}

#[derive(Clone, Copy)]
pub struct Hit<'a> {
    pub key: RankedHitKey<'a>,
    pub ranks: &'a [Option<u32>],
}

/// What the hits of one page have used up: each version, and each rank of each leg.
#[derive(Default)]
struct FusedSeen<'a> {
    identities: BTreeSet<(&'a TableName, &'a [u8], &'a [u8], i64)>,
    occupied: BTreeSet<(usize, u32)>,
}

impl<'a> FusedSeen<'a> {
    fn admits(&mut self, tables: &[&TableName], served: &[Option<VectorServed>], Hit { key, ranks }: Hit<'a>) -> bool {
        let Some(table) = key.table else { return false };
        let scored = key.score.0.is_finite() && key.score.0 >= 0.0;
        let fresh = self.identities.insert((table, key.place, key.id, key.valid_from));
        step::hit_shape(scored, fresh, step::any_ranked(ranks), ranks.len(), tables.len())
            && tables.iter().zip(served).zip(ranks).enumerate()
                .all(|(leg, ((source, report), rank))| self.admits_rank(leg, *source == table, report.as_ref(), *rank))
    }

    fn admits_rank(&mut self, leg: usize, same_table: bool, report: Option<&VectorServed>, rank: Option<u32>) -> bool {
        let Some(rank) = rank else { return true };
        let (examined, beyond) = step::population(report.map(|report| (report.examined, report.beyond)));
        let in_reach = bounds::fused_rank_in_window(rank, MAX_FUSE_WINDOW, examined, beyond, report.is_some());
        step::rank_admitted(same_table, self.occupied.insert((leg, rank)), in_reach)
    }
}

/// The part of fusion evidence available even to a decoder without the
/// original query. Repeated and columnar transports must agree here.
pub fn fused_rows<'a>(
    tables: &[&TableName], served: &[Option<VectorServed>],
    rows: impl IntoIterator<Item = Hit<'a>>,
) -> bool {
    let mut seen = FusedSeen::default();
    step::fused_width(tables.len(), served.len(), MAX_FUSE_COMPONENTS)
        && rows.into_iter().all(|hit| seen.admits(tables, served, hit))
}

pub struct Fusion<'a> {
    pub components: &'a [Component<'a>],
    pub limit: u32,
    pub after: Option<&'a RankedCursor>,
}

impl<'a> Fusion<'a> {
    /// Rank assignment and score are checked against the original components.
    /// The caller checks the selected payload once and the origin of every contributing leg.
    pub fn admits<R: 'a>(
        &self, rows: &'a [R], served: &[Option<VectorServed>], truncated: &[bool], resume: Option<&RankedCursor>,
        project: impl Fn(&'a R) -> Hit<'a>, origin: impl Fn(&R, usize) -> bool,
    ) -> bool {
        self.admits_header(rows.len(), served, truncated)
            && self.admits_reports(served, rows.iter().map(&project))
            && rows.iter().all(|row| self.admits_score(project(row), |leg| origin(row, leg)))
            && RankedPageOrder::Fused.admits_page(self.after, rows.iter().map(|row| project(row).key), resume)
    }

    fn admits_reports(&self, served: &[Option<VectorServed>], hits: impl Iterator<Item = Hit<'a>>) -> bool {
        let tables: Vec<_> = self.components.iter().map(|component| component.table).collect();
        fused_rows(&tables, served, hits)
            && self.components.iter().zip(served).all(|(component, report)| component.answered(report.as_ref()))
    }

    fn admits_header(&self, rows: usize, served: &[Option<VectorServed>], truncated: &[bool]) -> bool {
        let legs = self.components.len();
        let header = bounds::fused_page_header_valid(
            rows, RankedPageOrder::Fused.limit(self.limit), served.len(), truncated.len(), legs,
        );
        let weights = valid_weights(self.components.iter().map(|component| component.weight));
        step::fusion_ready(header, legs, served.len(), MAX_FUSE_COMPONENTS, weights)
    }

    fn admits_score(&self, hit: Hit<'_>, origin: impl Fn(usize) -> bool) -> bool {
        let terms = || self.components.iter().zip(hit.ranks).map(|(component, rank)| (component.weight, *rank));
        terms().enumerate().all(|(leg, (weight, rank))| match step::leg_settled(rank.is_some(), weight.0 > 0.0) {
            Some(settled) => settled,
            None => origin(leg),
        }) && fusion_score(terms()) == Some(hit.key.score)
    }
}

/// A join has one probe per left hit. A spatial probe can carry an inner
/// continuation only at the end of the page, while nearest probes are independent.
pub struct JoinPage<'a, R> {
    pub left_len: usize,
    pub left_resume: Option<&'a RankedCursor>,
    pub right: &'a [R],
    pub resume: Option<&'a JoinCursor>,
}

impl<'a, R> JoinPage<'a, R> {
    pub fn spatial(
        &self, after: Option<&JoinCursor>, limit: u32,
        admit_left: impl FnOnce(Option<&JoinLeft>) -> Option<u32>,
        side: impl Fn(&'a R) -> (usize, Option<&'a RankedCursor>),
        admits: impl FnMut(&R, Option<&RankedCursor>) -> bool,
    ) -> bool {
        // Only a page boundary supplies an end position for ordinary left
        // admission. Within a page the cursor repeats its starting position.
        let boundary = step::boundary_step(self.resume.map(|c| (c.skip, c.right.is_some(), c.left.as_ref())));
        let Some(rows) = step::probe_header(admit_left(boundary), JOIN_LEFT_ROWS, self.right.len()) else { return false };
        let Some((pairs, pending, last_nonempty)) = self.probes(after, limit, side, admits) else { return false };
        bounds::spatial_join_page_bounds(
            limit, MAX_ANSWER_ROWS, self.left_resume.is_some(), self.left_len, self.right.len(),
            rows, pairs, last_nonempty,
        ) && JoinCursor::admits_progress(rows, after, self.resume, pending, self.right.len(), pairs, limit)
    }

    fn probes(
        &self, after: Option<&JoinCursor>, limit: u32,
        side: impl Fn(&'a R) -> (usize, Option<&'a RankedCursor>),
        mut admits: impl FnMut(&R, Option<&RankedCursor>) -> bool,
    ) -> Option<(usize, Option<&'a RankedCursor>, bool)> {
        let mut pairs = 0usize;
        let mut pending = None;
        let mut last_nonempty = false;
        let mut prior = after.and_then(|c| c.right.as_ref());
        for right in self.right {
            let (size, resume) = side(right);
            (pairs, last_nonempty) = step::probe_total(pending.is_some(), pairs, size, limit)?;
            if !admits(right, prior.take()) { return None; }
            pending = resume;
        }
        Some((pairs, pending, last_nonempty))
    }

    pub fn nearest(&self, after: Option<&JoinCursor>, exact: bool, limit: u32, per: u32, radius: Option<F64>) -> bool {
        let clean = |c: &JoinCursor| bounds::nearest_cursor_clean(c.skip, c.right.is_some());
        bounds::admits_nearest_join_bounds(
            exact, limit, JOIN_LEFT_ROWS, per, NEAREST_PER, radius.is_none_or(|r| step::radius_admitted(r.0.is_finite(), r.0 >= 0.0)),
            self.left_len, self.right.len(),
        ) && step::nearest_continues(
            self.left_resume.is_some(), after.map(clean), self.resume.map(|next| (clean(next), next.left.is_some())),
        )
    }
}

/// A query's effective distance ceiling applies to continuations as well as visible hits.
pub enum RankedSelection<'a> {
    Text,
    Vector(Option<F64>),
    Spatial(&'a SpatialArea),
}

impl RankedSelection<'_> {
    pub fn admits<'a>(
        self, limit: u32, after: Option<&'a RankedCursor>,
        rows: impl ExactSizeIterator<Item = RankedHitKey<'a>>, resume: Option<&RankedCursor>,
    ) -> bool {
        let (order, ceiling) = self.order();
        let cursor_beyond = after.into_iter().chain(resume).any(|cursor| cursor.position.score.0 > ceiling);
        if !step::page_fits(rows.len(), order.limit(limit), cursor_beyond) { return false; }
        let mut inside = true;
        order.admits_page(after, rows.inspect(|hit| inside &= hit.score.0 <= ceiling), resume) && inside
    }

    /// The order of a page and the greatest score that it may show.
    fn order(self) -> (RankedPageOrder, f64) {
        match self {
            Self::Text => (RankedPageOrder::Text, f64::INFINITY),
            Self::Vector(within) => (RankedPageOrder::Vector, within.map_or(2.0, |distance| distance.0)),
            Self::Spatial(area) => (RankedPageOrder::spatial(area), spatial_ceiling(area)),
        }
    }
}

fn spatial_ceiling(area: &SpatialArea) -> f64 {
    match area {
        SpatialArea::Within { .. } | SpatialArea::CoveredByBox { .. } | SpatialArea::Intersects { .. } => 0.0,
        SpatialArea::Near { radius_m, .. } | SpatialArea::NearGeometry { radius_m: Some(radius_m), .. } => radius_m.0,
        SpatialArea::Knn { .. } | SpatialArea::NearGeometry { radius_m: None, .. } => f64::INFINITY,
    }
}

/// The operation determines the result domain even without a table description.
/// The query planner checks the input column types against the schema.
fn operation(measure: &super::Measure) -> super::group_limits::Operation {
    use super::{Measure, group_limits::Operation};
    match measure {
        Measure::Count => Operation::Count,
        Measure::Sum(_) => Operation::Sum,
        Measure::Min(_) | Measure::Max(_) => Operation::Extreme,
    }
}

fn scalar(value: &super::Value) -> super::group_limits::Term {
    use super::{Value, group_limits::Term};
    match value {
        Value::Int64(n) => super::group_limits::integer_term(*n),
        Value::Float64(_) => Term::Float,
        Value::Null => Term::Null,
        other => if super::tuple_expr::in_order(other).is_ok() { Term::Ordered } else { Term::Unordered },
    }
}

/// A rounded floating subtotal cannot be merged. Integer sums stay wide until
/// the last page. An empty subtotal is represented by a null scalar.
pub fn mergeable(measure: &super::Measure, term: &super::MeasureFragment) -> bool {
    let kind = match term {
        super::MeasureFragment::IntegerSum(_) => super::group_limits::Term::Wide,
        super::MeasureFragment::Value(value) => scalar(value),
    };
    super::group_limits::accepts(operation(measure), kind, true)
}

pub fn groups(
    width: usize, measures: &[super::Measure], groups: &[super::Group], values: impl Fn(&[rtdb_schema::model::Value]) -> bool,
) -> bool {
    groups.iter().all(|group| completed_group(width, measures, group, &values))
        && groups.is_sorted_by(|left, right| super::tuple_expr::compare_key(&left.key, &right.key).is_lt())
}

fn completed_group(
    width: usize, measures: &[super::Measure], group: &super::Group, values: &impl Fn(&[super::Value]) -> bool,
) -> bool {
    step::group_shape(group.key.len(), group.measures.len(), width, measures.len())
        && values(&group.key) && values(&group.measures)
        && measures.iter().zip(&group.measures).all(|(measure, value)| {
            super::group_limits::accepts(operation(measure), scalar(value), false)
        })
}

pub fn fragments(
    width: usize, measures: &[super::Measure], groups: &[super::GroupFragment], values: impl Fn(&[rtdb_schema::model::Value]) -> bool,
) -> bool {
    groups.iter().all(|group| partial_group(width, measures, group, &values))
        && groups.is_sorted_by(|left, right| super::tuple_expr::compare_key(&left.key, &right.key).is_lt())
}

fn partial_group(
    width: usize, measures: &[super::Measure], group: &super::GroupFragment, values: &impl Fn(&[super::Value]) -> bool,
) -> bool {
    step::group_shape(group.key.len(), group.measures.len(), width, measures.len()) && values(&group.key)
        && measures.iter().zip(&group.measures).all(|(measure, term)| visible_term(measure, term, values))
}

fn visible_term(
    measure: &super::Measure, term: &super::MeasureFragment, values: &impl Fn(&[super::Value]) -> bool,
) -> bool {
    let fits = mergeable(measure, term);
    let scalar = match term {
        super::MeasureFragment::Value(value) if fits => Some(values(std::slice::from_ref(value))),
        super::MeasureFragment::Value(_) | super::MeasureFragment::IntegerSum(_) => None,
    };
    step::fragment_visible(fits, scalar)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_distance_bound_applies_to_the_only_visible_hit_too() {
        let hit = RankedHitKey { score: F64(1.0), table: None, place: b"a", id: b"x", valid_from: 1 };
        let admits = |distance| RankedSelection::Vector(Some(F64(distance))).admits(1, None, [hit].into_iter(), None);
        assert!(admits(1.0));
        assert!(!admits(0.9));
        let near = SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(0.5) };
        assert!(!RankedSelection::Spatial(&near).admits(1, None, [hit].into_iter(), None));
        for (radius_m, expected) in [(Some(F64(0.5)), false), (Some(F64(1.0)), true), (None, true)] {
            let area = SpatialArea::NearGeometry { wkb: Vec::new(), radius_m };
            assert_eq!(RankedSelection::Spatial(&area).admits(1, None, [hit].into_iter(), None), expected);
        }
    }

    #[test]
    fn groups_check_order_arity_and_the_host_value_boundary() {
        use rtdb_schema::model::Value;
        use crate::query::{Group, GroupFragment, Measure, MeasureFragment};
        let group = |n| Group { key: vec![Value::Int64(n)], measures: vec![Value::Int64(8)] };
        for n in [i64::MIN, -1, 0, i64::MAX] {
            let term = MeasureFragment::Value(Value::Int64(n));
            assert_eq!(mergeable(&Measure::Count, &term), n >= 0);
            assert!(!mergeable(&Measure::Sum("n".into()), &term));
            assert!(mergeable(&Measure::Min("n".into()), &term));
        }
        assert!(groups(1, &[Measure::Count], &[group(1), group(2)], |_| true));
        assert!(!groups(1, &[Measure::Count], &[group(1), group(1)], |_| true));
        assert!(!groups(1, &[Measure::Count, Measure::Count], &[group(1)], |_| true));
        assert!(!groups(1, &[Measure::Count], &[group(1)], |v| v != [Value::Int64(8)]));
        let partial = GroupFragment { key: vec![], measures: vec![MeasureFragment::IntegerSum(i128::MAX)] };
        assert!(!fragments(0, &[Measure::Count], std::slice::from_ref(&partial), |_| true));
        assert!(fragments(0, &[Measure::Sum("n".into())], &[partial], |v| v.is_empty()));
        let decimal = |scale, unscaled| Group {
            key: vec![Value::Decimal { scale, unscaled }], measures: vec![Value::Int64(1)],
        };
        assert!(!groups(1, &[Measure::Count], &[decimal(1, 20), decimal(2, 200)], |_| true));
        assert!(groups(1, &[Measure::Count], &[decimal(2, 150), decimal(1, 20)], |_| true));
    }

    #[test]
    fn one_version_per_fusion_and_one_hit_per_component_rank() {
        let table = TableName::new("app", "docs").unwrap();
        let other = TableName::new("app", "archive").unwrap();
        let tables = [&table, &other];
        let first = Hit {
            key: RankedHitKey { score: F64(1.0), table: Some(&table), place: b"a", id: b"x", valid_from: 1 },
            ranks: &[Some(1), None],
        };
        let second = Hit { key: RankedHitKey { id: b"y", ..first.key }, ..first };
        let next = Hit { ranks: &[Some(2), None], ..second };
        let reports = [None, None];
        assert!(fused_rows(&tables, &reports, [first, next]));
        assert!(!fused_rows(&tables, &reports, [first, second]));
        assert!(!fused_rows(&tables, &reports, [first, Hit { ranks: next.ranks, ..first }]));
        assert!(!fused_rows(&tables, &reports, [Hit { ranks: &[None, Some(1)], ..first }]));
        let components = [
            Component { table: &table, weight: F64(61.0), ranking: Ranking::SpatialDistance },
            Component { table: &other, weight: F64(1.0), ranking: Ranking::Text },
        ];
        let query = Fusion { components: &components, limit: 3, after: None };
        let rows = [first];
        assert!(query.admits(&rows, &reports, &[false; 2], None, |hit| *hit, |_, i| i == 0));
        let vector = VectorServed {
            mode: Nearness::Exact, route: crate::query::VectorRoute::Flat, exact: true,
            examined: 1, beyond: 0, bound: F64(2.0), after_approximate: false,
        };
        assert!(!query.admits(&rows, &[Some(vector), None], &[false; 2], None, |hit| *hit, |_, _| true));
        assert!(!query.admits(&rows, &reports, &[false; 2], None, |hit| *hit, |_, _| false));
        let bad = [Hit { key: RankedHitKey { score: F64(0.1), ..first.key }, ..first }];
        assert!(!query.admits(&bad, &reports, &[false; 2], None, |hit| *hit, |_, _| true));
    }
}
