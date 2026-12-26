//! Request-dependent evidence for a page. Callers project borrowed physical
//! identities and decide which payloads and staged origins they may disclose.
use std::collections::BTreeSet;

use super::{
    JOIN_LEFT_ROWS, JoinCursor, MAX_FUSE_COMPONENTS, MAX_FUSE_WINDOW, NEAREST_PER, Nearness,
    RankedCursor, RankedHitKey, RankedPageOrder, SpatialArea, VectorServed,
    answer_admission as bounds, fusion_score, valid_weights,
};
use crate::model::{F64, MAX_ANSWER_ROWS, TableName};

#[derive(Clone, Copy)]
pub enum Ranking {
    Text,
    Vector { near: Option<Nearness>, within: Option<F64> },
}

pub struct Component<'a> {
    pub table: &'a TableName,
    pub weight: F64,
    pub ranking: Ranking,
}

#[derive(Clone, Copy)]
pub struct Hit<'a> {
    pub key: RankedHitKey<'a>,
    pub ranks: &'a [Option<u32>],
}

/// The part of fusion evidence available even to a decoder without the
/// original query. Repeated and columnar transports must agree here.
pub fn fused_rows<'a>(
    tables: &[&TableName], served: &[Option<VectorServed>],
    rows: impl IntoIterator<Item = Hit<'a>>,
) -> bool {
    if !(2..=MAX_FUSE_COMPONENTS).contains(&tables.len()) || tables.len() != served.len() {
        return false;
    }
    let mut identities = BTreeSet::new();
    let mut occupied = BTreeSet::new();
    for Hit { key, ranks } in rows {
        let Some(table) = key.table else { return false };
        if !key.score.0.is_finite() || key.score.0 < 0.0
            || !identities.insert((table, key.place, key.id, key.valid_from))
            || ranks.len() != tables.len() || ranks.iter().all(Option::is_none)
        { return false; }
        for (index, ((source, report), rank)) in tables.iter().zip(served).zip(ranks).enumerate() {
            let Some(rank) = *rank else { continue };
            let (examined, beyond) = report.as_ref().map_or((0, 0), |r| (r.examined, r.beyond));
            if *source != table || !occupied.insert((index, rank))
                || !bounds::fused_rank_in_window(rank, MAX_FUSE_WINDOW, examined, beyond, report.is_some())
            { return false; }
        }
    }
    true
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
        if !bounds::fused_page_header_valid(
            rows.len(), RankedPageOrder::Fused.limit(self.limit), served.len(), truncated.len(), self.components.len(),
        ) || !(2..=MAX_FUSE_COMPONENTS).contains(&self.components.len())
            || !valid_weights(self.components.iter().map(|component| component.weight))
        { return false; }
        let tables: Vec<_> = self.components.iter().map(|c| c.table).collect();
        if !fused_rows(&tables, served, rows.iter().map(&project)) { return false; }
        for (component, report) in self.components.iter().zip(served) {
            match (component.ranking, report) {
                (Ranking::Text, None) => {}
                (Ranking::Vector { near, within }, Some(report)) if report.answers(near, within) => {}
                _ => return false,
            }
        }
        for row in rows {
            let hit = project(row);
            let terms = || self.components.iter().zip(hit.ranks).map(|(c, rank)| (c.weight, *rank));
            if !terms().enumerate().all(|(index, (weight, rank))|
                rank.is_none() || (weight.0 > 0.0 && origin(row, index)))
                || fusion_score(terms()) != Some(hit.key.score)
            { return false; }
        }
        RankedPageOrder::Fused.admits_page(self.after, rows.iter().map(|row| project(row).key), resume)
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
        &self, area: &SpatialArea, after: Option<&JoinCursor>, limit: u32,
        side: impl Fn(&'a R) -> (usize, Option<&'a RankedCursor>),
        admits: impl Fn(&R, Option<&RankedCursor>) -> bool,
    ) -> bool {
        if self.right.len() > JOIN_LEFT_ROWS as usize { return false; }
        let mut pairs = 0usize;
        let mut pending = None;
        let mut last_nonempty = false;
        let mut prior = after.and_then(|c| c.right.as_ref());
        for right in self.right {
            if pending.is_some() { return false; }
            let (size, resume) = side(right);
            let Some(count) = pairs.checked_add(size) else { return false };
            if count > limit as usize || !admits(right, prior.take()) { return false; }
            pairs = count;
            last_nonempty = size != 0;
            pending = resume;
        }
        bounds::spatial_join_page_bounds(
            limit, MAX_ANSWER_ROWS, self.left_resume.is_some(), self.left_len, self.right.len(),
            JOIN_LEFT_ROWS, pairs, last_nonempty,
        ) && JoinCursor::admits_progress(area, after, self.resume, pending, self.right.len(), pairs, limit)
    }

    pub fn nearest(&self, after: Option<&JoinCursor>, exact: bool, limit: u32, per: u32, radius: F64) -> bool {
        let clean = |c: &JoinCursor| bounds::nearest_cursor_clean(c.skip, c.right.is_some());
        bounds::admits_nearest_join_bounds(
            exact, limit, JOIN_LEFT_ROWS, per, NEAREST_PER, radius.0.is_finite() && radius.0 >= 0.0,
            self.left_len, self.right.len(),
        ) && self.left_resume.is_none() && after.is_none_or(clean)
            && self.resume.is_none_or(|next| clean(next) && next.left.is_some())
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
        let (order, ceiling) = match self {
            Self::Text => (RankedPageOrder::Text, f64::INFINITY),
            Self::Vector(within) => (RankedPageOrder::Vector, within.map_or(2.0, |distance| distance.0)),
            Self::Spatial(area) => (RankedPageOrder::spatial(area), match area {
                SpatialArea::Within { .. } | SpatialArea::Intersects { .. } => 0.0,
                SpatialArea::Near { radius_m, .. } => radius_m.0,
                SpatialArea::Knn { .. } => f64::INFINITY,
            }),
        };
        if rows.len() > order.limit(limit)
            || after.into_iter().chain(resume).any(|cursor| cursor.position.score.0 > ceiling)
        { return false; }
        let mut inside = true;
        order.admits_page(after, rows.inspect(|hit| inside &= hit.score.0 <= ceiling), resume) && inside
    }
}

pub fn groups(width: usize, measures: usize, groups: &[super::Group], values: impl Fn(&[crate::model::Value]) -> bool) -> bool {
    groups.iter().all(|group| {
        group.key.len() == width && group.measures.len() == measures && values(&group.key) && values(&group.measures)
    }) && groups.is_sorted_by(|left, right| left.key < right.key)
}

pub fn fragments(
    width: usize, measures: usize, groups: &[super::GroupFragment], values: impl Fn(&[crate::model::Value]) -> bool,
) -> bool {
    groups.iter().all(|group| {
        group.key.len() == width && group.measures.len() == measures && values(&group.key)
            && group.measures.iter().all(|measure| match measure {
                super::MeasureFragment::Value(value) => values(std::slice::from_ref(value)),
                super::MeasureFragment::IntegerSum(_) => true,
            })
    }) && groups.is_sorted_by(|left, right| left.key < right.key)
}

pub fn expiry_window(after: i64, through: Option<i64>, observed: Option<i64>) -> bool {
    through.is_none_or(|end| after < end)
        && observed.is_none_or(|at| after < at && through.is_none_or(|end| at <= end))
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
    }

    #[test]
    fn groups_check_order_arity_and_the_host_value_boundary() {
        use crate::{model::Value, query::{Group, GroupFragment, MeasureFragment}};
        let group = |n| Group { key: vec![Value::Int64(n)], measures: vec![Value::Int64(8)] };
        assert!(groups(1, 1, &[group(1), group(2)], |_| true));
        assert!(!groups(1, 1, &[group(1), group(1)], |_| true));
        assert!(!groups(1, 2, &[group(1)], |_| true));
        assert!(!groups(1, 1, &[group(1)], |v| v != [Value::Int64(8)]));
        let partial = GroupFragment { key: vec![], measures: vec![MeasureFragment::IntegerSum(i128::MAX)] };
        assert!(fragments(0, 1, &[partial], |v| v.is_empty()));
        assert!(expiry_window(1, Some(2), Some(2)));
        assert!(!expiry_window(1, Some(2), Some(1)));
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
            Component { table: &table, weight: F64(61.0), ranking: Ranking::Text },
            Component { table: &other, weight: F64(1.0), ranking: Ranking::Text },
        ];
        let query = Fusion { components: &components, limit: 3, after: None };
        let rows = [first];
        assert!(query.admits(&rows, &reports, &[false; 2], None, |hit| *hit, |_, i| i == 0));
        assert!(!query.admits(&rows, &reports, &[false; 2], None, |hit| *hit, |_, _| false));
        let bad = [Hit { key: RankedHitKey { score: F64(0.1), ..first.key }, ..first }];
        assert!(!query.admits(&bad, &reports, &[false; 2], None, |hit| *hit, |_, _| true));
    }
}
