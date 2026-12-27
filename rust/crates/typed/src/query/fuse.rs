//! Weighted reciprocal-rank fusion at one authorized cut.
//!
//! A vector component's distance ceiling bounds every hit of its table: a row it would exclude, or one without a
//! stored vector, cannot enter the fusion through another component. Each component still ranks its own top 128
//! before that bound applies, and reports `truncated` when its ranking continued past that depth.

#[path = "fuse_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fuse_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod fuse_w34_step;
use fuse_step as step;

use std::collections::BTreeMap;

use rtdb_value::{error::{Anomaly, ConflictKind, Kind, Result}};
use serde::{Deserialize, Serialize};

use crate::workspace;
use rtdb_budget::admission::Admission;
use super::{Answer, Nearness, Projection, Query, RankedPage, RankedPageOrder, ReadFootprint, Shape, SpatialArea, Staged};
use crate::{filter::Predicate, model::{F32, F64, Row, TableName}};
use rtdb_index::router::cosine_distance;

pub const MAX_FUSE_COMPONENTS: usize = 32;
/// The depth of every component's ranking, whatever the fused limit or page.
pub const MAX_FUSE_WINDOW: u32 = super::ranked::MAX_RANKED_HITS as u32;
const RANK_OFFSET: f64 = 60.0;

/// Every component occupies a report slot, including text and spatial legs without vector service.
pub fn checked_fused_report_bytes(served: &[Option<super::VectorServed>], truncated: &[bool]) -> Option<u64> {
    let bytes = step::report_bytes(std::mem::size_of_val(served), std::mem::size_of_val(truncated))?;
    u64::try_from(bytes).ok()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FuseRank {
    Text { index: String, query: String },
    Vector {
        index: String, vector: Vec<F32>, near: Option<Nearness>,
        #[serde(default)]
        within: Option<F64>,
    },
    /// Distance order only. A radius restricts this window alone.
    Spatial { index: String, area: SpatialArea },
}

impl FuseRank {
    pub fn index(&self) -> &str {
        match self {
            Self::Text { index, .. } | Self::Vector { index, .. } | Self::Spatial { index, .. } => index,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FuseComponent {
    pub predicate: Predicate,
    /// Output required on hits of this table, after merging full windows.
    pub project: Projection,
    pub rank: FuseRank,
    pub weight: F64,
    pub staged: Staged,
}

impl FuseComponent {
    fn query(&self) -> Query {
        let project = Projection::All;
        let limit = MAX_FUSE_WINDOW;
        let shape = match &self.rank {
            FuseRank::Text { index, query } => Shape::Text {
                index: index.clone(), query: query.clone(), project, limit, after: None,
            },
            FuseRank::Spatial { index, area } => Shape::Spatial {
                index: index.clone(), area: area.clone(), project, limit, after: None,
            },
            FuseRank::Vector { index, vector, near, within } => Shape::Vector {
                index: index.clone(), vector: vector.clone(), near: *near, project, limit, after: None, within: *within,
            },
        };
        Query { predicate: self.predicate.clone(), shape, staged: self.staged.clone(), section_after: None }
    }
}

/// Every component ceiling applies to all hits of the same physical table,
/// even if this row did not enter the vector window. A row without a vector meets none, and one whose vector has no distance
/// to the probe is refused.
pub(crate) fn meets_ceiling(
    row: &Row, column: &str, probe: impl ExactSizeIterator<Item = f32>, within: F64,
) -> Result<bool> {
    let Some(crate::model::Value::Vector(stored)) = row.columns.get(column) else { return Ok(false) };
    let (components, dimensions) = (|| stored.iter().map(|value| value.0), probe.len());
    let distance = cosine_distance(components(), probe)
        .ok_or_else(|| rtdb_index::router::no_distance(components(), dimensions))?;
    Ok(!super::beyond_ceiling(F64(distance), Some(within)))
}

pub(crate) fn valid_weights(mut weights: impl Iterator<Item = F64>) -> bool {
    weights.try_fold(false, |seen, weight| step::include_weight(seen, weight.0.to_bits())) == Some(true)
}

pub type ComponentRanks = Vec<Option<u32>>;

/// Score one row from an admitted fusion, with one slot per component.
/// Callers validate the component count, finite weights and one-based ranks.
/// Missing ranks (including disabled components) contribute nothing.
/// A row absent from every contributing window has no score.
pub fn fusion_score(slots: impl IntoIterator<Item = (F64, Option<u32>)>) -> Option<F64> {
    let mut terms: Vec<_> = slots.into_iter().filter_map(|(weight, rank)| {
        if !step::contributes(weight.0 == 0.0, rank.is_some()) { return None; }
        rank.map(|rank| weight.0 / (RANK_OFFSET + f64::from(rank)))
    }).collect();
    if !step::has_score(terms.len()) { return None; }
    terms.sort_unstable_by(f64::total_cmp);
    Some(F64(terms.into_iter().sum()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedHit<R> {
    pub table: TableName,
    pub row: R,
    pub ranks: ComponentRanks,
}

/// The table, place, id and start of validity of a ranked row.
pub(super) type FuseKey<'a> = (&'a TableName, &'a [u8], &'a [u8], i64);
/// The component owners keep the complete images for observation recording.
/// Borrow both the key and the image, comparing values even for disabled legs.
pub(super) type FuseCandidates<'a, R> = BTreeMap<FuseKey<'a>, (&'a (Row, R), ComponentRanks)>;
pub(super) type ScoredCandidate<'a, R> = (FuseKey<'a>, &'a (Row, R), F64, ComponentRanks);

/// What the ranked windows of all components hold, with one report slot per component.
pub(super) struct FuseLegs<'a, R> {
    pub(super) candidates: FuseCandidates<'a, R>,
    pub(super) footprints: Vec<ReadFootprint>,
    pub(super) served: Vec<Option<super::VectorServed>>,
    pub(super) truncated: Vec<bool>,
}

pub(super) fn invalid_fuse_legs() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PREDICATE,
        "Fusion needs exactly one ranked window of the requested kind and scope per component")
}

pub(super) fn collect_fuse_legs<'k, 'a: 'k, R: Clone + Eq + 'a>(
    components: &'k [FuseComponent], mut answers: impl Iterator<Item = &'a Answer<(Row, R)>>, budget: &mut impl Admission,
) -> Result<FuseLegs<'k, R>> {
    let invalid = invalid_fuse_legs;
    let (mut candidates, mut footprints) = (BTreeMap::new(), Vec::with_capacity(components.len()));
    let (mut served, mut truncated) = (Vec::with_capacity(components.len()), Vec::with_capacity(components.len()));
    for (index, component) in components.iter().enumerate() {
        let (page, vector) = match (&component.rank, answers.next()) {
            (FuseRank::Text { .. }, Some(Answer::Ranked(page))) => (page, None),
            (FuseRank::Spatial { area, .. }, Some(Answer::Ranked(page)))
                if RankedPageOrder::spatial(area) == RankedPageOrder::SpatialDistance => (page, None),
            (FuseRank::Vector { .. }, Some(Answer::Nearest { page, served })) => (page, Some(*served)),
            _ => return Err(invalid()),
        };
        if page.footprint.scope_agreement(&component.predicate) != (true, true, true) { return Err(invalid()); }
        served.push(vector);
        truncated.push(page.resume.is_some());
        let footprint_bytes = super::checked_footprint_bytes(&page.footprint).unwrap_or(u64::MAX);
        budget.charge(footprint_bytes.saturating_sub(size_of::<ReadFootprint>() as u64))?;
        footprints.push(page.footprint.clone());
        rank_leg_rows(&mut candidates, components.len(), index, component, page, budget)?;
    }
    if answers.next().is_some() { return Err(invalid()); }
    Ok(FuseLegs { candidates, footprints, served, truncated })
}

/// Enters the rows of the component at `index` of `width` into `candidates`, each at its rank.
fn rank_leg_rows<'k, R: Clone + Eq>(
    candidates: &mut FuseCandidates<'k, R>, width: usize, index: usize, component: &'k FuseComponent,
    page: &'k RankedPage<(Row, R)>, budget: &mut impl Admission,
) -> Result<()> {
    let table = &component.predicate.table;
    for (position, (image, _)) in page.rows.iter().enumerate() {
        let row = &image.0;
        let key: FuseKey<'k> = (table, &row.place, &row.id, row.valid.from);
        let (_, ranks) = match candidates.entry(key) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                let bytes = workspace::entry_bytes::<FuseKey<'_>, (&(Row, R), ComponentRanks)>() + width * size_of::<Option<u32>>();
                budget.charge(bytes as u64)?;
                entry.insert((image, vec![None; width]))
            }
            std::collections::btree_map::Entry::Occupied(entry) => {
                if entry.get().0 != image {
                    return Err(Anomaly::from_code(
                        Kind::Conflict(ConflictKind::FusionImageConflict).code(),
                        "Fusion components disagree on the image of one row",
                    ));
                }
                entry.into_mut()
            }
        };
        if fuse_w34_step::ranks_rows(component.weight.0.to_bits()) {
            let rank = step::rank_of(position).ok_or_else(invalid_fuse_legs)?;
            *ranks.get_mut(index).ok_or_else(invalid_fuse_legs)? = Some(rank);
        }
    }
    Ok(())
}

fn within_fuse_ceilings(ceilings: &[(&TableName, String, &[F32], F64)], table: &TableName, row: &Row) -> Result<bool> {
    for (_, column, probe, within) in ceilings.iter().filter(|(bounded, ..)| *bounded == table) {
        if !meets_ceiling(row, column, probe.iter().map(|value| value.0), *within)? { return Ok(false); }
    }
    Ok(true)
}

/// The candidates that every ceiling of their table admits and some component scores.
pub(super) fn scored_candidates<'k, R>(
    components: &[FuseComponent], ceilings: &[(&TableName, String, &[F32], F64)], candidates: FuseCandidates<'k, R>,
) -> Result<Vec<ScoredCandidate<'k, R>>> {
    candidates.into_iter().filter_map(|(key, (image, ranks))| {
        match within_fuse_ceilings(ceilings, key.0, &image.0) {
            Ok(true) => {}
            Ok(false) => return None,
            Err(error) => return Some(Err(error)),
        }
        let score = fusion_score(components.iter().zip(&ranks).map(|(component, rank)| (component.weight, *rank)))?;
        Some(Ok((key, image, score, ranks)))
    }).collect()
}

/// The bytes of the longest position that a page of these candidates may resume at.
pub(super) fn largest_fuse_key<R>(candidates: &[ScoredCandidate<'_, R>]) -> usize {
    candidates.iter().map(|((table, place, id, _), ..)| {
        table.schema.len() + table.name.len() + place.len() + id.len()
    }).max().unwrap_or(0)
}

pub(super) fn fused_side_bytes(footprints: &[ReadFootprint], served: &[Option<super::VectorServed>], truncated: &[bool]) -> u64 {
    let held = footprints.iter()
        .try_fold(0u64, |held, footprint| fuse_w34_step::summed(held, super::checked_footprint_bytes(footprint)));
    fuse_w34_step::charged(held.and_then(|held| fuse_w34_step::summed(held, checked_fused_report_bytes(served, truncated))))
}

impl Query {
    /// Each ranked query owns its selection and overlay. The outer predicate
    /// provides the representative table to callers of the single-table API.
    pub fn predicates(&self) -> impl Iterator<Item = &Predicate> {
        let (single, components) = match &self.shape {
            Shape::Fuse { components, .. } => (None, components.as_slice()),
            _ => (Some(&self.predicate), &[][..]),
        };
        let joined = self.join_predicates().map(|[_, right]| right);
        single.into_iter().chain(joined).chain(components.iter().map(|component| &component.predicate))
    }

    pub fn fuse_queries(&self) -> Option<impl ExactSizeIterator<Item = Query> + '_> {
        let Shape::Fuse { components, .. } = &self.shape else { return None };
        Some(components.iter().map(FuseComponent::query))
    }

    pub fn check_fuse(&self) -> std::result::Result<(), String> {
        let Shape::Fuse { components, limit, after, .. } = &self.shape else { return Err(super::OTHER_SHAPE.into()) };
        if !step::component_count(components.len(), MAX_FUSE_COMPONENTS) {
            return Err("Fusion requires 2 to 32 components".into());
        }
        if !step::page_fits(*limit, MAX_FUSE_WINDOW) {
            return Err("A fused page holds at most 128 hits".into());
        }
        Self::check_components(components)?;
        let representative = components.first().map(|component| &component.predicate);
        if !step::outer_selection(!self.staged.is_empty(), self.section_after.is_some(), Some(&self.predicate) == representative) {
            return Err("Fusion selects and stages rows through its components".into());
        }
        let member = after.as_ref().map(|cursor| components.iter()
            .any(|component| Some(&component.predicate.table) == cursor.position.table.as_ref()));
        if !step::cursor_allowed(member) {
            return Err("A fused continuation names a component table".into());
        }
        Ok(())
    }

    fn check_components(components: &[FuseComponent]) -> std::result::Result<(), String> {
        for component in components {
            if component.project.admits_expired() {
                return Err("A fused page cannot read expired rows".into());
            }
            match &component.rank {
                FuseRank::Text { .. } => {}
                FuseRank::Vector { within, .. } => { super::checked_within(within.map(|d| d.0))?; }
                FuseRank::Spatial { area, .. } => {
                    if RankedPageOrder::spatial(area) != RankedPageOrder::SpatialDistance {
                        return Err("Spatial fusion requires Near, NearGeometry or Knn distance order".into());
                    }
                    area.prepare()?;
                }
            }
        }
        if !valid_weights(components.iter().map(|component| component.weight)) {
            return Err("Fusion weights must be finite and nonnegative, with at least one positive weight".into());
        }
        Ok(())
    }

    pub fn shares_fuse_selection(&self) -> bool {
        let Shape::Fuse { components, .. } = &self.shape else { return false };
        components.first().is_some_and(|first| components.iter().all(|component|
            step::same_selection(component.predicate == self.predicate, component.staged == first.staged)))
    }

    /// The ceilings that bound the hits of each table: the stored vector column of each ceilinged vector
    /// component, resolved by `column` from the component's table and index, with its probe and ceiling.
    pub(super) fn fuse_ceilings<'q>(
        components: &'q [FuseComponent], column: impl Fn(&TableName, &str) -> Option<String>,
    ) -> Result<Vec<(&'q TableName, String, &'q [F32], F64)>> {
        components.iter().filter_map(|component| {
            let FuseRank::Vector { index, vector, within: Some(within), .. } = &component.rank else { return None };
            let table = &component.predicate.table;
            Some(column(table, index).map(|column| (table, column, vector.as_slice(), *within)).ok_or_else(|| {
                Anomaly::from_code(crate::errors::INVALID_PREDICATE, "A fusion vector component names no vector projection")
            }))
        }).collect()
    }

    /// The footprint of the fused page: the outer selection, with what the reads of all components depended on.
    pub(super) fn fused_footprint(&self, footprints: &[ReadFootprint]) -> ReadFootprint {
        let mut final_footprint: ReadFootprint = (&self.predicate).into();
        if self.shares_fuse_selection() {
            final_footprint.derived = footprints.iter().map(|footprint| footprint.derived.clone())
                .reduce(|left, right| left.zip(right).map(|(left, right)| left.combine(right))).flatten();
        }
        final_footprint.text_statistics_partition_limit = footprints.iter().any(|footprint| footprint.text_statistics_partition_limit);
        final_footprint.text_scores_may_be_sampled = footprints.iter().any(|footprint| footprint.text_scores_may_be_sampled);
        final_footprint
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Value;
    use crate::query::{RankQuery, RankedCursor, RankedPosition, ReadFootprint};
    use rtdb_index::section::SectionKey;
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

    /// A fusion over whole windows, which no page bound cuts.
    trait FuseWindows {
        fn fuse_rank<R: Clone + Eq>(
            &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
            answers: impl IntoIterator<Item = Answer<(Row, R)>>,
        ) -> Result<Answer<(Row, R)>>;
    }

    impl FuseWindows for Query {
        fn fuse_rank<R: Clone + Eq>(
            &self, cut: TimedCut, generation: Option<[u8; 32]>, column: impl Fn(&TableName, &str) -> Option<String>,
            answers: impl IntoIterator<Item = Answer<(Row, R)>>,
        ) -> Result<Answer<(Row, R)>> {
            let answers: Vec<_> = answers.into_iter().collect();
            self.fuse_rank_bounded(cut, generation, column, &answers, None, |_, _| true, &mut crate::workspace::Workspace::unlimited())
        }
    }

    #[test]
    fn both_zeros_disable_but_every_positive_finite_weight_contributes() {
        let valid = |values: &[f64]| valid_weights(values.iter().copied().map(F64));
        assert!(!valid(&[]));
        assert!(!valid(&[0.0, -0.0]));
        assert!(valid(&[-0.0, f64::from_bits(1), 0.0]));
        assert!(valid(&[f64::MAX, -0.0]));
        for invalid in [-f64::from_bits(1), -1.0, f64::INFINITY, f64::NEG_INFINITY, f64::NAN, -f64::NAN] {
            assert!(!valid(&[1.0, invalid]));
            assert!(!valid(&[invalid, 1.0]));
        }
    }

    #[test]
    fn component_and_page_bounds_are_inclusive() {
        assert!(!step::component_count(1, MAX_FUSE_COMPONENTS));
        assert!(step::component_count(2, MAX_FUSE_COMPONENTS));
        assert!(step::component_count(32, MAX_FUSE_COMPONENTS));
        assert!(!step::component_count(33, MAX_FUSE_COMPONENTS));
        assert!(step::page_fits(0, MAX_FUSE_WINDOW));
        assert!(step::page_fits(128, MAX_FUSE_WINDOW));
        assert!(!step::page_fits(129, MAX_FUSE_WINDOW));
    }

    #[test]
    fn rank_and_report_size_have_no_wrapped_value() {
        assert_eq!(step::rank_of(0), Some(1));
        assert_eq!(step::rank_of(u32::MAX as usize - 1), Some(u32::MAX));
        assert_eq!(step::rank_of(u32::MAX as usize), None);
        assert_eq!(step::report_bytes(usize::MAX - 2, 2), Some(usize::MAX));
        assert_eq!(step::report_bytes(usize::MAX - 1, 2), None);
    }

    #[test]
    fn even_an_empty_fused_page_charges_all_report_slots_and_flags() {
        let slot = std::mem::size_of::<Option<crate::query::VectorServed>>() as u64;
        assert_eq!(checked_fused_report_bytes(&[None, None], &[false, false]), Some(2 * slot + 2));
    }

    fn unranked(_: &TableName, _: &str) -> Option<String> { None }

    #[test]
    fn a_vector_ceiling_bounds_text_hits_of_its_table_and_excludes_rows_without_a_vector() {
        let predicate = Predicate {
            table: TableName::new("app", "docs").unwrap(), places: [b"one".to_vec()].into(), families: Default::default(),
            valid: crate::filter::ValidSelect::All, filter: None,
        };
        let text = FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(), rank: FuseRank::Text { index: "search".into(), query: "fox".into() },
            weight: F64(1.0), staged: Staged::default(),
        };
        let vector = FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(),
            rank: FuseRank::Vector { index: "near".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact), within: Some(F64(1.0)) },
            weight: F64(1.0), staged: Staged::default(),
        };
        let query = Query {
            predicate: predicate.clone(),
            shape: Shape::Fuse { components: vec![text, vector], limit: 8, after: None },
            staged: Staged::default(), section_after: None,
        };
        let row = |id: &[u8], stored: Option<[f32; 2]>| Row {
            id: id.to_vec(), place: b"one".to_vec(), units: Default::default(),
            valid: crate::model::ValidTime { from: 0, to: None }, expires: None,
            columns: stored.map(|stored| ("v".to_owned(), Value::Vector(stored.map(F32).to_vec()))).into_iter().collect(),
        };
        // Distance 0 (near), exactly 1 (closed), 2 (beyond) and no stored vector.
        let near = row(b"near", Some([1.0, 0.0]));
        let edge = row(b"edge", Some([0.0, 1.0]));
        let far = row(b"far", Some([-1.0, 0.0]));
        let missing = row(b"missing", None);
        for unread in [[0.0, -0.0], [f32::NAN, 1.0]] {
            assert!(meets_ceiling(&row(b"damaged", Some(unread)), "v", [1.0, 0.0].into_iter(), F64(1.0)).is_err());
        }
        let text_window = Answer::Ranked(RankedPage {
            rows: [&far, &missing, &edge, &near].into_iter().map(|row| ((row.clone(), ()), F64(1.0))).collect(),
            resume: None, footprint: (&predicate).into(), meta: None,
        });
        let vector_window = Answer::Nearest {
            page: RankedPage { rows: vec![((near.clone(), ()), F64(0.0))], resume: None, footprint: (&predicate).into(), meta: None },
            served: crate::query::VectorServed { route: crate::query::VectorRoute::Unknown, mode: Nearness::Exact, exact: true, bound: F64(2.0), examined: 4, beyond: 1, after_approximate: false },
        };
        let column = |table: &TableName, index: &str| (table.name == "docs" && index == "near").then(|| "v".to_owned());
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let Answer::Fused { page, .. } = query.fuse_rank(cut, None, column, [text_window, vector_window]).unwrap()
            else { unreachable!() };
        let ids: Vec<_> = page.rows.iter().map(|(hit, _)| hit.row.0.id.clone()).collect();
        assert_eq!(ids, [b"near".to_vec(), b"edge".to_vec()]);
        let error = query.fuse_rank(cut, None, unranked, [
            Answer::Ranked(RankedPage { rows: Vec::<((Row, ()), F64)>::new(), resume: None, footprint: (&predicate).into(), meta: None }),
            Answer::Ranked(RankedPage { rows: Vec::new(), resume: None, footprint: (&predicate).into(), meta: None }),
        ]).unwrap_err();
        assert!(error.is(&Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidPredicate)));
    }

    #[test]
    fn overlapping_fusion_images_must_agree_before_projection() {
        let table = TableName::new("app", "docs").unwrap();
        let predicate = Predicate {
            table, places: [b"one".to_vec()].into(), families: Default::default(),
            valid: crate::filter::ValidSelect::All, filter: None,
        };
        let components = [1.0, 0.0].into_iter().map(|weight| FuseComponent {
            project: Projection::Columns(Default::default()),
            predicate: predicate.clone(),
            rank: FuseRank::Text { index: "search".into(), query: "fox".into() },
            weight: F64(weight),
            staged: Staged::default(),
        }).collect();
        let mut query = Query {
            predicate: predicate.clone(),
            shape: Shape::Fuse {
                components, limit: 4, after: None,
            },
            staged: Staged::default(),
            section_after: None,
        };
        let image = |value| Row {
            id: b"id".to_vec(), place: b"one".to_vec(), units: Default::default(),
            valid: crate::model::ValidTime { from: 0, to: None }, expires: None,
            columns: [("value".into(), crate::model::Value::Int64(value))].into(),
        };
        let answer = |row, origin| Answer::Ranked(RankedPage {
            rows: vec![((row, origin), F64(1.0))], resume: None, footprint: (&predicate).into(), meta: None,
        });
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let error = Kind::Conflict(ConflictKind::FusionImageConflict);
        assert!(query.fuse_rank(cut, None, unranked, [answer(image(1), 0), answer(image(2), 0)])
            .unwrap_err().is(&error));
        let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
        components.reverse();
        assert!(query.fuse_rank(cut, None, unranked, [answer(image(2), 0), answer(image(1), 0)])
            .unwrap_err().is(&error));
        assert!(query.fuse_rank(cut, None, unranked, [answer(image(1), 0), answer(image(1), 1)])
            .unwrap_err().is(&error));
        let Answer::Fused { page, .. } = query.fuse_rank(cut, None, unranked, [
            answer(image(1), 0), answer(image(1), 0),
        ]).unwrap() else { unreachable!() };
        assert!(page.rows[0].0.row.0.columns.is_empty());
        assert_eq!(page.rows[0].0.ranks, [None, Some(1)]);
    }

    fn predicate(table: &str) -> Predicate {
        Predicate {
            table: TableName::new("app", table).unwrap(), places: [b"one".to_vec()].into(), families: Default::default(),
            valid: crate::filter::ValidSelect::All, filter: None,
        }
    }

    fn component(predicate: &Predicate, weight: f64) -> FuseComponent {
        FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(),
            rank: FuseRank::Text { index: "search".into(), query: "fox".into() },
            weight: F64(weight), staged: Staged::default(),
        }
    }

    fn fused(components: Vec<FuseComponent>, limit: u32) -> Query {
        Query {
            predicate: components[0].predicate.clone(),
            shape: Shape::Fuse { components, limit, after: None },
            staged: Staged::default(), section_after: None,
        }
    }

    fn row(id: &str) -> Row {
        Row {
            id: id.as_bytes().to_vec(), place: b"one".to_vec(), units: Default::default(),
            valid: crate::model::ValidTime { from: 0, to: None }, expires: None, columns: Default::default(),
        }
    }

    fn window(predicate: &Predicate, ids: &[&str]) -> Answer<(Row, ())> {
        Answer::Ranked(RankedPage {
            rows: ids.iter().map(|id| ((row(id), ()), F64(1.0))).collect(), resume: None, footprint: predicate.into(), meta: None,
        })
    }

    fn page(answer: Answer<(Row, ())>) -> RankedPage<FusedHit<(Row, ())>> {
        let Answer::Fused { page, .. } = answer else { unreachable!() };
        page
    }

    #[test]
    fn fusion_score_uses_only_present_ranks_and_is_invariant_under_permutation() {
        let a = (F64(61.0), Some(1));
        let b = (F64(31.0), Some(2));
        let c = (F64(15.75), Some(3));
        let absent = (F64(100.0), None);
        for [x, y, z] in [[a, b, c], [a, c, b], [b, a, c], [b, c, a], [c, a, b], [c, b, a]] {
            assert_eq!(fusion_score([x, absent, y, z]), Some(F64(1.75)));
        }
        assert_eq!(fusion_score([a, absent]), fusion_score([absent, (F64(62.0), Some(2))]));
        assert_eq!(fusion_score([absent, (F64(0.0), None)]), None);
        assert_eq!(fusion_score([absent, (F64(0.0), Some(1))]), None);
    }

    #[test]
    fn two_half_ulp_contributions_survive_even_when_the_largest_term_arrives_first() {
        let half = f64::EPSILON / 2.0;
        let a = (F64(61.0), Some(1));
        let b = (F64(62.0 * half), Some(2));
        let c = (F64(63.0 * half), Some(3));
        assert_eq!((1.0 + half + half).to_bits(), 0x3ff0_0000_0000_0000);
        for slots in [[a, b, c], [c, a, b], [b, c, a]] {
            assert_eq!(fusion_score(slots).unwrap().0.to_bits(), 0x3ff0_0000_0000_0001);
        }
    }

    #[test]
    fn fused_scores_sum_ascending_terms_for_any_window_order() {
        let docs = predicate("docs");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let windows = [&["x"][..], &["y", "x"][..], &["y", "z", "x"][..]];
        let canonical: f64 = 0.3 / 63.0 + 0.3 / 62.0 + 0.3 / 61.0;
        assert_ne!(canonical, 0.3 / 61.0 + 0.3 / 62.0 + 0.3 / 63.0);
        let forward = fused((0..3).map(|_| component(&docs, 0.3)).collect(), 4);
        let hits = page(forward.fuse_rank(cut, None, unranked, windows.iter().map(|ids| window(&docs, ids))).unwrap());
        let reversed = page(forward.fuse_rank(cut, None, unranked, windows.iter().rev().map(|ids| window(&docs, ids))).unwrap());
        assert_eq!(hits.rows[0].0.row.0.id, b"x");
        assert_eq!(hits.rows[0].0.ranks, [Some(1), Some(2), Some(3)]);
        assert_eq!(hits.rows[0].1.0.to_bits(), canonical.to_bits());
        assert_eq!(reversed.rows[0].0.ranks, [Some(3), Some(2), Some(1)]);
        assert_eq!(reversed.rows[0].1.0.to_bits(), canonical.to_bits());
    }

    #[test]
    fn fusion_unions_repeated_legs_only_within_their_physical_table() {
        let docs = predicate("docs");
        let other = predicate("other");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let inputs = || [&docs, &other, &docs].map(|selection| {
            let mut image = row("same");
            image.columns = [
                ("region".into(), Value::Utf8("west".into())),
                ("title".into(), Value::Utf8("lamp".into())),
                ("notes".into(), Value::Utf8("x".repeat(8192))),
            ].into();
            Answer::Ranked(RankedPage {
                rows: vec![((image, ()), F64(1.0))], resume: None, footprint: selection.into(), meta: None,
            })
        });
        let mut query = fused(vec![component(&docs, 1.0), component(&other, 2.0), component(&docs, 1.0)], 2);
        let full = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
        components[0].project = Projection::Columns(["region".into()].into());
        components[1].project = Projection::Columns(["title".into()].into());
        components[2].project = Projection::Columns(["title".into(), "seller".into()].into());
        let picked = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        assert_eq!(picked.rows.len(), 2);
        for ((hit, score), (expected, wide_score)) in picked.rows.iter().zip(&full.rows) {
            assert_eq!((&hit.table, &hit.ranks, score), (&expected.table, &expected.ranks, wide_score));
            assert_eq!(hit.row.0.columns["title"], expected.row.0.columns["title"]);
            assert!(!hit.row.0.columns.contains_key("notes"));
        }
        let first = &picked.rows[0].0;
        assert_eq!(first.table, docs.table);
        assert_eq!(first.ranks, [Some(1), None, Some(1)]);
        assert_eq!(first.row.0.columns["region"], Value::Utf8("west".into()));
        assert_eq!(first.row.0.columns["seller"], Value::Null);
        assert_eq!(picked.rows[1].0.row.0.columns.len(), 1);
    }

    #[test]
    fn only_a_full_leg_charges_wide_notes_again_at_merge() {
        let docs = predicate("docs");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut leg = component(&docs, 1.0);
        leg.project = Projection::Columns(["title".into(), "seller".into()].into());
        let query = fused(vec![leg.clone(), leg.clone()], 1);
        let full = fused(vec![leg, component(&docs, 1.0)], 1);
        let inputs = |width| [0, 1].map(|_| {
            let mut answer = window(&docs, &["a", "b"]);
            let Answer::Ranked(page) = &mut answer else { unreachable!() };
            for ((row, _), _) in &mut page.rows {
                row.columns.insert("title".into(), Value::Utf8("Lamp".into()));
                row.columns.insert("notes".into(), Value::Utf8("x".repeat(width)));
            }
            answer
        });
        let merge = |query: &Query, inputs: &[Answer<(Row, ())>], budget: &mut workspace::Workspace| {
            query.fuse_rank_bounded(cut, Some([1; 32]), unranked, inputs, None, |_, name| name == "seller", budget)
        };
        let mut budget = workspace::Workspace::unlimited();
        let narrow = page(merge(&query, &inputs(1), &mut budget).unwrap());
        let wide = inputs(1 << 18);
        let mut exact = workspace::Workspace::new(budget.peak());
        let picked = page(merge(&query, &wide, &mut exact).unwrap());
        assert_eq!(picked, narrow);
        let Shape::Fuse { components, limit, .. } = &query.shape else { unreachable!() };
        let ranks = [1u32, 2].map(|rank| {
            let id = if rank == 1 { b"a" } else { b"b" };
            ((docs.table.clone(), b"one".to_vec(), id.to_vec(), 0i64),
                F64(2.0 / (60.0 + f64::from(rank))), vec![Some(rank); 2])
        }).to_vec();
        let scope = bincode::serialize(&(cut.basis, cut.system_time.0, &query.predicate, &query.staged,
            Projection::All, limit, (3u8, components, vec![false; 2], ranks))).unwrap();
        use sha2::{Digest, Sha256};
        let digest: [u8; 32] = Sha256::new_with_prefix(b"rtdb/ranked-cursor/v1\0").chain_update(scope).finalize().into();
        let resume = picked.resume.unwrap();
        assert_eq!(resume.ranking, resume.position.binding([1; 32], digest));
        assert_eq!(picked.rows[0].0.row.0.columns["seller"], Value::Null);
        assert_eq!(exact.peak(), budget.peak());
        assert!(merge(&query, &wide, &mut workspace::Workspace::new(budget.peak() - 1)).is_err());
        assert!(merge(&full, &wide, &mut workspace::Workspace::new(budget.peak())).is_err());
        let all = page(merge(&full, &wide, &mut workspace::Workspace::unlimited()).unwrap());
        assert_eq!(all.rows[0].0.row.0.columns["notes"], Value::Utf8("x".repeat(1 << 18)));
        assert!(!all.rows[0].0.row.0.columns.contains_key("seller"));
        assert!(query.fuse_rank_bounded(cut, None, unranked, &wide, None, |_, _| false,
            &mut workspace::Workspace::unlimited()).is_err());
    }

    #[test]
    fn staged_disagreement_on_a_disabled_leg_precedes_distance_exclusion() {
        use crate::read::AdapterOrigin;
        let docs = predicate("docs");
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut text = component(&docs, 1.0);
        text.project = Projection::Columns(["title".into()].into());
        let mut first = row("same");
        first.columns.insert("title".into(), Value::Utf8("Lamp".into()));
        first.columns.insert("notes".into(), Value::Utf8("private".into()));
        first.columns.insert("v".into(), Value::Vector(vec![F32(-1.0), F32(0.0)]));
        text.staged = Staged::new(vec![first.clone()], vec![]).unwrap();
        let mut disabled = text.clone();
        disabled.weight = F64(0.0);
        let mut vector = text.clone();
        vector.rank = FuseRank::Vector {
            index: "near".into(), vector: vec![F32(1.0), F32(0.0)], near: Some(Nearness::Exact), within: Some(F64(0.5)),
        };
        let query = fused(vec![text, disabled, vector], 1);
        let expanded = query.fuse_queries().unwrap().next().unwrap();
        let Shape::Fuse { components, .. } = &query.shape else { unreachable!() };
        assert!(std::ptr::eq(expanded.staged.additions(0).next().unwrap(), components[0].staged.additions(0).next().unwrap()));
        let staged = AdapterOrigin::Staged;
        let answer = |row, origin| Answer::Ranked(RankedPage {
            rows: vec![((row, origin), F64(1.0))], resume: None, footprint: (&docs).into(), meta: None,
        });
        let merge = |other, origin| {
            let near = Answer::Nearest {
                page: RankedPage { rows: vec![], resume: None, footprint: (&docs).into(), meta: None },
                served: crate::query::VectorServed {
                    route: crate::query::VectorRoute::Unknown, mode: Nearness::Exact, exact: true,
                    bound: F64(2.0), examined: 1, beyond: 1, after_approximate: false,
                },
            };
            query.fuse_rank(cut, None, |_, _| Some("v".into()), [answer(first.clone(), staged), answer(other, origin), near])
        };
        let mut second = first.clone();
        second.columns.insert("notes".into(), Value::Utf8("different".into()));
        let conflict = Kind::Conflict(ConflictKind::FusionImageConflict);
        assert!(merge(second, staged).unwrap_err().is(&conflict));
        assert!(merge(first.clone(), AdapterOrigin::Committed { database: None, position: 4 }).unwrap_err().is(&conflict));
        let Answer::Fused { page, .. } = merge(first.clone(), staged).unwrap() else { unreachable!() };
        assert!(page.rows.is_empty());
    }

    #[test]
    fn fused_ties_order_by_table_and_page_until_the_windows_are_exhausted() {
        let (first, second) = (predicate("alpha"), predicate("beta"));
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut query = fused(vec![component(&second, 1.0), component(&first, 1.0)], 1);
        let inputs = || [window(&second, &["same"]), window(&first, &["same"])];
        let head = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        assert_eq!(head.rows.len(), 1);
        assert_eq!(head.rows[0].0.table, first.table);
        assert_eq!(head.rows[0].0.ranks, [None, Some(1)]);
        let cursor = head.resume.expect("a full page continues");
        assert_eq!(cursor.position.table.as_ref(), Some(&first.table));

        let Shape::Fuse { after, .. } = &mut query.shape else { unreachable!() };
        *after = Some(cursor);
        let tail = page(query.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap());
        assert_eq!(tail.rows.len(), 1);
        assert_eq!(tail.rows[0].0.table, second.table);
        assert_eq!(tail.rows[0].0.ranks, [Some(1), None]);
        assert_eq!(tail.rows[0].1, head.rows[0].1);
        assert!(tail.resume.is_none());

        let mut changed_pick = query.clone();
        let Shape::Fuse { components, .. } = &mut changed_pick.shape else { unreachable!() };
        components[1].project = Projection::Columns(Default::default());
        let error = changed_pick.fuse_rank(cut, Some([1; 32]), unranked, inputs()).unwrap_err();
        assert!(error.is(&Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidPredicate)));

        let changed = || [window(&second, &["same", "other"]), window(&first, &["same"])];
        let error = query.fuse_rank(cut, Some([1; 32]), unranked, changed()).unwrap_err();
        assert!(error.is(&Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidPredicate)));
        let error = query.fuse_rank(cut, Some([2; 32]), unranked, inputs()).unwrap_err();
        assert!(error.is(&Kind::Conflict(ConflictKind::RankedContinuationStale)));
    }

    #[test]
    fn only_valid_distance_areas_supply_spatial_ranks_even_at_zero_weight() {
        let docs = predicate("docs");
        let probe = |area| fused(vec![
            component(&docs, 1.0),
            FuseComponent { rank: FuseRank::Spatial { index: "geo".into(), area }, ..component(&docs, 0.0) },
        ], 1);
        let zero = F64(0.0);
        for area in [
            SpatialArea::Knn { lon: zero, lat: zero },
            SpatialArea::Near { lon: zero, lat: zero, radius_m: zero },
            SpatialArea::NearGeometry { wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], radius_m: Some(zero) },
            SpatialArea::NearGeometry { wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], radius_m: None },
        ] {
            let query = probe(area.clone());
            query.check_fuse().unwrap();
            let leg = query.fuse_queries().unwrap().nth(1).unwrap();
            assert_eq!(leg.shape, Shape::Spatial {
                index: "geo".into(), area, project: Projection::All, limit: MAX_FUSE_WINDOW, after: None,
            });
        }
        for area in [
            SpatialArea::Within { west: zero, south: zero, east: F64(1.0), north: F64(1.0) },
            SpatialArea::CoveredByBox { west: zero, south: zero, east: F64(1.0), north: F64(1.0) },
            SpatialArea::Intersects {
                relation: super::SpatialRelation::Intersects,
                wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], distance_m: Some(F64(1.0)),
            },
            SpatialArea::Near { lon: zero, lat: zero, radius_m: F64(-1.0) },
            SpatialArea::NearGeometry { wkb: vec![1], radius_m: Some(zero) },
            SpatialArea::Knn { lon: zero, lat: F64(91.0) },
        ] {
            assert!(probe(area).check_fuse().is_err());
        }
    }

    #[test]
    fn each_component_ranks_to_the_fusion_depth_and_reports_a_cut_ranking() {
        let docs = predicate("docs");
        let query = fused(vec![component(&docs, 1.0), component(&docs, 1.0)], 1);
        for component in query.fuse_queries().unwrap() {
            let Shape::Text { limit, .. } = component.shape else { unreachable!() };
            assert_eq!(limit, MAX_FUSE_WINDOW);
        }
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let mut continued = window(&docs, &["x"]);
        let Answer::Ranked(page) = &mut continued else { unreachable!() };
        page.resume = Some(RankedCursor {
            cut: cut.basis, generation: [1; 32], ranking: [2; 32],
            position: RankedPosition {
                table: None, score: F64(1.0), cell: 0, id: b"x".to_vec(), place: b"one".to_vec(),
                version: rtdb_value::coord::Version(0), ordinal: 0, valid_from: 0,
            },
        });
        let Answer::Fused { truncated, .. } = query.fuse_rank(cut, None, unranked, [window(&docs, &["x"]), continued]).unwrap()
            else { unreachable!() };
        assert_eq!(truncated, [false, true]);
    }

    #[test]
    fn a_shared_empty_fusion_still_consumes_each_window_once() {
        let docs = predicate("docs");
        let query = fused(vec![component(&docs, 1.0), component(&docs, 0.0)], 1);
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let empty = || window(&docs, &[]);
        let merge = |inputs: Vec<_>| query.fuse_rank(cut, None, unranked, inputs);
        assert!(merge(vec![empty()]).is_err());
        assert!(merge(vec![empty(), empty(), empty()]).is_err());
        assert!(merge(vec![empty(), window(&predicate("other"), &[])]).is_err());
        assert!(page(merge(vec![empty(), empty()]).unwrap()).rows.is_empty());
    }

    #[test]
    fn fusion_keeps_every_component_footprint_and_only_combines_shared_selections() {
        let table = TableName::new("app", "docs").unwrap();
        let predicate = Predicate {
            table: table.clone(), places: [b"one".to_vec()].into(), families: Default::default(),
            valid: crate::filter::ValidSelect::All, filter: None,
        };
        let components: Vec<_> = (1..=3).map(|number| FuseComponent {
            project: Projection::All,
            predicate: predicate.clone(),
            rank: FuseRank::Text { index: format!("index{number}"), query: "fox".into() },
            weight: F64(if number == 3 { 0.0 } else { 1.0 }),
            staged: Staged::default(),
        }).collect();
        let mut query = Query {
            predicate: predicate.clone(),
            shape: Shape::Fuse { components, limit: 4, after: None },
            staged: Staged::default(), section_after: None,
        };
        let sections: Vec<_> = (1..=3).map(|number| SectionKey {
            table: table.table_ref(), identity: [number; 32], generation: 1,
        }).collect();
        let cut = TimedCut { basis: Cut::new([1; 16], 4), system_time: Timestamp(10) };
        let rank = |query: &Query| {
            let inputs = query.predicates().zip(&sections).map(|(predicate, section)| {
                let mut footprint = ReadFootprint::from(predicate);
                footprint.derived = Some(DerivedFootprint::ranges(section.clone(), Vec::new()));
                Answer::<(Row, ())>::Ranked(RankedPage { rows: Vec::new(), resume: None, footprint, meta: None })
            });
            query.fuse_rank(cut, Some([1; 32]), unranked, inputs).unwrap()
        };
        let Answer::Fused { page, footprints, .. } = rank(&query) else { unreachable!() };
        assert_eq!(page.footprint.derived.unwrap().sections().collect::<Vec<_>>(), sections.iter().collect::<Vec<_>>());
        assert_eq!(footprints.len(), 3);

        let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
        components[2].predicate.places = [b"two".to_vec()].into();
        let Answer::Fused { page, footprints, .. } = rank(&query) else { unreachable!() };
        assert!(page.footprint.derived.is_none());
        assert_eq!(footprints[2].places, std::collections::BTreeSet::from([b"two".to_vec()]));
        assert_eq!(footprints.iter().flat_map(|input| input.derived.as_ref().unwrap().sections()).collect::<Vec<_>>(),
            sections.iter().collect::<Vec<_>>());
    }
}
