//! Weighted reciprocal-rank fusion at one authorized cut.
//!
//! A vector component's distance ceiling bounds every hit of its table: a row it would exclude, or one without a
//! stored vector, cannot enter the fusion through another component. Each component still ranks its own top 128
//! before that bound applies, and reports `truncated` when its ranking continued past that depth.

#[path = "fuse_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fuse_step;
use fuse_step as step;

use std::collections::BTreeMap;

use rtdb_value::{error::{Anomaly, ConflictKind, Kind, Result}};
use serde::{Deserialize, Serialize};

use super::{Answer, Nearness, Projection, Query, RankedPage, RankedPageOrder, ReadFootprint, Shape, SpatialArea, Staged};
use crate::filter::Predicate;
use rtdb_schema::model::{F32, F64, Row, TableName};
use rtdb_index::router::cosine_distance;

pub const MAX_FUSE_COMPONENTS: usize = 32;
/// The depth of every component's ranking, whatever the fused limit or page.
pub const MAX_FUSE_WINDOW: u32 = super::ranked::MAX_RANKED_HITS as u32;
const RANK_OFFSET: f64 = 60.0;

fn fusion_bound_message(bound: step::FusionBound) -> &'static str {
    match bound {
        step::FusionBound::Components => "Fusion requires 2 to 32 components",
        step::FusionBound::Window => "A fused page holds at most 128 hits",
    }
}

fn check_distance_area(area: &SpatialArea) -> std::result::Result<(), String> {
    if RankedPageOrder::spatial(area) != RankedPageOrder::SpatialDistance {
        return Err("Spatial fusion requires Near, NearGeometry or Knn distance order".into());
    }
    area.prepare().map(drop)
}

fn check_component(component: &FuseComponent) -> std::result::Result<(), String> {
    if component.project.admits_expired() {
        return Err("A fused page cannot read expired rows".into());
    }
    match &component.rank {
        FuseRank::Text { .. } => Ok(()),
        FuseRank::Vector { within, .. } => super::checked_within(within.map(|d| d.0)).map(drop).map_err(String::from),
        FuseRank::Spatial { area, .. } => {
            check_distance_area(area)
        }
    }
}

/// Every component occupies a report slot, including text and spatial legs without vector service.
pub fn checked_fused_report_bytes(served: &[Option<super::VectorServed>], truncated: &[bool]) -> Option<u64> {
    let bytes = step::report_bytes(std::mem::size_of_val(served), std::mem::size_of_val(truncated))?;
    u64::try_from(bytes).ok()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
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
pub fn meets_ceiling(
    row: &Row, column: &str, probe: impl ExactSizeIterator<Item = f32>, within: F64,
) -> Result<bool> {
    let Some(rtdb_schema::model::Value::Vector(stored)) = row.columns.get(column) else { return Ok(false) };
    let (components, dimensions) = (|| stored.iter().map(|value| value.0), probe.len());
    let distance = cosine_distance(components(), probe)
        .ok_or_else(|| rtdb_index::router::no_distance(components(), dimensions))?;
    Ok(!super::beyond_ceiling(F64(distance), Some(within)))
}

pub fn valid_weights(mut weights: impl Iterator<Item = F64>) -> bool {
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
pub type FuseKey<'a> = (&'a TableName, &'a [u8], &'a [u8], i64);
/// The component owners keep the complete images for observation recording.
/// Borrow both the key and the image, comparing values even for disabled legs.
pub type FuseCandidates<'a, R> = BTreeMap<FuseKey<'a>, (&'a (Row, R), ComponentRanks)>;
pub type ScoredCandidate<'a, R> = (FuseKey<'a>, &'a (Row, R), F64, ComponentRanks);

/// What the ranked windows of all components hold, with one report slot per component.
pub struct FuseLegs<'a, R> {
    pub candidates: FuseCandidates<'a, R>,
    pub footprints: Vec<ReadFootprint>,
    pub served: Vec<Option<super::VectorServed>>,
    pub truncated: Vec<bool>,
}

pub fn invalid_fuse_legs() -> Anomaly {
    Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE,
        "Fusion needs exactly one ranked window of the requested kind and scope per component")
}

fn within_fuse_ceilings(ceilings: &[(&TableName, String, &[F32], F64)], table: &TableName, row: &Row) -> Result<bool> {
    for (_, column, probe, within) in ceilings.iter().filter(|(bounded, ..)| *bounded == table) {
        if !meets_ceiling(row, column, probe.iter().map(|value| value.0), *within)? { return Ok(false); }
    }
    Ok(true)
}

/// The candidates that every ceiling of their table admits and some component scores.
pub fn scored_candidates<'k, R>(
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
pub fn largest_fuse_key<R>(candidates: &[ScoredCandidate<'_, R>]) -> usize {
    candidates.iter().map(|((table, place, id, _), ..)| {
        table.schema.len() + table.name.len() + place.len() + id.len()
    }).max().unwrap_or(0)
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
        Self::check_components(components, *limit)?;
        self.check_fuse_selection(components, after.as_ref())
    }

    fn check_fuse_selection(
        &self, components: &[FuseComponent], after: Option<&super::RankedCursor>,
    ) -> std::result::Result<(), String> {
        let representative = components.first().map(|component| &component.predicate);
        if !step::outer_selection(!self.staged.is_empty(), self.section_after.is_some(), Some(&self.predicate) == representative) {
            return Err("Fusion selects and stages rows through its components".into());
        }
        let member = after.map(|cursor| components.iter()
            .any(|component| Some(&component.predicate.table) == cursor.position.table.as_ref()));
        step::cursor_allowed(member).then_some(())
            .ok_or_else(|| "A fused continuation names a component table".into())
    }

    fn check_components(components: &[FuseComponent], limit: u32) -> std::result::Result<(), String> {
        step::fusion_bounds(components.len(), MAX_FUSE_COMPONENTS, limit, MAX_FUSE_WINDOW)
            .map_err(fusion_bound_message)?;
        components.iter().try_for_each(check_component)?;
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
    pub fn fuse_ceilings<'q>(
        components: &'q [FuseComponent], column: impl Fn(&TableName, &str) -> Option<String>,
    ) -> Result<Vec<(&'q TableName, String, &'q [F32], F64)>> {
        components.iter().filter_map(|component| {
            let FuseRank::Vector { index, vector, within: Some(within), .. } = &component.rank else { return None };
            let table = &component.predicate.table;
            Some(column(table, index).map(|column| (table, column, vector.as_slice(), *within)).ok_or_else(|| {
                Anomaly::from_code(rtdb_schema::errors::INVALID_PREDICATE, "A fusion vector component names no vector projection")
            }))
        }).collect()
    }

    /// The footprint of the fused page: the outer selection, with what the reads of all components depended on.
    pub fn fused_footprint(&self, footprints: &[ReadFootprint]) -> ReadFootprint {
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
    use rtdb_value::error::public;
    use super::*;
    use rtdb_schema::model::Value;
    use crate::query::{RankedCursor, RankedPosition, ReadFootprint};
    use rtdb_index::section::SectionKey;
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_storage_encoding::coord::{Cut, TimedCut};
    use rtdb_value::timestamp::Timestamp;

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

    fn predicate(table: &str) -> Predicate {
        Predicate {
            table: TableName::new("app", table).unwrap(), partition_in: [b"one".to_vec()].into(), partition_prefixes: Default::default(),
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
                relation: crate::query::SpatialRelation::Intersects,
                wkb: vec![1, 7, 0, 0, 0, 0, 0, 0, 0], distance_m: Some(F64(1.0)),
            },
            SpatialArea::Near { lon: zero, lat: zero, radius_m: F64(-1.0) },
            SpatialArea::NearGeometry { wkb: vec![1], radius_m: Some(zero) },
            SpatialArea::Knn { lon: zero, lat: F64(91.0) },
        ] {
            assert!(probe(area).check_fuse().is_err());
        }
    }
}
