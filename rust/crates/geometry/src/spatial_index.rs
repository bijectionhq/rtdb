//! Keys name `geometry::cells` cube-face cells on the auxiliary sphere: a
//! point keys its leaf under its accuracy class, a shape keys a bounded
//! cover of cells, and a query reads the cover of its region grown by each
//! class's reach.
use crate as geometry;
use geometry::{
    cells,
    predicates::{
        prepared::{
            Near,
            Preparation,
            PreparedGeometry,
        },
        CoverPredicate,
        MAX_POINT_DISTANCE_METRES,
    },
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Pos,
};

pub use crate::spatial_key::empty_key;
use crate::spatial_key::{
    empty_range,
    joined,
    key,
    KeyRange,
};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sought;
use sought::{sought_ranges, SHAPE_CLASS};
pub use sought::{MAX_QUERY_CELLS, MAX_SHAPE_CELLS};

pub const ENCODING: &str = "wgs84-aux-cube27-hilbert-v4";

// Four category bits and 58 cell bits fit a nonnegative signed int64.
pub const ACCURACY_BOUNDS: [f64; 8] = [
    10.0,
    100.0,
    1_000.0,
    10_000.0,
    100_000.0,
    1_000_000.0,
    10_000_000.0,
    MAX_POINT_DISTANCE_METRES,
];
pub const UNKNOWN_CLASS: u8 = 8;

/// Why a reported accuracy cannot be keyed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccuracyRefusal;
impl std::fmt::Display for AccuracyRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Accuracy must be finite non-negative metres")
    }
}
impl std::error::Error for AccuracyRefusal {}

const _: () = assert!(SHAPE_CLASS < 16 && ACCURACY_BOUNDS.len() < SHAPE_CLASS as usize && UNKNOWN_CLASS as usize == ACCURACY_BOUNDS.len());
const _: () = assert!(cells::ID_BITS + 4 < 64);
const _: () = assert!(std::mem::size_of::<KeyRange>() == 16);

pub fn point_key(point: &Pos, accuracy: Option<f64>) -> Result<i64, AccuracyRefusal> {
    let reading = accuracy.map(|metres| (metres, metres.to_bits()));
    let class = sought::point_class(&ACCURACY_BOUNDS, reading).ok_or(AccuracyRefusal)?;
    Ok(key(class, cells::leaf_of(*point)))
}

/// A bounded cover of an admitted shape: the cells it meets, refined while
/// they fit, and the cells wholly inside it kept whole.
pub fn shape_keys(
    geometry: &Geometry,
    work: &mut GeometryWork,
) -> Result<Vec<i64>, GeometryRefusal> {
    if let Some(keys) = sought::empty_shape_keys(geometry.is_empty()) {
        return Ok(keys);
    }
    work.scoped(|work| {
        work.allocate(sought::shape_bytes(geometry.retained_bytes()))?;
        let prepared = PreparedGeometry::new(geometry.clone(), Preparation::Topology, work)?;
        let cover = cells::cover(
            &Near {
                geometry: &prepared,
                reach_m: 0.0,
            },
            MAX_SHAPE_CELLS,
            work,
        )?;
        sought::stored_keys(&cover)
            .ok_or_else(|| geometry::invalid("A nonempty geometry must have an index covering"))
    })
}

fn cover_for_reach(
    region: &PreparedGeometry,
    reach: f64,
    work: &mut GeometryWork,
) -> Result<Vec<cells::CellId>, GeometryRefusal> {
    let reach_m = crate::float::least(reach, MAX_POINT_DISTANCE_METRES);
    cells::cover(&Near { geometry: region, reach_m }, MAX_QUERY_CELLS, work)
}

/// The key ranges a region's candidate rows lie in: for each accuracy class,
/// the cover of the region grown by that class's reach; unknown accuracy
/// where the predicate admits it; and shapes meeting the region grown by the
/// reach of an exact position, through their cells' ancestors too.
/// Equals shares the touches cover, but two empties have no common leaf.
pub fn candidate_ranges(
    region: &PreparedGeometry,
    predicate: CoverPredicate,
    work: &mut GeometryWork,
) -> Result<Vec<KeyRange>, GeometryRefusal> {
    work.scoped(|work| {
        if predicate.seeks_empty(region.is_empty()) {
            work.allocate(std::mem::size_of::<KeyRange>())?;
            return Ok(vec![empty_range()]);
        }
        let (max_ranges, bytes) = sought::query_reservation(ACCURACY_BOUNDS.len());
        work.allocate(bytes)?;
        let reaches = ACCURACY_BOUNDS.map(|accuracy| predicate.reach(accuracy));
        let exact_reach = predicate.reach(0.0);
        let unknown = predicate.seeks_unknown_accuracy();
        let exact = cover_for_reach(region, exact_reach, work)?;
        let mut wider = Vec::with_capacity(reaches.len());
        for &reach in &reaches {
            let extra = sought::wider_reach(reach, exact_reach);
            wider.push(extra.map(|metres| cover_for_reach(region, metres, work)).transpose()?);
        }
        work.charge(cells::ancestor_work(&exact))?;
        let ranges = sought_ranges(
            &exact,
            &reaches,
            exact_reach,
            &wider,
            unknown,
            SHAPE_CLASS,
            max_ranges,
        );
        Ok(merge(ranges))
    })
}

/// Sorted, overlapping and adjacent ranges joined.
pub(crate) fn merge(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.sort_unstable_by_key(|range| range.start);
    joined(&ranges)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_strictly_wider_reach_needs_a_cover_and_only_the_exact_cover_pays_for_ancestors() {
        let leaf = cells::leaf_of([12.0, 60.0]);
        assert_eq!(cells::ancestor_work(&[]), 0);
        assert_eq!(cells::ancestor_work(&[leaf.parent(0), leaf.parent(13), leaf, leaf]), 13 + 27 + 27);
        assert_eq!(cells::ancestor_work(&[leaf; MAX_QUERY_CELLS]), 27 * MAX_QUERY_CELLS);
        assert_eq!(sought::wider_reach(1.0, 2.0), None);
        assert_eq!(sought::wider_reach(2.0, 2.0), None);
        assert_eq!(sought::wider_reach(3.0, 2.0), Some(3.0));
        assert!(CoverPredicate::Touches.seeks_empty(true));
        assert!(!CoverPredicate::Touches.seeks_empty(false));
        assert!(!CoverPredicate::Classify.seeks_empty(true));
        assert!(!CoverPredicate::ClassifyInside.seeks_empty(true));
        assert!(!(CoverPredicate::Within { distance_m: 0.0 }).seeks_empty(true));
    }

    #[test]
    fn full_leaf_covers_fit_the_reservation_before_merging_even_when_every_ancestor_repeats() {
        let leaf = cells::leaf_of([12.0, 60.0]);
        let exact = vec![leaf; MAX_QUERY_CELLS];
        let wider = vec![Some(exact.clone()); ACCURACY_BOUNDS.len()];
        let (room, bytes) = sought::query_reservation(ACCURACY_BOUNDS.len());
        let ranges = sought_ranges(&exact, &ACCURACY_BOUNDS, 0.0, &wider, true, SHAPE_CLASS, room);
        assert_eq!(ranges.len(), MAX_QUERY_CELLS * (ACCURACY_BOUNDS.len() + 1 + 1 + leaf.level() as usize));
        assert_eq!(room, 2 * ranges.len());
        assert_eq!(bytes, 2 * room * std::mem::size_of::<KeyRange>());
        let merged = merge(ranges);
        for level in 0..=leaf.level() {
            assert!(crate::holds_key(&merged, key(SHAPE_CLASS, leaf.parent(level))));
        }
    }

    #[test]
    fn only_an_absent_accuracy_uses_the_class_after_the_last_bound() -> Result<(), AccuracyRefusal> {
        let point = [10.0, 40.0];
        let leaf = cells::leaf_of(point);
        assert_eq!(point_key(&point, None)?, key(UNKNOWN_CLASS, leaf));
        for (index, bound) in ACCURACY_BOUNDS.into_iter().enumerate() {
            let next = f64::from_bits(bound.to_bits() + 1);
            let above = (index + 1).min(ACCURACY_BOUNDS.len() - 1);
            assert_eq!(point_key(&point, Some(bound))?, key(index as u8, leaf));
            assert_eq!(point_key(&point, Some(next))?, key(above as u8, leaf));
        }
        assert_eq!(point_key(&point, Some(-0.0))?, key(0, leaf));
        assert_eq!(point_key(&point, Some(-f64::from_bits(1))), Err(AccuracyRefusal));
        Ok(())
    }

    #[test]
    fn only_a_real_empty_shape_gets_the_empty_key_and_every_cover_position_is_kept() {
        assert_eq!(sought::empty_shape_keys(true), Some(vec![empty_key()]));
        assert_eq!(sought::empty_shape_keys(false), None);
        assert_eq!(sought::stored_keys(&[]), None);
        let a = cells::leaf_of([0.0, 0.0]);
        let b = cells::leaf_of([90.0, 45.0]);
        assert_eq!(sought::stored_keys(&[a, b, a]), Some(vec![key(9, a), key(9, b), key(9, a)]));
        assert_eq!(sought::shape_bytes(1), 1 + MAX_SHAPE_CELLS * std::mem::size_of::<i64>());
        assert_eq!(sought::shape_bytes(usize::MAX - 1), usize::MAX);
    }
}
