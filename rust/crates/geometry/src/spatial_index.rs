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

use crate::spatial_key::{
    joined,
    key,
    KeyRange,
    CELL_LEVELS,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod sought;
use sought::{class_of, sought_ranges, Covers};

pub const ENCODING: &str = "wgs84-aux-cube27-hilbert-v4";
pub const MAX_SHAPE_CELLS: usize = 32;
pub const MAX_QUERY_CELLS: usize = 128;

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
const SHAPE_CLASS: u8 = 9;
const EMPTY_CLASS: u8 = 10;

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

pub fn point_key(point: &Pos, accuracy: Option<f64>) -> Result<i64, AccuracyRefusal> {
    let class = match accuracy {
        None => UNKNOWN_CLASS,
        Some(radius) if radius.is_finite() && radius >= 0.0 => class_of(&ACCURACY_BOUNDS, radius) as u8,
        Some(_) => return Err(AccuracyRefusal),
    };
    Ok(key(class, cells::leaf_of(*point)))
}

/// A bounded cover of an admitted shape: the cells it meets, refined while
/// they fit, and the cells wholly inside it kept whole.
pub fn shape_keys(
    geometry: &Geometry,
    work: &mut GeometryWork,
) -> Result<Vec<i64>, GeometryRefusal> {
    if geometry.is_empty() {
        return Ok(vec![empty_key()]);
    }
    work.scoped(|work| {
        let keys = MAX_SHAPE_CELLS * std::mem::size_of::<i64>();
        work.allocate(geometry.retained_bytes().saturating_add(keys))?;
        let prepared = PreparedGeometry::new(geometry.clone(), Preparation::Topology, work)?;
        let cover = cells::cover(
            &Near {
                geometry: &prepared,
                reach_m: 0.0,
            },
            MAX_SHAPE_CELLS,
            work,
        )?;
        if cover.is_empty() {
            return Err(geometry::invalid(
                "A nonempty geometry must have an index covering",
            ));
        }
        Ok(cover.into_iter().map(|cell| key(SHAPE_CLASS, cell)).collect())
    })
}

/// An admitted empty shape is distinct from an absent location.
pub fn empty_key() -> i64 {
    (u64::from(EMPTY_CLASS) << cells::ID_BITS) as i64
}

/// A region's covers and the work that they are charged to.
struct Grown<'a> {
    region: &'a PreparedGeometry,
    work: &'a mut GeometryWork,
}

/// Verus does not read this type. So this stands for the leaves near the region, and no proof opens it.
#[cfg(verus_keep_ghost)]
impl sought::Reaching for Grown<'_> {
    fn near(&self, _: f64, _: u64) -> bool { unimplemented!() }
}

impl Covers<GeometryRefusal> for Grown<'_> {
    fn cover(&mut self, reach: f64) -> Result<Vec<cells::CellId>, GeometryRefusal> {
        let reach_m = crate::float::least(reach, MAX_POINT_DISTANCE_METRES);
        cells::cover(&Near { geometry: self.region, reach_m }, MAX_QUERY_CELLS, self.work)
    }

    fn climb(&mut self, cover: &[cells::CellId]) -> Result<(), GeometryRefusal> {
        self.work.charge(cover.iter().map(|cell| cell.level() as usize).sum())
    }
}

/// The key ranges a region's candidate rows lie in: for each accuracy class,
/// the cover of the region grown by that class's reach; unknown accuracy
/// where the predicate admits it; and shapes meeting the region grown by the
/// reach of an exact position, through their cells' ancestors too.
pub fn candidate_ranges(
    region: &PreparedGeometry,
    predicate: CoverPredicate,
    work: &mut GeometryWork,
) -> Result<Vec<KeyRange>, GeometryRefusal> {
    work.scoped(|work| {
        // Equals shares the touches cover, but two empties have no common leaf.
        if region.is_empty() && matches!(predicate, CoverPredicate::Touches) {
            work.allocate(std::mem::size_of::<KeyRange>())?;
            return Ok(vec![KeyRange { start: empty_key(), end: empty_key() }]);
        }
        let max_ranges =
            2 * MAX_QUERY_CELLS * (ACCURACY_BOUNDS.len() + 1 + CELL_LEVELS as usize + 1);
        work.allocate(2 * max_ranges * std::mem::size_of::<KeyRange>())?;
        let reaches = ACCURACY_BOUNDS.map(|accuracy| predicate.reach(accuracy));
        // Unknown accuracy never satisfies a positive classification.
        let unknown = matches!(
            predicate,
            CoverPredicate::Touches | CoverPredicate::Within { .. }
        );
        let ranges = sought_ranges(
            &mut Grown { region, work },
            &reaches,
            predicate.reach(0.0),
            unknown,
            SHAPE_CLASS,
            max_ranges,
        )?;
        Ok(merge(ranges))
    })
}

/// Sorted, overlapping and adjacent ranges joined.
pub(crate) fn merge(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.sort_unstable_by_key(|range| range.start);
    joined(&ranges)
}
