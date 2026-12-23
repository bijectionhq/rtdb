//! Keys name `geometry::cells` cube-face cells on the auxiliary sphere: a
//! point keys its leaf under its accuracy class, a shape keys a bounded
//! cover of cells, and a query reads the cover of its region grown by each
//! class's reach.
use crate as geometry;
use geometry::{
    cells,
    predicates::{
        prepared::{
            region_cover,
            Near,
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
    append_cover_ranges,
    descendants,
    key,
    KeyRange,
    CELL_LEVELS,
};

pub const ENCODING: &str = "wgs84-aux-cube27-hilbert-v2";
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

const _: () = assert!(SHAPE_CLASS < 16 && UNKNOWN_CLASS as usize == ACCURACY_BOUNDS.len());
const _: () = assert!(cells::ID_BITS + 4 < 64);

pub fn point_key(point: &Pos, accuracy: Option<f64>) -> Result<i64, AccuracyRefusal> {
    let class = match accuracy {
        None => UNKNOWN_CLASS,
        Some(radius) if radius.is_finite() && radius >= 0.0 => ACCURACY_BOUNDS
            .iter()
            .position(|bound| radius <= *bound)
            .unwrap_or(ACCURACY_BOUNDS.len() - 1)
            as u8,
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
        let prepared = PreparedGeometry::new(
            geometry.clone(),
            geometry::predicates::prepared::Preparation::Topology,
            work,
        )?;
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
        let cover_of = |reach: f64, work: &mut GeometryWork| -> Result<Vec<cells::CellId>, GeometryRefusal> {
            let near = Near { geometry: region, reach_m: reach.min(MAX_POINT_DISTANCE_METRES) };
            let mut cover = region_cover(near, MAX_QUERY_CELLS, work)?;
            // One range for each class, and one for each level above.
            work.allocate(cover.overlooked.len() * (CELL_LEVELS as usize + 3) * std::mem::size_of::<KeyRange>())?;
            cover.cells.append(&mut cover.overlooked);
            Ok(cover.cells)
        };
        let mut ranges = Vec::with_capacity(max_ranges);
        let exact_reach = predicate.reach(0.0);
        let exact = cover_of(exact_reach, work)?;
        for (class, accuracy) in ACCURACY_BOUNDS.iter().enumerate() {
            let reach = predicate.reach(*accuracy);
            let expanded;
            let cells = if reach == exact_reach {
                &exact
            } else {
                expanded = cover_of(reach, work)?;
                &expanded
            };
            for &cell in cells {
                ranges.push(descendants(class as u8, cell));
            }
        }
        // Unknown accuracy never satisfies a positive classification.
        if matches!(
            predicate,
            CoverPredicate::Touches | CoverPredicate::Within { .. }
        ) {
            for cell in &exact {
                ranges.push(descendants(UNKNOWN_CLASS, *cell));
            }
        }
        // One step for each ancestor that is sought.
        work.charge(exact.iter().map(|cell| cell.level() as usize).sum())?;
        append_cover_ranges(&mut ranges, SHAPE_CLASS, &exact);
        Ok(merge(ranges))
    })
}

/// Sorted, overlapping and adjacent ranges joined.
pub(crate) fn merge(mut ranges: Vec<KeyRange>) -> Vec<KeyRange> {
    ranges.sort_unstable_by_key(|range| range.start);
    let mut merged: Vec<KeyRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        if let Some(last) = merged.last_mut()
            && range.start <= last.end.saturating_add(1)
        {
            last.end = last.end.max(range.end);
        } else {
            merged.push(range);
        }
    }
    merged
}
