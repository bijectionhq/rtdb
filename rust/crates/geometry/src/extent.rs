//! Streaming spatial extent reduction in a declared ground coordinate space.
//! Cartesian frames accumulate exact min/max bounds; geographic frames
//! (WGS84 ellipsoid and sphere) accumulate normalized longitude spans with
//! periodic compaction and pole detection. Latitudes are those of the arcs and
//! not only of their ends. The band that `BoxRegion` draws is kept as it is
//! while it is the only member, so an extent of an extent does not grow.
use crate::{
    arcs,
    extent_step::{self, DrawnBand, Longitudes, Merge},
    predicates::BoxRegion,
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Pos,
};

const INITIAL_COMPACT_THRESHOLD: usize = 1024;

/// Streaming extent accumulator, usable by SQL `ST_Extent` and external
/// accumulators alike. Enforces ground (XY) space on construction and every
/// addition, including empty inputs.
///
/// A state reserves what it keeps on the work account of each call and gives a
/// held band back on a later one, so all calls on one state take one account,
/// outside any scope that ends between them.
pub struct State {
    space: GeometrySpace,
    cartesian: Option<[f64; 4]>,
    south: f64,
    north: f64,
    full_turn: bool,
    pole_lon: Option<f64>,
    spans: Vec<(f64, f64)>,
    spans_peak_bytes: usize,
    compact_threshold: usize,
    /// A band that `BoxRegion` draws, with the latitudes it is drawn from.
    /// While it is held, nothing else was added.
    held_band: Option<(Geometry, f64, f64)>,
}

impl State {
    pub fn new(space: GeometrySpace) -> Result<Self, GeometryRefusal> {
        space.validate_kernel()?;
        if !space.is_ground() {
            return Err(crate::unsupported_space(
                "Extent requires explicit ground projection",
            ));
        }
        Ok(Self {
            space,
            cartesian: None,
            south: f64::INFINITY,
            north: f64::NEG_INFINITY,
            full_turn: false,
            pole_lon: None,
            spans: Vec::new(),
            spans_peak_bytes: 0,
            compact_threshold: INITIAL_COMPACT_THRESHOLD,
            held_band: None,
        })
    }

    pub fn space(&self) -> &GeometrySpace {
        &self.space
    }

    pub fn is_empty(&self) -> bool {
        if self.space.frame.is_geographic() {
            self.held_band.is_none() && self.south > self.north
        } else {
            self.cartesian.is_none()
        }
    }

    /// Incorporate one admitted ground geometry in the state's coordinate space.
    pub fn add(
        &mut self,
        geometry: &Geometry,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        geometry.space.validate_kernel()?;
        if geometry.space != self.space {
            return Err(crate::unsupported_space(
                "Extent members require the same coordinate space",
            ));
        }
        work.charge(1)?;
        if geometry.is_empty() {
            return Ok(());
        }
        if !self.space.frame.is_geographic() {
            work.charge(geometry.position_count())?;
            self.add_cartesian(geometry);
            return Ok(());
        }
        self.add_geographic(geometry, work)
    }

    /// Merge another extent state in the same coordinate space. What this state
    /// keeps of `other` is reserved on `work`; what `other` reserved stays with
    /// the account it was built on.
    pub fn merge(
        &mut self,
        other: Self,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        if self.space != other.space {
            return Err(crate::unsupported_space(
                "Extent states require the same coordinate space",
            ));
        }
        work.charge(1)?;
        let geographic = self.space.frame.is_geographic();
        match extent_step::merge(self.is_empty(), other.is_empty(), geographic, self.holds_band_of(&other)) {
            Merge::Keep => Ok(()),
            Merge::Take => {
                let band = other.held_band.as_ref().map_or(0, |(band, ..)| band.retained_bytes());
                work.allocate(band.saturating_add(other.spans_peak_bytes))?;
                *self = other;
                Ok(())
            },
            Merge::Boxes => {
                if let Some(bounds) = other.cartesian {
                    self.widen_box(bounds);
                }
                Ok(())
            },
            Merge::Spans => self.merge_spans(other, work),
        }
    }

    /// Whether both states hold nothing but the same band.
    fn holds_band_of(&self, other: &Self) -> bool {
        match (&self.held_band, &other.held_band) {
            (Some((band, ..)), Some((other, ..))) => band == other,
            _ => false,
        }
    }

    fn merge_spans(&mut self, mut other: Self, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        self.fold_held_band(work)?;
        if let Some((band, ..)) = other.held_band.take() {
            return self.extend_geographic(&band, work);
        }
        self.widen_latitudes(other.south, other.north);
        self.pole_lon = self.pole_lon.or(other.pole_lon);
        if self.full_turn || other.full_turn {
            self.set_full_turn();
            return Ok(());
        }
        work.charge(other.spans.len())?;
        self.spans.extend(other.spans);
        self.maybe_compact(work)
    }

    /// Current bounding box `[west, south, east, north]` (or `[min_x, min_y, max_x, max_y]`),
    /// where geographic `east` may exceed `180.0` across the antimeridian. A band
    /// that `BoxRegion` drew, alone, answers the latitudes it was drawn from.
    pub fn bounds(&self, work: &mut GeometryWork) -> Result<Option<[f64; 4]>, GeometryRefusal> {
        work.charge(1)?;
        if !self.space.frame.is_geographic() {
            return Ok(self.cartesian);
        }
        if let Some((_, south, north)) = &self.held_band {
            return Ok(Some([-180.0, *south, 180.0, *north]));
        }
        let (west, east) = match extent_step::longitudes(self.south > self.north, self.full_turn, self.spans.len()) {
            Longitudes::None => return Ok(None),
            Longitudes::Every => (-180.0, 180.0),
            Longitudes::Pole => self.pole_lon.map_or((0.0, 0.0), |lon| (lon, lon)),
            Longitudes::Spans => {
                work.charge(self.spans.len())?;
                arcs::covering(self.spans.iter().copied())
            },
        };
        Ok(Some([west, self.south, east, self.north]))
    }

    /// Finish the extent reduction, emitting an admissible bounding geometry in
    /// the declared space or `None` if no non-empty geometry was added.
    pub fn finish(mut self, work: &mut GeometryWork) -> Result<Option<Geometry>, GeometryRefusal> {
        work.charge(1)?;
        if !self.space.frame.is_geographic() {
            let Some(bounds) = self.cartesian else {
                return Ok(None);
            };
            let geom = cartesian_box_geometry(bounds, self.space);
            work.allocate(geom.retained_bytes())?;
            return Ok(Some(geom));
        }
        if let Some((band, _, _)) = self.held_band.take() {
            return Ok(Some(band));
        }
        let Some([west, south, east, north]) = self.bounds(work)? else {
            return Ok(None);
        };
        let region = BoxRegion { west, south, east: wrapped_east(east), north };
        let geom = with_space(region.geometry(), &self.space);
        work.allocate(geom.retained_bytes())?;
        Ok(Some(geom))
    }

    fn add_cartesian(&mut self, geometry: &Geometry) {
        geometry.for_each(|p| self.widen_box([p[0], p[1], p[0], p[1]]));
    }

    fn widen_box(&mut self, [west, south, east, north]: [f64; 4]) {
        self.cartesian = Some(match self.cartesian {
            None => [west, south, east, north],
            Some(b) => [b[0].min(west), b[1].min(south), b[2].max(east), b[3].max(north)],
        });
    }

    fn widen_latitudes(&mut self, south: f64, north: f64) {
        self.south = self.south.min(south);
        self.north = self.north.max(north);
    }

    /// Give up the fixed point: the held band counts by its arcs from here on.
    fn fold_held_band(&mut self, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        if let Some((band, _, _)) = self.held_band.take() {
            self.extend_geographic(&band, work)?;
            work.release(band.retained_bytes());
        }
        Ok(())
    }

    fn set_full_turn(&mut self) {
        self.full_turn = true;
        self.spans.clear();
    }

    fn add_geographic(
        &mut self,
        geometry: &Geometry,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        if let Some((held, _, _)) = &self.held_band {
            work.charge(geometry.position_count())?;
            if held == geometry {
                return Ok(());
            }
            self.fold_held_band(work)?;
        } else if self.south > self.north
            && let Some((south, north)) = drawn_band(geometry, work)?
        {
            let band = geometry.clone();
            work.allocate(band.retained_bytes())?;
            self.held_band = Some((band, south, north));
            return Ok(());
        }
        self.extend_geographic(geometry, work)
    }

    fn extend_geographic(
        &mut self,
        geometry: &Geometry,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        if let Coords::Collection(members) = &geometry.coords {
            for member in members {
                if !member.is_empty() {
                    self.extend_geographic(member, work)?;
                }
            }
            return Ok(());
        }
        self.extend_part(geometry, work)
    }

    fn extend_part(&mut self, geometry: &Geometry, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        work.charge(geometry.position_count().saturating_add(1))?;
        // A pole on a ring is no interior point: its longitudes are those of the arcs that meet there.
        for polygon in geometry.polygons() {
            let [north, south] = arcs::poles_within(polygon, arcs::poles_clear_on_left, work)?;
            self.hold_poles(north, south);
        }
        geometry.for_each(|&p| self.hold_position(p));
        let rings = geometry.polygons().into_iter().flatten();
        for path in geometry.lines().into_iter().chain(rings) {
            work.charge(path.len())?;
            for (a, b) in path.iter().zip(path.iter().skip(1)) {
                self.hold_edge(*a, *b);
            }
        }
        self.maybe_compact(work)
    }

    fn hold_poles(&mut self, north: bool, south: bool) {
        if north {
            self.north = 90.0;
            self.set_full_turn();
        }
        if south {
            self.south = -90.0;
            self.set_full_turn();
        }
    }

    fn hold_position(&mut self, p: Pos) {
        self.widen_latitudes(p[1], p[1]);
        let pole = p[1].abs() >= 90.0;
        if extent_step::names_pole(pole, self.pole_lon.is_some()) {
            self.pole_lon = Some(if p[0] == 180.0 { -180.0 } else { p[0] });
        }
        if extent_step::widens(pole, self.full_turn) {
            self.push_interval(p[0], p[0]);
        }
    }

    /// An arc that ends at a pole runs along the meridian of its other end, which counts as a position. Only one that
    /// passes over a pole meets every longitude.
    fn hold_edge(&mut self, a: Pos, b: Pos) {
        let [west, south, east, north] = arcs::covering_arc_bounds(a, b);
        self.widen_latitudes(south, north);
        let ends_at_pole = a[1].abs() >= 90.0 || b[1].abs() >= 90.0;
        if extent_step::widens(ends_at_pole, self.full_turn) {
            self.push_interval(west, east);
        }
    }

    fn push_interval(&mut self, west: f64, east: f64) {
        let length = east - west;
        if length.is_nan() || length >= 360.0 {
            self.set_full_turn();
            return;
        }
        let shift = (west + 180.0).div_euclid(360.0) * 360.0;
        let start = arcs::add_down(west, -shift);
        let end = arcs::add_up(east, -shift);
        if end > 180.0 {
            self.spans.push((start, 180.0));
            self.spans.push((-180.0, arcs::add_up(end, -360.0)));
        } else {
            self.spans.push((start, end));
        }
    }

    fn maybe_compact(&mut self, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        if self.full_turn {
            self.spans.clear();
            return Ok(());
        }
        if self.spans.len() >= self.compact_threshold {
            let n = self.spans.len();
            let log = (usize::BITS - n.leading_zeros()) as usize;
            work.charge(n.saturating_mul(log.max(1)))?;
            compact_spans(&mut self.spans);
            if let [only] = self.spans.as_slice()
                && only.0 <= -180.0
                && only.1 >= 180.0
            {
                self.set_full_turn();
                return Ok(());
            }
            self.compact_threshold = self
                .spans
                .len()
                .saturating_mul(2)
                .max(INITIAL_COMPACT_THRESHOLD);
        }
        let bytes = self.spans.len().saturating_mul(std::mem::size_of::<(f64, f64)>());
        if bytes > self.spans_peak_bytes {
            work.allocate(bytes - self.spans_peak_bytes)?;
            self.spans_peak_bytes = bytes;
        }
        Ok(())
    }
}

/// The longitude of an east side, which `State::bounds` counts on past the antimeridian.
pub fn wrapped_east(east: f64) -> f64 {
    if east > 180.0 { arcs::add_up(east, -360.0).min(180.0) } else { east }
}

/// Convenience reducer mirroring `union::reduce`.
pub fn reduce(
    values: impl IntoIterator<Item = Geometry>,
    space: &GeometrySpace,
    work: &mut GeometryWork,
) -> Result<Option<Geometry>, GeometryRefusal> {
    work.scoped(|work| {
        let mut state = State::new(space.clone())?;
        for value in values {
            state.add(&value, work)?;
        }
        state.finish(work)
    })
}

fn compact_spans(spans: &mut Vec<(f64, f64)>) {
    spans.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
    spans.dedup_by(|next, prior| {
        if next.0 > prior.1 {
            return false;
        }
        prior.1 = prior.1.max(next.1);
        true
    });
}

fn cartesian_box_geometry([min_x, min_y, max_x, max_y]: [f64; 4], space: GeometrySpace) -> Geometry {
    let (kind, coords) = if min_x == max_x && min_y == max_y {
        (Kind::Point, Coords::Point([min_x, min_y]))
    } else if min_x == max_x || min_y == max_y {
        (Kind::LineString, Coords::Points(vec![[min_x, min_y], [max_x, max_y]]))
    } else {
        (
            Kind::Polygon,
            Coords::Lines(vec![vec![
                [min_x, min_y],
                [max_x, min_y],
                [max_x, max_y],
                [min_x, max_y],
                [min_x, min_y],
            ]]),
        )
    };
    Geometry::new(kind, coords, space)
}

fn with_space(mut geometry: Geometry, space: &GeometrySpace) -> Geometry {
    geometry.space = space.clone();
    if let Coords::Collection(members) = &mut geometry.coords {
        for member in members {
            *member = with_space(
                std::mem::replace(
                    member,
                    Geometry::new(Kind::Point, Coords::Empty, space.clone()),
                ),
                space,
            );
        }
    }
    geometry
}

/// The latitudes of a band around every longitude, when `geometry` is exactly
/// what `BoxRegion::geometry` draws for them. Any other ring along a parallel
/// counts by its arcs: they bow toward the nearer pole, by up to 45 degrees,
/// and leave the band wherever that pole is not on the ring's left.
fn drawn_band(geometry: &Geometry, work: &mut GeometryWork) -> Result<Option<(f64, f64)>, GeometryRefusal> {
    let Some((south, north)) = band_candidate(geometry) else {
        return Ok(None);
    };
    work.scoped(|work| {
        let region = BoxRegion { west: -180.0, south, east: 180.0, north };
        let drawn = with_space(region.geometry(), &geometry.space);
        work.allocate(drawn.retained_bytes())?;
        work.charge(geometry.position_count().saturating_add(drawn.position_count()))?;
        Ok((drawn == *geometry).then_some((south, north)))
    })
}

/// The latitudes that a drawn band of the shape of `geometry` would have,
/// from where its rings start.
fn band_candidate(geometry: &Geometry) -> Option<(f64, f64)> {
    match &geometry.coords {
        Coords::Collection(members) => (members.len() == 2).then_some((-90.0, 90.0)),
        Coords::Polygons(polygons) if polygons.len() == 1 => band_of_rings(&polygons[0]),
        _ => None,
    }
}

/// The latitudes of a drawn band whose polygon has these rings. The southern
/// parallel is drawn from -180 and the northern one from 180.
fn band_of_rings(rings: &[Vec<Pos>]) -> Option<(f64, f64)> {
    let &[longitude, latitude] = rings.first()?.first()?;
    let &[hole_longitude, hole_latitude] = rings.last()?.first()?;
    match extent_step::drawn_band(
        rings.len(),
        longitude == -180.0,
        longitude == 180.0,
        hole_longitude == 180.0,
        latitude < hole_latitude,
    ) {
        DrawnBand::None => None,
        DrawnBand::ToTheNorthPole => Some((latitude, 90.0)),
        DrawnBand::ToTheSouthPole => Some((-90.0, latitude)),
        DrawnBand::Between => Some((latitude, hole_latitude)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CoordinateFrame, GeometryRefusalCode, Gv, LinearUnit, SegmentModel, LARGE};

    fn cartesian_space() -> GeometrySpace {
        GeometrySpace {
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: LinearUnit::metre(),
            },
            segments: SegmentModel::CoordinateLinear,
            ..GeometrySpace::wgs84_xy()
        }
    }

    #[test]
    fn extent_enforces_ground_space_even_on_empty_inputs() {
        let xyz = GeometrySpace::wgs84_xyz();
        let err = State::new(xyz.clone()).err().expect("XYZ must be refused");
        assert_eq!(err.code, GeometryRefusalCode::UnsupportedCoordinateSpace);
        let empty = Geometry::new(Kind::Point, Coords::Empty, xyz);
        let mut state = State::new(GeometrySpace::wgs84_xy()).expect("wgs84 xy");
        let err = state
            .add(&empty, &mut GeometryWork::default())
            .expect_err("mismatched XYZ empty must be refused");
        assert_eq!(err.code, GeometryRefusalCode::UnsupportedCoordinateSpace);
    }

    #[test]
    fn extent_handles_cartesian_wgs84_and_sphere_spaces() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();

        // Cartesian points -> admissible Polygon.
        let cart = cartesian_space();
        let mut state = State::new(cart.clone())?;
        state.add(&Geometry::new(Kind::Point, Coords::Point([1.0, 2.0]), cart.clone()), &mut work)?;
        state.add(&Geometry::new(Kind::Point, Coords::Point([4.0, 6.0]), cart.clone()), &mut work)?;
        assert_eq!(state.bounds(&mut work)?, Some([1.0, 2.0, 4.0, 6.0]));
        let result = state.finish(&mut work)?.expect("cartesian extent");
        assert_eq!(result.kind, Kind::Polygon);
        assert_eq!(result.space, cart);
        let json_val: serde_json::Value = serde_json::from_str(&result.js_json()).expect("json");
        crate::admit_geometry(&Gv::from(&json_val), &cart, &LARGE)?;

        // Wgs84Sphere preserves sphere space across antimeridian & full-globe extent.
        let sphere = GeometrySpace::wgs84_sphere(6_371_000.0).expect("sphere");
        let mut s_state = State::new(sphere.clone())?;
        s_state.add(&Geometry::new(Kind::Point, Coords::Point([179.0, -5.0]), sphere.clone()), &mut work)?;
        s_state.add(&Geometry::new(Kind::Point, Coords::Point([-179.0, 5.0]), sphere.clone()), &mut work)?;
        let s_result = s_state.finish(&mut work)?.expect("sphere extent");
        assert_eq!(s_result.space, sphere);
        let s_json: serde_json::Value = serde_json::from_str(&s_result.js_json()).expect("json");
        crate::admit_geometry(&Gv::from(&s_json), &sphere, &LARGE)?;

        // Full-globe extent in sphere space keeps sphere space on all collection members and admits cleanly.
        let mut globe = State::new(sphere.clone())?;
        let everything = with_space(
            BoxRegion { west: -180.0, south: -90.0, east: 180.0, north: 90.0 }.geometry(),
            &sphere,
        );
        globe.add(&everything, &mut work)?;
        let finished = globe.finish(&mut work)?.expect("globe extent");
        assert_eq!(finished.space, sphere);
        let g_json: serde_json::Value = serde_json::from_str(&finished.js_json()).expect("json");
        crate::admit_geometry(&Gv::from(&g_json), &sphere, &LARGE)?;
        Ok(())
    }

    fn wkt(text: &str) -> Geometry {
        crate::wkt::decode_with_work(text, &GeometrySpace::wgs84_xy(), &LARGE, &mut GeometryWork::default())
            .expect("admitted")
    }

    fn extent_of(members: &[&Geometry]) -> ([f64; 4], Geometry) {
        let mut work = GeometryWork::default();
        let mut state = State::new(GeometrySpace::wgs84_xy()).expect("wgs84 xy");
        for member in members {
            state.add(member, &mut work).expect("added");
        }
        let bounds = state.bounds(&mut work).expect("bounds").expect("not empty");
        (bounds, state.finish(&mut work).expect("finished").expect("not empty"))
    }

    #[test]
    fn extent_covers_rings_along_a_parallel_that_bow_outward() -> Result<(), GeometryRefusal> {
        // The arcs reach atan(tan(45) / cos(60)) = 63.4349488 degrees.
        let north_cap = wkt("POLYGON ((0 -45, 120 -45, -120 -45, 0 -45))");
        let south_cap = wkt("POLYGON ((0 45, -120 45, 120 45, 0 45))");
        let band = wkt("POLYGON ((0 -45, 120 -45, -120 -45, 0 -45), (0 45, -120 45, 120 45, 0 45))");
        for (input, south, north) in [(&north_cap, -63.43, 90.0), (&south_cap, -90.0, 63.43), (&band, -63.43, 63.43)] {
            let (bounds, result) = extent_of(&[input]);
            assert!(bounds[0] == -180.0 && bounds[2] == 180.0, "{bounds:?}");
            assert!(bounds[1] <= south && bounds[1] >= south - 0.01, "{bounds:?}");
            assert!(bounds[3] >= north && bounds[3] <= north + 0.01, "{bounds:?}");
            assert!(crate::predicates::covered_by(input, &result, &mut GeometryWork::default())?, "{bounds:?}");
        }
        // Inward arcs add nothing beyond the parallel.
        for (input, south, north) in [
            ("POLYGON ((0 45, 120 45, -120 45, 0 45))", 45.0, 90.0),
            ("POLYGON ((0 -45, -120 -45, 120 -45, 0 -45))", -90.0, -45.0),
        ] {
            let input = wkt(input);
            let (bounds, result) = extent_of(&[&input]);
            assert_eq!(bounds, [-180.0, south, 180.0, north]);
            assert!(crate::predicates::covered_by(&input, &result, &mut GeometryWork::default())?);
        }
        Ok(())
    }

    #[test]
    fn a_held_band_counts_by_its_arcs_once_it_is_not_alone() -> Result<(), GeometryRefusal> {
        let band = BoxRegion { west: -180.0, south: -20.0, east: 180.0, north: 20.0 }.geometry();
        let point = wkt("POINT (12 0)");
        for members in [[&band, &point], [&point, &band]] {
            let (bounds, result) = extent_of(&members);
            assert!(bounds[1] < -20.0 && bounds[1] > -20.001 && bounds[3] > 20.0 && bounds[3] < 20.001, "{bounds:?}");
            assert!(crate::predicates::covered_by(&band, &result, &mut GeometryWork::default())?);
        }

        // Merged states take over a band, keep an equal one and fold another.
        let mut work = GeometryWork::default();
        let state_of = |member: &Geometry, work: &mut GeometryWork| {
            let mut state = State::new(GeometrySpace::wgs84_xy())?;
            state.add(member, work)?;
            Ok::<_, GeometryRefusal>(state)
        };
        let mut merged = State::new(GeometrySpace::wgs84_xy())?;
        merged.merge(state_of(&band, &mut GeometryWork::default())?, &mut work)?;
        merged.merge(state_of(&band, &mut GeometryWork::default())?, &mut work)?;
        assert_eq!(merged.bounds(&mut work)?, Some([-180.0, -20.0, 180.0, 20.0]));
        merged.merge(state_of(&point, &mut GeometryWork::default())?, &mut work)?;
        let bounds = merged.bounds(&mut work)?.expect("bounds");
        assert!(bounds[1] < -20.0 && bounds[3] > 20.0, "{bounds:?}");
        Ok(())
    }

    #[test]
    fn an_arc_that_ends_at_a_pole_keeps_to_its_meridian() {
        for (input, expected) in [
            ("LINESTRING (10 0, 10 90)", [10.0, 0.0, 10.0, 90.0]),
            ("LINESTRING (10 0, 0 -90)", [10.0, -90.0, 10.0, 0.0]),
            ("POLYGON ((0 0, 10 0, 0 90, 0 0))", [0.0, 0.0, 10.0, 90.0]),
        ] {
            assert_eq!(extent_of(&[&wkt(input)]).0, expected, "{input}");
        }
        // One that passes over the pole meets every longitude.
        let (over, _) = extent_of(&[&wkt("LINESTRING (10 80, -170 80)")]);
        assert_eq!(over, [-180.0, 80.0, 180.0, 90.0]);
    }

    #[test]
    fn extent_preserves_band_fixed_point_and_compacts_streaming_spans() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let wgs84 = GeometrySpace::wgs84_xy();

        for region in [
            BoxRegion { west: -180.0, south: 10.0, east: 180.0, north: 20.0 },
            BoxRegion { west: -180.0, south: 80.0, east: 180.0, north: 90.0 },
            BoxRegion { west: -180.0, south: -90.0, east: 180.0, north: -80.0 },
            BoxRegion { west: -180.0, south: -90.0, east: 180.0, north: 90.0 },
        ] {
            let band = region.geometry();
            let mut state = State::new(wgs84.clone())?;
            state.add(&band, &mut work)?;
            state.add(&band, &mut work)?;
            let out = state.finish(&mut work)?.expect("band");
            assert_eq!(out, band, "band was not a fixed point");
            let val: serde_json::Value = serde_json::from_str(&out.js_json()).expect("json");
            crate::admit_geometry(&Gv::from(&val), &wgs84, &LARGE)?;
        }

        // Streaming 4,000 overlapping segments compacts spans cleanly under bounded work.
        let mut stream = State::new(wgs84.clone())?;
        for i in 0..4_000 {
            let lon = -10.0 + (i % 200) as f64 * 0.1;
            let line = Geometry::new(
                Kind::LineString,
                Coords::Points(vec![[lon, 0.0], [lon + 0.5, 1.0]]),
                wgs84.clone(),
            );
            stream.add(&line, &mut work)?;
        }
        assert!(stream.spans.len() < INITIAL_COMPACT_THRESHOLD, "spans did not compact: {}", stream.spans.len());
        let bounds = stream.bounds(&mut work)?.expect("stream bounds");
        assert!((bounds[0] - (-10.0)).abs() < 1e-9 && (bounds[2] - 10.4).abs() < 1e-9, "{bounds:?}");
        Ok(())
    }
}
