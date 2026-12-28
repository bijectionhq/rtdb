//! Streaming spatial extent reduction in a declared ground coordinate space.
//! Cartesian frames accumulate exact min/max bounds; geographic frames
//! (WGS84 ellipsoid and sphere) accumulate normalized longitude spans with
//! periodic compaction, held-pole detection, and band fixed-point preservation.
use crate::{
    arcs::{self, Ring},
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

    /// Merge another extent state in the same coordinate space.
    pub fn merge(
        &mut self,
        mut other: Self,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        if self.space != other.space {
            return Err(crate::unsupported_space(
                "Extent states require the same coordinate space",
            ));
        }
        work.charge(1)?;
        if other.is_empty() {
            return Ok(());
        }
        if self.is_empty() {
            *self = other;
            return Ok(());
        }
        if !self.space.frame.is_geographic() {
            if let (Some(a), Some(b)) = (self.cartesian, other.cartesian) {
                self.cartesian = Some([
                    a[0].min(b[0]),
                    a[1].min(b[1]),
                    a[2].max(b[2]),
                    a[3].max(b[3]),
                ]);
            }
            return Ok(());
        }
        if let (Some((a, _, _)), Some((b, _, _))) = (&self.held_band, &other.held_band)
            && a == b
        {
            return Ok(());
        }
        self.fold_held_band();
        other.fold_held_band();
        self.south = self.south.min(other.south);
        self.north = self.north.max(other.north);
        if self.pole_lon.is_none() {
            self.pole_lon = other.pole_lon;
        }
        if self.full_turn || other.full_turn {
            self.set_full_turn();
            return Ok(());
        }
        work.charge(other.spans.len())?;
        self.spans.extend(other.spans);
        self.maybe_compact(work)
    }

    /// Current bounding box `[west, south, east, north]` (or `[min_x, min_y, max_x, max_y]`),
    /// where geographic `east` may exceed `180.0` across the antimeridian.
    pub fn bounds(&self, work: &mut GeometryWork) -> Result<Option<[f64; 4]>, GeometryRefusal> {
        work.charge(1)?;
        if !self.space.frame.is_geographic() {
            return Ok(self.cartesian);
        }
        if let Some((_, south, north)) = &self.held_band {
            return Ok(Some([-180.0, *south, 180.0, *north]));
        }
        if self.south > self.north {
            return Ok(None);
        }
        if self.full_turn {
            return Ok(Some([-180.0, self.south, 180.0, self.north]));
        }
        if self.spans.is_empty() {
            let lon = self.pole_lon.unwrap_or(0.0);
            return Ok(Some([lon, self.south, lon, self.north]));
        }
        work.charge(self.spans.len())?;
        let (west, east) = arcs::covering(self.spans.iter().copied());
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
        geometry.for_each(|p| {
            self.cartesian = Some(match self.cartesian {
                None => [p[0], p[1], p[0], p[1]],
                Some(b) => [b[0].min(p[0]), b[1].min(p[1]), b[2].max(p[0]), b[3].max(p[1])],
            });
        });
    }

    fn fold_held_band(&mut self) {
        if let Some((_, south, north)) = self.held_band.take() {
            self.south = self.south.min(south);
            self.north = self.north.max(north);
            self.set_full_turn();
        }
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
        if self.south > self.north {
            if let Some((held, _, _)) = &self.held_band {
                if held == geometry {
                    return Ok(());
                }
                self.fold_held_band();
            } else if let Some((bs, bn)) = band_latitudes(geometry) {
                work.charge(geometry.position_count())?;
                work.allocate_retained(geometry.retained_bytes())?;
                self.held_band = Some((geometry.clone(), bs, bn));
                return Ok(());
            }
        }
        if let Some((bs, bn)) = band_latitudes(geometry) {
            work.charge(geometry.position_count())?;
            self.south = self.south.min(bs);
            self.north = self.north.max(bn);
            self.set_full_turn();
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
        work.charge(geometry.position_count().saturating_add(1))?;
        self.record_ring_poles(geometry, work)?;
        geometry.for_each(|&p| {
            self.south = self.south.min(p[1]);
            self.north = self.north.max(p[1]);
            if p[1].abs() >= 90.0 {
                if self.pole_lon.is_none() {
                    self.pole_lon = Some(if p[0] == 180.0 { -180.0 } else { p[0] });
                }
            } else if !self.full_turn {
                self.push_interval(p[0], p[0]);
            }
        });
        let rings = geometry.polygons().into_iter().flatten();
        for path in geometry.lines().into_iter().chain(rings) {
            work.charge(path.len())?;
            for pair in path.windows(2) {
                if let [a, b] = pair {
                    let [west, bottom, east, top] = arcs::arc_bounds(*a, *b);
                    self.south = self.south.min(bottom);
                    self.north = self.north.max(top);
                    if !self.full_turn {
                        self.push_interval(west, east);
                    }
                }
            }
        }
        self.maybe_compact(work)
    }

    fn record_ring_poles(
        &mut self,
        geometry: &Geometry,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        for polygon in geometry.polygons() {
            let Some((shell, holes)) = polygon.split_first() else {
                continue;
            };
            let Some(shell_ring) = work.scoped(|work| Ring::of_positions(true, shell, work))? else {
                continue;
            };
            let mut poles = [shell_ring.left_contains(0), shell_ring.left_contains(1)];
            for hole in holes {
                if !poles[0] && !poles[1] {
                    break;
                }
                let Some(ring) = work.scoped(|work| Ring::of_positions(true, hole, work))? else {
                    continue;
                };
                poles[0] &= ring.left_contains(0);
                poles[1] &= ring.left_contains(1);
            }
            if poles[0] {
                self.north = 90.0;
                self.set_full_turn();
            }
            if poles[1] {
                self.south = -90.0;
                self.set_full_turn();
            }
        }
        Ok(())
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
            work.allocate_retained(bytes - self.spans_peak_bytes)?;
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

/// Recognizes a closed full-turn parallel ring at constant latitude `lat` (`|lat| < 90`),
/// returning `(lat, eastward)` where `eastward == true` encloses the North Pole and
/// `eastward == false` encloses the South Pole.
fn parallel_ring(ring: &[Pos]) -> Option<(f64, bool)> {
    if ring.len() < 4 || ring.first() != ring.last() {
        return None;
    }
    let &[_, lat] = ring.first()?;
    if lat.abs() >= 90.0 {
        return None;
    }
    let mut eastward: Option<bool> = None;
    let mut sweep = 0.0_f64;
    for pair in ring.windows(2) {
        let [a, b] = pair else { return None };
        if a[1] != lat || b[1] != lat {
            return None;
        }
        let step = (b[0] - a[0]).rem_euclid(360.0);
        if step == 0.0 || step == 180.0 {
            return None;
        }
        let dir = step < 180.0;
        match eastward {
            None => eastward = Some(dir),
            Some(prev) if prev != dir => return None,
            Some(_) => {},
        }
        sweep += if dir { step } else { 360.0 - step };
    }
    if (sweep - 360.0).abs() > 1e-6 {
        return None;
    }
    eastward.map(|dir| (lat, dir))
}

/// If `geometry` is a latitude band (`Band::Between`, polar cap, or full globe),
/// returns its exact `(south, north)` latitudes without arc-bow inflation.
fn band_latitudes(geometry: &Geometry) -> Option<(f64, f64)> {
    match &geometry.coords {
        Coords::Lines(rings) if geometry.kind == Kind::Polygon => rings_band_latitudes(rings),
        Coords::Polygons(polygons) if geometry.kind == Kind::MultiPolygon => {
            let [rings] = polygons.as_slice() else { return None };
            rings_band_latitudes(rings)
        },
        Coords::Collection(members) => {
            let [first, second] = members.as_slice() else { return None };
            let (first_lat, first_east) = single_polygon_parallel(first)?;
            let (second_lat, second_east) = single_polygon_parallel(second)?;
            (first_lat == 0.0 && second_lat == 0.0 && first_east != second_east)
                .then_some((-90.0, 90.0))
        },
        _ => None,
    }
}

fn single_polygon_parallel(geometry: &Geometry) -> Option<(f64, bool)> {
    let Coords::Lines(rings) = &geometry.coords else { return None };
    if geometry.kind != Kind::Polygon {
        return None;
    }
    let [ring] = rings.as_slice() else { return None };
    parallel_ring(ring)
}

fn rings_band_latitudes(rings: &[Vec<Pos>]) -> Option<(f64, f64)> {
    match rings {
        [only] => {
            let (lat, east) = parallel_ring(only)?;
            Some(if east { (lat, 90.0) } else { (-90.0, lat) })
        },
        [shell, hole] => {
            let (south, shell_east) = parallel_ring(shell)?;
            let (north, hole_east) = parallel_ring(hole)?;
            (shell_east && !hole_east && south < north).then_some((south, north))
        },
        _ => None,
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
