//! Streaming spatial extent reduction in a declared ground coordinate space.
//! Cartesian frames accumulate exact min/max bounds; geographic frames
//! (WGS84 ellipsoid and sphere) accumulate longitude spans with periodic
//! compaction and pole detection. Latitudes are those of the arcs and not only
//! of their ends. The ends of a span are the longitudes of the members, as they
//! were written. A band that `BoxRegion` draws is kept as it is while it is the
//! only member, so an extent of an extent does not grow.
use crate::{
    arcs,
    extent_step::{self, DrawnBand, Longitudes, Merge},
    predicates::{cover, BoxRegion},
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Pos,
};

/// The spans that are kept before the first compaction.
const INITIAL_COMPACT_THRESHOLD: usize = 1024;
const SPAN_BYTES: usize = std::mem::size_of::<(f64, f64)>();

/// Streaming extent accumulator, usable by SQL `ST_Extent` and external
/// accumulators alike. Enforces ground (XY) space on construction and every
/// addition, including empty inputs.
///
/// A state reserves the spans that it keeps and gives nothing back before the
/// account ends, so its calls may each run in a scope of their own. A call that
/// is refused leaves what the state holds as it was.
pub struct State {
    space: GeometrySpace,
    cartesian: Option<[f64; 4]>,
    reach: Reach,
    /// The bytes reserved for spans.
    reserved: usize,
    compact_threshold: usize,
    /// While a band is held, nothing else was added.
    held_band: Option<Band>,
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
            reach: Reach::empty(),
            reserved: 0,
            compact_threshold: INITIAL_COMPACT_THRESHOLD,
            held_band: None,
        })
    }

    pub fn space(&self) -> &GeometrySpace {
        &self.space
    }

    pub fn is_empty(&self) -> bool {
        if self.space.frame.is_geographic() {
            self.held_band.is_none() && self.reach.is_empty()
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

    /// Merge another extent state in the same coordinate space, built on the
    /// same account. What `other` reserved becomes this state's.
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
        let one_band = self.held_band.is_some() && self.held_band == other.held_band;
        match extent_step::merge(self.is_empty(), other.is_empty(), geographic, one_band) {
            Merge::Keep => Ok(()),
            Merge::Take => {
                *self = other;
                Ok(())
            },
            Merge::Boxes => {
                if let Some(bounds) = other.cartesian {
                    self.widen_box(bounds);
                }
                Ok(())
            },
            Merge::Spans => {
                let mut added = self.reach_of_bands([self.held_band, other.held_band], work)?;
                added.absorb(other.reach);
                self.join(added, other.reserved, work)
            },
        }
    }

    /// Current bounding box `[west, south, east, north]` (or `[min_x, min_y, max_x, max_y]`).
    /// A geographic box whose `east` is less than its `west` crosses the
    /// antimeridian. A band that `BoxRegion` drew, alone, answers the latitudes
    /// it was drawn from.
    pub fn bounds(&self, work: &mut GeometryWork) -> Result<Option<[f64; 4]>, GeometryRefusal> {
        work.charge(1)?;
        if !self.space.frame.is_geographic() {
            return Ok(self.cartesian);
        }
        match self.held_band {
            Some(band) => Ok(Some([-180.0, band.south, 180.0, band.north])),
            None => self.reach.bounds(work),
        }
    }

    /// Finish the extent reduction, emitting an admissible geometry in the
    /// declared space that covers every member, or `None` if no non-empty
    /// geometry was added.
    pub fn finish(self, work: &mut GeometryWork) -> Result<Option<Geometry>, GeometryRefusal> {
        work.charge(1)?;
        let geometry = if !self.space.frame.is_geographic() {
            self.cartesian.map(|bounds| cartesian_box_geometry(bounds, self.space))
        } else if let Some(band) = self.held_band {
            Some(band.geometry(&self.space))
        } else {
            self.reach.bounds(work)?.map(|bounds| with_space(collapsed(bounds).cover(), &self.space))
        };
        if let Some(geometry) = &geometry {
            work.allocate(geometry.retained_bytes())?;
        }
        Ok(geometry)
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

    fn add_geographic(
        &mut self,
        geometry: &Geometry,
        work: &mut GeometryWork,
    ) -> Result<(), GeometryRefusal> {
        if self.reach.is_empty() {
            let band = drawn_band(geometry, work)?;
            if band.is_some() && (self.held_band.is_none() || self.held_band == band) {
                self.held_band = band;
                return Ok(());
            }
        }
        // A held band counts by its arcs from here on.
        let mut added = self.reach_of_bands([self.held_band, None], work)?;
        work.scoped(|work| added.extend(geometry, work))?;
        self.join(added, 0, work)
    }

    /// What the arcs of these bands reach.
    fn reach_of_bands(&self, bands: [Option<Band>; 2], work: &mut GeometryWork) -> Result<Reach, GeometryRefusal> {
        work.scoped(|work| {
            let mut reach = Reach::empty();
            for band in bands.into_iter().flatten() {
                let drawn = band.geometry(&self.space);
                work.allocate(drawn.retained_bytes())?;
                reach.extend(&drawn, work)?;
            }
            Ok(reach)
        })
    }

    /// Widen what is held, which counts a held band too. Nothing is changed before the last charge is accepted, except
    /// that touching spans may be joined. `reserved` bytes were reserved for spans of `added` before.
    fn join(&mut self, added: Reach, reserved: usize, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let mut total = self.reserved.saturating_add(reserved);
        if !self.reach.full_turn && !added.full_turn {
            let count = added.spans.len();
            work.charge(count)?;
            if self.reach.spans.len().saturating_add(count) > self.compact_threshold {
                work.charge(sorting_steps(self.reach.spans.len()))?;
                compact_spans(&mut self.reach.spans);
                let kept = self.reach.spans.len().saturating_add(count);
                self.compact_threshold = kept.saturating_mul(2).max(INITIAL_COMPACT_THRESHOLD);
            }
            let bytes = self.reach.spans.len().saturating_add(count).saturating_mul(SPAN_BYTES);
            work.allocate_retained(bytes.saturating_sub(total))?;
            total = total.max(bytes);
        }
        self.reserved = total;
        self.held_band = None;
        self.reach.absorb(added);
        Ok(())
    }
}

/// The latitudes and the longitudes that some arcs and positions reach.
struct Reach {
    south: f64,
    north: f64,
    full_turn: bool,
    /// The longitude that the first position at a pole was written with.
    pole_lon: Option<f64>,
    /// Whether a position was written at -180 and not only at 180.
    west_seam: bool,
    /// Closed spans, none across the antimeridian, which is -180 where a member is on it.
    spans: Vec<(f64, f64)>,
}

impl Reach {
    fn empty() -> Self {
        Self {
            south: f64::INFINITY,
            north: f64::NEG_INFINITY,
            full_turn: false,
            pole_lon: None,
            west_seam: false,
            spans: Vec::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.south > self.north
    }

    fn widen_latitudes(&mut self, south: f64, north: f64) {
        self.south = self.south.min(south);
        self.north = self.north.max(north);
    }

    fn absorb(&mut self, other: Self) {
        self.widen_latitudes(other.south, other.north);
        self.pole_lon = self.pole_lon.or(other.pole_lon);
        self.west_seam |= other.west_seam;
        self.full_turn |= other.full_turn;
        if self.full_turn {
            self.spans = Vec::new();
        } else {
            self.spans.extend(other.spans);
        }
    }

    fn extend(&mut self, geometry: &Geometry, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
        let count = geometry.position_count();
        work.charge(count.saturating_add(1))?;
        let polygons = geometry.polygons();
        // A pole on a ring is no interior point: its longitudes are those of the arcs that meet there.
        for polygon in &polygons {
            let [north, south] = arcs::poles_within(polygon, arcs::poles_clear_on_left, work)?;
            self.hold_poles(north, south);
        }
        let paths = geometry.lines().into_iter().chain(polygons.into_iter().flatten());
        let edges: usize = paths.clone().map(|path| path.len().saturating_sub(1)).sum();
        work.charge(edges)?;
        if !self.full_turn {
            let batch = extent_step::span_batch(count, edges);
            work.allocate(batch.saturating_mul(SPAN_BYTES))?;
            self.spans.reserve(batch);
        }
        geometry.for_each(|&p| self.hold_position(p));
        for path in paths {
            for (a, b) in path.iter().zip(path.iter().skip(1)) {
                self.hold_edge(*a, *b);
            }
        }
        if self.full_turn {
            self.spans = Vec::new();
        } else if self.spans.len() > INITIAL_COMPACT_THRESHOLD {
            work.charge(sorting_steps(self.spans.len()))?;
            compact_spans(&mut self.spans);
        }
        Ok(())
    }

    fn hold_poles(&mut self, north: bool, south: bool) {
        if north {
            self.north = 90.0;
            self.full_turn = true;
        }
        if south {
            self.south = -90.0;
            self.full_turn = true;
        }
    }

    fn hold_position(&mut self, [longitude, latitude]: Pos) {
        self.widen_latitudes(latitude, latitude);
        self.west_seam |= longitude == -180.0;
        let meridian = one_seam(longitude);
        let pole = latitude.abs() >= 90.0;
        if extent_step::names_pole(pole, self.pole_lon.is_some()) {
            self.pole_lon = Some(meridian);
        }
        if extent_step::widens(pole, self.full_turn) {
            self.spans.push((meridian, meridian));
        }
    }

    /// An arc that ends at a pole runs along the meridian of its other end, which counts as a position. Only one that
    /// passes over a pole meets every longitude.
    fn hold_edge(&mut self, a: Pos, b: Pos) {
        if a[1].abs() >= 90.0 || b[1].abs() >= 90.0 {
            return;
        }
        let [start, south, _, north] = arcs::covering_arc_bounds(a, b);
        self.widen_latitudes(south, north);
        if self.full_turn {
            return;
        }
        if extent_step::polar_arc_step(south == -90.0, north == 90.0) {
            self.full_turn = true;
            return;
        }
        // The bounds count the east on past the antimeridian, so it is taken as the edge has it.
        let (west, east) = (one_seam(start), one_seam(if start == a[0] { b[0] } else { a[0] }));
        let (first, second) = extent_step::arc_spans(east < west, west, east, -180.0, 180.0);
        self.spans.push(first);
        self.spans.extend(second);
    }

    /// The least box around everything, eastward from its west.
    fn bounds(&self, work: &mut GeometryWork) -> Result<Option<[f64; 4]>, GeometryRefusal> {
        let (west, east) = match extent_step::longitudes(self.is_empty(), self.full_turn, self.spans.len()) {
            Longitudes::None => return Ok(None),
            Longitudes::Every => (-180.0, 180.0),
            Longitudes::Pole => self.pole_lon.map_or((0.0, 0.0), |longitude| (longitude, longitude)),
            Longitudes::Spans => work.scoped(|work| {
                work.charge(sorting_steps(self.spans.len()))?;
                work.allocate(self.spans.len().saturating_mul(SPAN_BYTES))?;
                let mut spans = self.spans.clone();
                compact_spans(&mut spans);
                Ok::<_, GeometryRefusal>(longitude_cover(&spans))
            })?,
        };
        // The antimeridian is 180 if no member wrote -180. A full turn has both.
        let seam = if self.west_seam { -180.0 } else { 180.0 };
        let written = |x: f64| extent_step::seam_endpoint(x == -180.0, east == 180.0, x, seam);
        Ok(Some([written(west), self.south, written(east), self.north]))
    }
}

/// The antimeridian by one of its two longitudes.
fn one_seam(longitude: f64) -> f64 {
    if longitude == 180.0 { -180.0 } else { longitude }
}

fn sorting_steps(count: usize) -> usize {
    let log = (usize::BITS - count.leading_zeros()) as usize;
    count.saturating_mul(log.max(1))
}

/// The complement of the widest gap between ordered, disjoint spans. Only widths use arithmetic, so both ends of the answer
/// are ends of spans. Of equal gaps the first counts, and the one across the antimeridian last.
fn longitude_cover(spans: &[(f64, f64)]) -> (f64, f64) {
    let (Some(&(first, _)), Some(&(_, last))) = (spans.first(), spans.last()) else { return (-180.0, 180.0) };
    let mut widest = 0.0;
    let mut cover = (-180.0, 180.0);
    for (&(_, end), &(start, _)) in spans.iter().zip(spans.iter().skip(1)) {
        if start - end > widest {
            widest = start - end;
            cover = (start, end);
        }
    }
    if (180.0 - last) + (first + 180.0) > widest { (first, last) } else { cover }
}

/// The box whose sides in one direction are one side, as the admission of a ring compares them. Meridians in one direction
/// that are not one the short way around are a full turn apart, which has no sides.
fn collapsed([west, south, east, north]: [f64; 4]) -> BoxRegion {
    let (west, east) = if arcs::direction([west, 0.0]) != arcs::direction([east, 0.0]) {
        (west, east)
    } else if cover::eastward_span(west, east) < 180.0 {
        (west, west)
    } else {
        (-180.0, 180.0)
    };
    let level = arcs::direction([west, south]);
    let (south, north) = if level != arcs::direction([west, north]) {
        (south, north)
    } else if level == arcs::direction([west, 0.0]) {
        (0.0, 0.0)
    } else {
        (south, south)
    };
    BoxRegion { west, south, east, north }
}

/// The bounds of one geometry as [`State::bounds`] has them, where a drawn band counts by its arcs like any other polygon.
pub fn bounds(geometry: &Geometry, work: &mut GeometryWork) -> Result<Option<[f64; 4]>, GeometryRefusal> {
    let mut state = State::new(geometry.space.clone())?;
    if !geometry.space.frame.is_geographic() {
        state.add(geometry, work)?;
        return state.bounds(work);
    }
    work.scoped(|work| {
        if !geometry.is_empty() {
            state.reach.extend(geometry, work)?;
        }
        state.reach.bounds(work)
    })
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

/// A band around every longitude as `BoxRegion` draws it.
#[derive(Clone, Copy, PartialEq)]
struct Band {
    drawing: Drawing,
    south: f64,
    north: f64,
}

/// By which method of `BoxRegion` a band is drawn.
#[derive(Clone, Copy, PartialEq)]
enum Drawing {
    /// `geometry`, with the latitudes of the box.
    Box,
    /// `cover`, with the latitudes at which its parallels are drawn.
    Cover,
}

impl Band {
    fn geometry(self, space: &GeometrySpace) -> Geometry {
        let Self { drawing, south, north } = self;
        let drawn = match drawing {
            Drawing::Box => BoxRegion { west: -180.0, south, east: 180.0, north }.geometry(),
            Drawing::Cover => {
                let (kind, coords) = cover::band_drawn_at(south, north);
                Geometry::new(kind, coords, space.clone())
            },
        };
        with_space(drawn, space)
    }
}

/// Whether a geometry is a band around every longitude, or all of the Earth, exactly as `BoxRegion` draws it. Its extent is
/// itself.
pub fn is_drawn_band(geometry: &Geometry, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    Ok(drawn_band(geometry, work)?.is_some())
}

/// The band that `geometry` is, when it is exactly what `BoxRegion` draws for
/// it. Any other ring along a parallel counts by its arcs: they bow toward the
/// nearer pole, by up to 45 degrees, and leave the band wherever that pole is
/// not on the ring's left.
fn drawn_band(geometry: &Geometry, work: &mut GeometryWork) -> Result<Option<Band>, GeometryRefusal> {
    let candidates = band_candidates(geometry);
    if candidates == [None; 2] || !geometry.space.frame.is_geographic() {
        return Ok(None);
    }
    work.scoped(|work| {
        for band in candidates.into_iter().flatten() {
            let drawn = band.geometry(&geometry.space);
            work.allocate(drawn.retained_bytes())?;
            work.charge(geometry.position_count().saturating_add(drawn.position_count()))?;
            if drawn == *geometry {
                return Ok(Some(band));
            }
        }
        Ok(None)
    })
}

/// The bands that a geometry of the shape of `geometry` can be, from where its
/// rings start.
fn band_candidates(geometry: &Geometry) -> [Option<Band>; 2] {
    let band = |drawing: Drawing, (south, north): (f64, f64)| Some(Band { drawing, south, north });
    match &geometry.coords {
        Coords::Collection(members) if members.len() == 2 => [band(Drawing::Box, (-90.0, 90.0)), None],
        Coords::Polygons(polygons) => match polygons.as_slice() {
            [rings] => [band_of_rings(rings).and_then(|latitudes| band(Drawing::Box, latitudes)), None],
            _ => [None; 2],
        },
        Coords::Lines(rings) if geometry.kind == Kind::Polygon => {
            let latitude = |ring: &Vec<Pos>| ring.first().map(|p| p[1]);
            match rings.as_slice() {
                [ring] => [
                    latitude(ring).and_then(|south| band(Drawing::Cover, (south, 90.0))),
                    latitude(ring).and_then(|north| band(Drawing::Cover, (-90.0, north))),
                ],
                [lower, upper] => match (latitude(lower), latitude(upper)) {
                    (Some(south), Some(north)) if south < north => [band(Drawing::Cover, (south, north)), None],
                    _ => [None; 2],
                },
                _ => [None; 2],
            }
        },
        _ => [None; 2],
    }
}

/// The latitudes of a band that `BoxRegion::geometry` draws with these rings. The southern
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

    fn state_of(member: &Geometry, work: &mut GeometryWork) -> Result<State, GeometryRefusal> {
        let mut state = State::new(GeometrySpace::wgs84_xy())?;
        state.add(member, work)?;
        Ok(state)
    }

    #[test]
    fn an_extent_covers_positions_on_a_side_that_bows_inward() -> Result<(), GeometryRefusal> {
        for sign in [1.0, -1.0] {
            let members = [[0.0, 45.0], [0.25, 45.0], [1.0, 46.0]]
                .map(|[x, y]| Geometry::new(Kind::Point, Coords::Point([x, y * sign]), GeometrySpace::wgs84_xy()));
            let (_, extent) = extent_of(&members.each_ref());
            for member in &members {
                assert!(crate::predicates::covered_by(member, &extent, &mut GeometryWork::default())?, "{member:?}");
            }
            assert!(extent.position_count() < 10);
        }
        Ok(())
    }

    #[test]
    fn bounds_keep_the_longitudes_of_the_members_as_written() -> Result<(), GeometryRefusal> {
        for (members, expected) in [
            ("POINT (180 0)", [180.0, 0.0, 180.0, 0.0]),
            ("MULTIPOINT ((180 2), (-180 2))", [-180.0, 2.0, -180.0, 2.0]),
            ("MULTIPOINT ((170 30), (-170 30), (-0.1 40))", [170.0, 30.0, -0.1, 40.0]),
            ("MULTIPOINT ((10 90), (20 -90))", [10.0, -90.0, 10.0, 90.0]),
            ("LINESTRING (170 0, 180 0)", [170.0, 0.0, 180.0, 0.0]),
        ] {
            let geometry = wkt(members);
            assert_eq!(extent_of(&[&geometry]).0, expected, "{members}");
            assert_eq!(bounds(&geometry, &mut GeometryWork::default())?, Some(expected), "{members}");
        }
        // The bounds of a drawn band alone are where it was drawn. Measured, they are those of its arcs.
        let band = BoxRegion { west: -180.0, south: 10.0, east: 180.0, north: 20.0 }.cover();
        let held = extent_of(&[&band]).0;
        let measured = bounds(&band, &mut GeometryWork::default())?.expect("bounds");
        assert!(held[1] < 10.0 && held[3] == 20.0, "{held:?}");
        assert!(measured[1] == held[1] && measured[3] > 20.0, "{measured:?}");
        Ok(())
    }

    #[test]
    fn an_extent_around_all_but_an_unresolved_gap_is_a_full_turn() -> Result<(), GeometryRefusal> {
        let tiny = f64::from_bits(1);
        let space = GeometrySpace::wgs84_xy();
        let around = Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0.0, 10.0], [90.0, 10.0], [180.0, 10.0], [-90.0, 10.0], [-tiny, 20.0]]),
            space.clone(),
        );
        let (bounds, result) = extent_of(&[&around]);
        assert_eq!((bounds[0], bounds[1], bounds[2]), (0.0, 10.0, -tiny));
        assert_eq!(result, BoxRegion { west: -180.0, south: bounds[1], east: 180.0, north: bounds[3] }.cover());
        let json: serde_json::Value = serde_json::from_str(&result.js_json()).expect("json");
        crate::admit_geometry(&Gv::from(&json), &space, &LARGE)?;
        assert!(crate::predicates::covered_by(&around, &result, &mut GeometryWork::default())?);
        let (again, _) = extent_of(&[&result]);
        assert_eq!((again[0], again[2]), (-180.0, 180.0));

        // The short way around, the same two longitudes are one meridian.
        let meridian = Geometry::new(Kind::LineString, Coords::Points(vec![[-tiny, 10.0], [0.0, 20.0]]), space.clone());
        assert_eq!(extent_of(&[&meridian]).1.kind, Kind::LineString);
        Ok(())
    }

    #[test]
    fn a_state_outlives_the_scope_of_each_of_its_calls() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        let mut state = State::new(GeometrySpace::wgs84_xy())?;
        for (south, north) in [(10.0, 20.0), (30.0, 40.0), (-5.0, 5.0)] {
            let band = BoxRegion { west: -180.0, south, east: 180.0, north }.geometry();
            work.scoped(|work| state.add(&band, work))?;
            assert_eq!(work.allocated_bytes, 0);
        }
        let bounds = state.bounds(&mut work)?.expect("bounds");
        assert!(bounds[1] < -5.0 && bounds[3] > 40.0 && bounds[3] < 40.001, "{bounds:?}");
        Ok(())
    }

    #[test]
    fn merged_states_reserve_what_they_keep_once() -> Result<(), GeometryRefusal> {
        let band = |south: f64, north: f64| BoxRegion { west: -180.0, south, east: 180.0, north }.geometry();
        let mut work = GeometryWork::default();

        // A held band is drawn again when it is needed, and keeps nothing.
        let mut taken = State::new(GeometrySpace::wgs84_xy())?;
        taken.merge(state_of(&band(10.0, 20.0), &mut work)?, &mut work)?;
        assert_eq!(work.allocated_bytes, 0);
        // Two bands go round once.
        taken.merge(state_of(&band(30.0, 40.0), &mut work)?, &mut work)?;
        assert_eq!((taken.reach.spans.len(), work.allocated_bytes), (1, SPAN_BYTES));

        // The spans of the other state were reserved when it was built.
        let mut work = GeometryWork::default();
        let points = wkt("MULTIPOINT ((1 1), (3 3), (5 5))");
        let mut merged = State::new(GeometrySpace::wgs84_xy())?;
        merged.merge(state_of(&points, &mut work)?, &mut work)?;
        assert_eq!(work.allocated_bytes, 3 * SPAN_BYTES);
        merged.merge(state_of(&wkt("POINT (7 7)"), &mut work)?, &mut work)?;
        assert_eq!(work.allocated_bytes, 4 * SPAN_BYTES);
        assert_eq!(merged.bounds(&mut work)?, Some([1.0, 1.0, 7.0, 7.0]));
        assert_eq!(work.allocated_bytes, 4 * SPAN_BYTES);
        Ok(())
    }

    #[test]
    fn a_refused_call_leaves_the_state_as_it_was() -> Result<(), GeometryRefusal> {
        let band = BoxRegion { west: -180.0, south: 10.0, east: 180.0, north: 20.0 }.geometry();
        let point = wkt("POINT (12 0)");
        let mut state = state_of(&band, &mut GeometryWork::default())?;
        let mut spent = GeometryWork::with_limits(100, 1 << 20);
        assert!(state.add(&point, &mut spent).is_err());
        assert!(state.merge(state_of(&point, &mut GeometryWork::default())?, &mut spent).is_err());
        assert_eq!(state.finish(&mut GeometryWork::default())?, Some(band));
        Ok(())
    }

    #[test]
    fn a_held_band_counts_by_its_arcs_once_it_is_not_alone() -> Result<(), GeometryRefusal> {
        let region = BoxRegion { west: -180.0, south: -20.0, east: 180.0, north: 20.0 };
        let point = wkt("POINT (12 0)");
        // Chords of half a degree and of five bow by this much.
        for (band, bow) in [(region.geometry(), 0.001), (region.cover(), 0.02)] {
            for members in [[&band, &point], [&point, &band]] {
                let (bounds, result) = extent_of(&members);
                assert!(bounds[1] < -20.0 && bounds[1] > -20.0 - bow, "{bounds:?}");
                assert!(bounds[3] > 20.0 && bounds[3] < 20.0 + bow, "{bounds:?}");
                let summits = wkt("MULTIPOINT ((0.25 20), (-2.5 20), (-180 -20), (0.25 -20))");
                assert!(crate::predicates::covered_by(&summits, &result, &mut GeometryWork::default())?);
                if band.position_count() < 200 {
                    assert!(crate::predicates::covered_by(&band, &result, &mut GeometryWork::default())?);
                }
            }
        }

        // Merged states take over a band, keep an equal one and fold another.
        let mut work = GeometryWork::default();
        let band = region.geometry();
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
            for band in [region.geometry(), region.cover()] {
                let mut state = State::new(wgs84.clone())?;
                state.add(&band, &mut work)?;
                state.add(&band, &mut work)?;
                assert!(is_drawn_band(&band, &mut work)?);
                let out = state.finish(&mut work)?.expect("band");
                assert_eq!(out, band, "band was not a fixed point");
                let val: serde_json::Value = serde_json::from_str(&out.js_json()).expect("json");
                crate::admit_geometry(&Gv::from(&val), &wgs84, &LARGE)?;
            }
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
        assert!(stream.reach.spans.len() < INITIAL_COMPACT_THRESHOLD, "spans did not compact: {}", stream.reach.spans.len());
        let bounds = stream.bounds(&mut work)?.expect("stream bounds");
        assert!((bounds[0] - (-10.0)).abs() < 1e-9 && (bounds[2] - 10.4).abs() < 1e-9, "{bounds:?}");
        Ok(())
    }
}
