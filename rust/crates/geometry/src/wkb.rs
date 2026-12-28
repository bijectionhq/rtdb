//! The bounded ISO WKB codec shared by retained datasets and native queries.
//! The caller declares the coordinate space and dimensions; headers never infer
//! it. SRIDs, M, EWKB, trailing bytes and malformed topology refuse.
use std::borrow::Cow;

use rtdb_storage_encoding::byte_reader::{Misread, Reader};

use crate::{
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Limits,
    AdmissionArray, AdmissionValue, AdmissionView, Pos,
};

#[path = "wkb_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wkb_step;
use wkb_step::Body;

fn wkb_error(detail: &str) -> GeometryRefusal {
    crate::invalid(detail)
}

fn misread(why: Misread) -> GeometryRefusal {
    wkb_error(match why {
        Misread::Truncated | Misread::Limit => "truncated WKB",
        Misread::Trailing => "trailing WKB bytes",
    })
}

impl Geometry {
    /// Exact encoded allocation; valid empty Points still carry their NaNs.
    pub fn wkb_len(&self) -> usize {
        let z = !self.space.is_ground();
        5 + match &self.coords {
            Coords::Empty => wkb_step::empty_bytes(self.kind == Kind::Point, z),
            Coords::Point(_) => wkb_step::position_bytes(z),
            Coords::MultiPoint(ps) => wkb_step::listed_bytes(ps.len(), true, z),
            Coords::Points(ps) => wkb_step::listed_bytes(ps.len(), self.kind != Kind::LineString, z),
            Coords::Lines(lines) => runs_len(lines, self.kind != Kind::Polygon, z),
            Coords::Polygons(ps) => 4 + ps.iter().map(|polygon| 5 + runs_len(polygon, false, z)).sum::<usize>(),
            Coords::Collection(members) => 4 + members.iter().map(Self::wkb_len).sum::<usize>(),
        }
    }

    /// Little-endian ISO WKB (ISO WKB Z with heights).
    pub fn wkb(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.wkb_len());
        self.append_wkb(&mut out);
        out
    }

    pub fn append_wkb(&self, out: &mut Vec<u8>) {
        Writer { out, heights: self.heights.as_deref(), next: 0 }.geometry(self);
    }
}

/// The bytes of a count and that many runs, each behind a header of its own where they are `members`.
fn runs_len(runs: &[Vec<Pos>], members: bool, z: bool) -> usize {
    4 + runs.iter().map(|run| wkb_step::header_bytes(members) + wkb_step::listed_bytes(run.len(), false, z)).sum::<usize>()
}

/// Appends one geometry, and takes the heights of its positions in their order.
struct Writer<'a> {
    out: &'a mut Vec<u8>,
    heights: Option<&'a [f64]>,
    next: usize,
}

impl<'a> Writer<'a> {
    fn header(&mut self, kind: Kind) {
        self.out.push(1);
        let word = wkb_step::wire_code(kind.wkb_code(), self.heights.is_some());
        self.out.extend_from_slice(&word.to_le_bytes());
    }

    fn count(&mut self, n: usize) {
        self.out.extend_from_slice(&(n as u32).to_le_bytes());
    }

    #[allow(clippy::indexing_slicing, reason = "A geometry holds one height for each of its positions.")]
    fn point(&mut self, p: &Pos) {
        self.out.extend_from_slice(&p[0].to_le_bytes());
        self.out.extend_from_slice(&p[1].to_le_bytes());
        if let Some(h) = self.heights {
            self.out.extend_from_slice(&h[self.next].to_le_bytes());
        }
        self.next += 1;
    }

    fn empty_point(&mut self) {
        for _ in 0..wkb_step::dimensions(self.heights.is_some()) {
            self.out.extend_from_slice(&f64::NAN.to_le_bytes());
        }
    }

    fn points(&mut self, ps: &[Pos]) {
        self.count(ps.len());
        ps.iter().for_each(|p| self.point(p));
    }

    fn rings(&mut self, rs: &[Vec<Pos>]) {
        self.count(rs.len());
        rs.iter().for_each(|r| self.points(r));
    }

    fn empty(&mut self, kind: Kind) {
        if kind == Kind::Point { self.empty_point() } else { self.count(0) }
    }

    fn multi_point(&mut self, ps: &[Option<Pos>]) {
        self.count(ps.len());
        for p in ps {
            self.header(Kind::Point);
            match p {
                Some(p) => self.point(p),
                None => self.empty_point(),
            }
        }
    }

    fn position_list(&mut self, kind: Kind, ps: &[Pos]) {
        if kind == Kind::LineString {
            return self.points(ps);
        }
        self.count(ps.len());
        for p in ps {
            self.header(Kind::Point);
            self.point(p);
        }
    }

    fn line_list(&mut self, kind: Kind, lines: &[Vec<Pos>]) {
        if kind == Kind::Polygon {
            return self.rings(lines);
        }
        self.count(lines.len());
        for line in lines {
            self.header(Kind::LineString);
            self.points(line);
        }
    }

    fn polygon_list(&mut self, polygons: &[Vec<Vec<Pos>>]) {
        self.count(polygons.len());
        for polygon in polygons {
            self.header(Kind::Polygon);
            self.rings(polygon);
        }
    }

    fn collection(&mut self, members: &'a [Geometry]) {
        self.count(members.len());
        for member in members {
            self.geometry(member);
        }
    }

    fn geometry(&mut self, geometry: &'a Geometry) {
        self.heights = geometry.heights.as_deref();
        self.next = 0;
        self.header(geometry.kind);
        match &geometry.coords {
            Coords::Collection(members) => self.collection(members),
            Coords::Empty => self.empty(geometry.kind),
            Coords::Point(p) => self.point(p),
            Coords::MultiPoint(ps) => self.multi_point(ps),
            Coords::Points(ps) => self.position_list(geometry.kind, ps),
            Coords::Lines(lines) => self.line_list(geometry.kind, lines),
            Coords::Polygons(ps) => self.polygon_list(ps),
        }
    }
}

#[derive(Clone, Copy)]
struct Wkb<'a> {
    bytes: Reader<'a>,
    z: bool,
    limits: &'a Limits,
}

impl<'a> Wkb<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], GeometryRefusal> { self.bytes.take(n).map_err(misread) }

    fn u32(&mut self, order: u8) -> Result<u32, GeometryRefusal> {
        let read = if order == 1 { self.bytes.u32_le() } else { self.bytes.u32_be() };
        read.map_err(misread)
    }

    fn count(&mut self, order: u8) -> Result<usize, GeometryRefusal> {
        let n = self.u32(order)? as usize;
        if !wkb_step::count_fits(n, self.limits.ring_coordinates) {
            return Err(self.limits.over("array bound".into(), crate::TierBound::Array));
        }
        Ok(n)
    }

    fn header(&mut self, expected: Option<Kind>) -> Result<(u8, Kind), GeometryRefusal> {
        let order = self.bytes.u8().map_err(misread)?;
        if !wkb_step::names_order(order) {
            return Err(wkb_error("WKB byte order"));
        }
        let code = wkb_step::kind_code(self.u32(order)?, self.z);
        let kind = Kind::from_wkb_code(code).filter(|kind| wkb_step::admits_kind(expected.map(Kind::wkb_code), kind.wkb_code()))
            .ok_or_else(|| wkb_error("unsupported WKB geometry type"))?;
        Ok((order, kind))
    }

    fn skip(&mut self, kind: Kind, order: u8, depth: usize) -> Result<(), GeometryRefusal> {
        match wkb_step::body_of(kind.wkb_code()) {
            Body::Position => { self.take(wkb_step::position_bytes(self.z))?; }
            Body::Run => {
                let count = self.count(order)?;
                self.take(wkb_step::run_bytes(count, self.z))?;
            }
            Body::Rings => {
                for _ in 0..self.count(order)? {
                    self.skip(Kind::LineString, order, depth)?;
                }
            }
            Body::Members => {
                for _ in 0..self.count(order)? {
                    self.skip_member(kind, depth)?;
                }
            }
        }
        Ok(())
    }

    fn skip_member(&mut self, multi: Kind, depth: usize) -> Result<(), GeometryRefusal> {
        let nested = wkb_step::descend(depth, multi == Kind::GeometryCollection).ok_or_else(|| {
            self.limits.over("geometry collection nesting exceeds 16".into(), crate::TierBound::Depth)
        })?;
        let (order, kind) = self.header(multi.member())?;
        self.skip(kind, order, nested)
    }

    /// The coordinates of one position, and how many of them it shows.
    #[allow(clippy::expect_used, clippy::indexing_slicing, reason = "`read` walked this position before it made a value.")]
    fn position(&mut self, order: u8) -> ([f64; 3], usize) {
        let mut point = [0.0; 3];
        let width = wkb_step::dimensions(self.z);
        for value in &mut point[..width] {
            let bits = if order == 1 { self.bytes.u64_le() } else { self.bytes.u64_be() };
            *value = f64::from_bits(bits.expect("validated WKB"));
        }
        let empty = point[..width].iter().all(|value| value.is_nan());
        (point, wkb_step::shown_axes(empty, self.z))
    }
}

#[derive(Clone, Copy)]
enum Value<'a> {
    Object(Wkb<'a>, u8, Kind),
    Coordinates(Wkb<'a>, u8, Kind),
    Text(&'static str),
    Float(f64),
}

struct WkbArray<I>(I);

impl<I: ExactSizeIterator> IntoIterator for WkbArray<I> {
    type Item = I::Item;
    type IntoIter = I;

    fn into_iter(self) -> I {
        self.0
    }
}

impl<I: ExactSizeIterator> AdmissionArray<I::Item> for WkbArray<I> {
    fn len(&self) -> usize {
        self.0.len()
    }
}

impl<'a> AdmissionValue<'a> for Value<'a> {
    fn view(self) -> AdmissionView<
        'a,
        impl AdmissionArray<Self>,
        impl Iterator<Item = (Cow<'a, str>, Self)>,
    > {
        match self {
            Self::Object(reader, order, kind) => AdmissionView::Object([
                ("type".into(), Self::Text(kind.name())),
                (kind.contents_key().into(), Self::Coordinates(reader, order, kind)),
            ].into_iter()),
            Self::Coordinates(reader, order, kind) => {
                AdmissionView::Array(WkbArray(Self::coordinates(reader, order, kind)))
            },
            Self::Text(text) => AdmissionView::String(text.into()),
            Self::Float(value) => AdmissionView::Float(value),
        }
    }
}

impl<'a> Value<'a> {
    #[allow(
        clippy::expect_used,
        clippy::indexing_slicing,
        reason = "`read` walked every header, count and point of this text before it made a value."
    )]
    fn coordinates(mut reader: Wkb<'a>, order: u8, kind: Kind) -> impl ExactSizeIterator<Item = Self> {
        let mut next = 0;
        let (point, len) = if kind == Kind::Point {
            reader.position(order)
        } else {
            ([0.0; 3], reader.count(order).expect("validated WKB"))
        };
        (0..len).map(move |_| {
            if kind != Kind::Point {
                return Self::part(&mut reader, order, kind);
            }
            let value = point[next];
            next += 1;
            Self::Float(value)
        })
    }

    /// The next part of a geometry of `kind`, which `reader` then stands behind.
    #[allow(clippy::expect_used, reason = "`read` walked every header and count of this text before it made a value.")]
    fn part(reader: &mut Wkb<'a>, order: u8, kind: Kind) -> Self {
        let (child_order, child_kind) = match wkb_step::bare_part(kind.wkb_code()).and_then(Kind::from_wkb_code) {
            Some(bare) => (order, bare),
            None => reader.header(kind.member()).expect("validated WKB"),
        };
        let start = *reader;
        reader.skip(child_kind, child_order, 0).expect("validated WKB");
        if kind == Kind::GeometryCollection {
            Self::Object(start, child_order, child_kind)
        } else {
            Self::Coordinates(start, child_order, child_kind)
        }
    }
}

fn read<'a>(data: &'a [u8], limits: &'a Limits, z: bool) -> Result<Value<'a>, GeometryRefusal> {
    if wkb_step::too_long(data.len(), limits.wkb_max_bytes(z)) {
        return Err(GeometryRefusal {
            code: crate::GeometryRefusalCode::SpatialWorkLimit,
            message: "Invalid geometry: WKB bound".into(),
            bound: Some(crate::GeometryBound {
                kind: crate::TierBound::WkbBytes,
                limit: limits.wkb_max_bytes(z) as u64,
            }),
        });
    }
    let mut reader = Wkb { bytes: Reader::new(data), z, limits };
    let (order, kind) = reader.header(None)?;
    let start = reader;
    reader.skip(kind, order, 0)?;
    reader.bytes.finish().map_err(misread)?;
    Ok(Value::Object(start, order, kind))
}

/// Decode and admit ISO WKB in its mandatory coordinate-space declaration.
pub fn decode(
    data: &[u8],
    space: &GeometrySpace,
    limits: &Limits,
) -> Result<Geometry, GeometryRefusal> {
    decode_with_work(data, space, limits, &mut GeometryWork::default())
}

/// Canonical decoding keeps the declared frame and dimensions. A bare WKB
/// header never supplies or infers a coordinate reference system.
pub fn decode_with_work(
    data: &[u8],
    space: &GeometrySpace,
    limits: &Limits,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    work.charge(data.len())?;
    work.allocate(data.len().saturating_mul(8).saturating_add(256))?;
    let z = !space.is_ground();
    let value = read(data, limits, z)?;
    crate::admit_coordinates(value, space, limits, work)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Gv, LARGE, admit_geometry, geojson};

    #[test]
    fn spatial_arrow_typed_wkb_admission_preserves_canonical_bytes() {
        let space = GeometrySpace::wgs84_xy();
        let limits = LARGE;
        let point = |x: f64, y: f64| Gv::Array(vec![Gv::Float(x), Gv::Float(y)]);
        let value = geojson(Kind::GeometryCollection, Gv::Array(vec![
            geojson(Kind::MultiPoint, Gv::Array(vec![point(-0.0, 3.0), Gv::Array(vec![])])),
            geojson(Kind::LineString, Gv::Array(vec![point(1e-15, -5.5), point(180.0, 40.0)])),
        ]));
        let geometry = admit_geometry(&value, &space, &limits).unwrap();
        let bytes = geometry.wkb();
        assert_eq!(decode(&bytes, &space, &limits).unwrap().wkb(), bytes);
        let mut with_trailer = bytes.clone();
        with_trailer.push(0);
        assert_eq!(decode(&with_trailer, &space, &limits).unwrap_err().message,
                   "Invalid geometry: trailing WKB bytes");

        let mut big_endian = vec![0, 0, 0, 0, 1];
        big_endian.extend_from_slice(&(-0.0f64).to_be_bytes());
        big_endian.extend_from_slice(&3.0f64.to_be_bytes());
        let mut canonical = vec![1, 1, 0, 0, 0];
        canonical.extend_from_slice(&0.0f64.to_le_bytes());
        canonical.extend_from_slice(&3.0f64.to_le_bytes());
        assert_eq!(decode(&big_endian, &space, &limits).unwrap().wkb(), canonical);
    }
}
