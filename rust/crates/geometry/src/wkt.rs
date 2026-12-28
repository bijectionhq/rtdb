//! Geometry text bridges. Both syntaxes feed the same admission tree as
//! native GeoJSON. The declared space supplies the frame and dimensions.

use crate::{
    Coords, Geometry, GeometryRefusal, GeometrySpace, GeometryWork, Gv, Kind, Limits, Pos,
    TierBound, admission_step, admit_coordinates, geojson, invalid, json,
};

type Result<T> = std::result::Result<T, GeometryRefusal>;

/// Charge the input before scanning it, including ignored whitespace.
fn text_budget(text: &str, limits: &Limits, work: &mut GeometryWork) -> Result<()> {
    if text.len() > limits.bytes {
        return Err(limits.over("geometry text byte bound".into(), TierBound::Bytes));
    }
    work.charge(text.len())?;
    work.allocate(256)
}

fn push(items: &mut Vec<Gv>, item: Gv, limits: &Limits, work: &mut GeometryWork) -> Result<()> {
    if items.len() >= limits.ring_coordinates {
        return Err(limits.over("geometry array bound".into(), TierBound::Array));
    }
    if items.len() == items.capacity() {
        let extra = items.len().max(2);
        work.allocate(extra * size_of::<Gv>())?;
        items.reserve_exact(extra);
    }
    items.push(item);
    Ok(())
}

pub fn decode_with_work(
    text: &str, space: &GeometrySpace, limits: &Limits, work: &mut GeometryWork,
) -> Result<Geometry> {
    text_budget(text, limits, work)?;
    let mut parser = Parser { rest: text, z: !space.is_ground(), limits, work };
    let value = parser.geometry(0)?;
    parser.whitespace();
    if !parser.rest.is_empty() { return Err(invalid("trailing WKT input")); }
    admit_coordinates(&value, space, limits, work)
}

struct Parser<'a> {
    rest: &'a str,
    z: bool,
    limits: &'a Limits,
    work: &'a mut GeometryWork,
}

impl Parser<'_> {
    fn whitespace(&mut self) {
        self.rest = self.rest.trim_start_matches(|c: char| c.is_ascii_whitespace());
    }

    fn take(&mut self, token: char) -> bool {
        self.whitespace();
        let Some(rest) = self.rest.strip_prefix(token) else { return false; };
        self.rest = rest;
        true
    }

    fn require(&mut self, token: char) -> Result<()> {
        if self.take(token) { Ok(()) } else { Err(invalid(format!("expected '{token}' in WKT"))) }
    }

    fn word(&mut self, expected: &str) -> bool {
        self.whitespace();
        let Some((word, rest)) = self.rest.split_at_checked(expected.len()) else { return false; };
        if !word.eq_ignore_ascii_case(expected) || rest.starts_with(|c: char| c.is_ascii_alphanumeric()) {
            return false;
        }
        self.rest = rest;
        true
    }

    fn ordinate(&mut self, first: bool) -> Result<Gv> {
        let before = self.rest.len();
        self.whitespace();
        if !first && self.rest.len() == before { return Err(invalid("missing WKT ordinate separator")); }
        let end = self.rest.find(|c: char| !matches!(c, '0'..='9' | '+' | '-' | '.' | 'e' | 'E'))
            .unwrap_or(self.rest.len());
        let (token, rest) = self.rest.split_at(end);
        self.rest = rest;
        let number = token.parse::<f64>().map_err(|_| invalid("expected WKT ordinate"))?;
        if !number.is_finite() { return Err(invalid("nonfinite WKT ordinate")); }
        Ok(Gv::Float(number))
    }

    fn position(&mut self) -> Result<Gv> {
        let n = if self.z { 3 } else { 2 };
        self.work.allocate(n * size_of::<Gv>())?;
        let mut coordinates = Vec::with_capacity(n);
        for i in 0..n { coordinates.push(self.ordinate(i == 0)?); }
        Ok(Gv::Array(coordinates))
    }

    fn point(&mut self) -> Result<Gv> {
        self.require('(')?;
        let point = self.position()?;
        self.require(')')?;
        Ok(point)
    }

    fn list(&mut self, mut member: impl FnMut(&mut Self) -> Result<Gv>) -> Result<Gv> {
        self.require('(')?;
        let mut items = Vec::new();
        loop {
            let item = member(self)?;
            push(&mut items, item, self.limits, self.work)?;
            if !self.take(',') { break; }
        }
        self.require(')')?;
        Ok(Gv::Array(items))
    }

    fn line(&mut self) -> Result<Gv> { self.list(Self::position) }

    fn point_member(&mut self) -> Result<Gv> {
        use admission_step::PointForm;
        let empty = self.word("EMPTY");
        match admission_step::point_form_step(empty, self.rest.starts_with('(')) {
            PointForm::Empty => Ok(Gv::Array(Vec::new())),
            PointForm::Wrapped => self.point(),
            PointForm::Bare => self.position(),
        }
    }

    fn body(&mut self, kind: Kind, depth: usize) -> Result<Gv> {
        if self.word("EMPTY") { return Ok(Gv::Array(Vec::new())); }
        match kind {
            Kind::Point => self.point(),
            Kind::LineString => self.line(),
            Kind::Polygon => self.list(Self::line),
            Kind::MultiPoint => self.list(Self::point_member),
            Kind::MultiLineString => self.list(|p| p.body(Kind::LineString, depth)),
            Kind::MultiPolygon => self.list(|p| p.body(Kind::Polygon, depth)),
            Kind::GeometryCollection => self.list(|p| p.geometry(depth + 1)),
        }
    }

    fn geometry(&mut self, depth: usize) -> Result<Gv> {
        if !admission_step::admit_depth_ok(depth, 16) {
            return Err(self.limits.over("geometry collection nesting exceeds 16".into(), TierBound::Depth));
        }
        let kind = Kind::ALL.into_iter().find(|kind| self.word(kind.name()))
            .ok_or_else(|| invalid("unknown WKT geometry type"))?;
        let z = self.word("Z");
        if z != self.z && (z || depth == 0) {
            return Err(invalid("WKT dimension disagrees with declared space"));
        }
        self.work.allocate(2 * size_of::<(String, Gv)>() + 48)?;
        Ok(geojson(kind, self.body(kind, depth)?))
    }
}

/// Canonical ISO text uses shortest round-tripping numbers, explicit Z
/// and parenthesized MultiPoint members, preserving nested typed empties.
pub fn encode_with_work(geometry: &Geometry, work: &mut GeometryWork) -> Result<String> {
    work.allocate(128)?;
    let mut writer = Writer { out: String::new(), work };
    writer.geometry(geometry)?;
    Ok(writer.out)
}

struct Writer<'a> {
    out: String,
    work: &'a mut GeometryWork,
}

impl Writer<'_> {
    fn write(&mut self, text: &str) -> Result<()> {
        self.work.charge(text.len())?;
        if self.out.len() + text.len() > self.out.capacity() {
            let extra = self.out.capacity().max(64).max(text.len());
            self.work.allocate(extra)?;
            self.out.reserve_exact(self.out.capacity() - self.out.len() + extra);
        }
        self.out.push_str(text);
        Ok(())
    }

    fn list<T>(&mut self, site: admission_step::ListSite, items: &[T], mut member: impl FnMut(&mut Self, &T) -> Result<()>) -> Result<()> {
        use admission_step::ListForm;
        match admission_step::list_form_step(site, items.len()) {
            ListForm::EmptyBody => return self.write(" EMPTY"),
            ListForm::EmptyMember => return self.write("EMPTY"),
            ListForm::Delimited => self.write("(")?,
        }
        for (i, item) in items.iter().enumerate() {
            if i != 0 { self.write(",")?; }
            member(self, item)?;
        }
        self.write(")")
    }

    fn write_position(&mut self, &[x, y]: &Pos, height: Option<f64>) -> Result<()> {
        self.write(&json::number(x))?;
        self.write(" ")?;
        self.write(&json::number(y))?;
        if let Some(height) = height {
            self.write(" ")?;
            self.write(&json::number(height))?;
        }
        Ok(())
    }

    fn geometry(&mut self, geometry: &Geometry) -> Result<()> {
        use admission_step::ListSite::{Body, Member};
        self.write(&geometry.kind.name().to_ascii_uppercase())?;
        if !geometry.space.is_ground() { self.write(" Z")?; }
        let mut heights = geometry.heights.iter().flatten();
        let mut position = |writer: &mut Self, p: &Pos| writer.write_position(p, heights.next().copied());
        match &geometry.coords {
            Coords::Point(p) => self.list(Body, std::slice::from_ref(p), position),
            Coords::MultiPoint(points) => self.list(Body, points, |w, p| w.list(Member, p.as_slice(), &mut position)),
            Coords::Points(points) => self.list(Body, points, position),
            Coords::Lines(lines) => self.list(Body, lines, |w, line| w.list(Member, line, &mut position)),
            Coords::Polygons(parts) => self.list(Body, parts, |w, rings|
                w.list(Member, rings, |w, line| w.list(Member, line, &mut position))),
            Coords::Collection(members) => self.list(Body, members, Self::geometry),
            Coords::Empty => self.write(" EMPTY"),
        }
    }
}

/// Build the native admission tree directly from JSON tokens. A generic
/// JSON value tree would allocate before the geometry budget can refuse it.
impl Geometry {
    pub fn from_geojson_with_work(
        text: &str, space: &GeometrySpace, limits: &Limits, work: &mut GeometryWork,
    ) -> Result<Self> {
        use serde::de::DeserializeSeed;

        text_budget(text, limits, work)?;
        let mut decoder = serde_json::Deserializer::from_str(text);
        let mut input = JsonInput { limits, work, refusal: None };
        let value = (&mut input).deserialize(&mut decoder)
            .map_err(|error| input.refusal.take().unwrap_or_else(|| invalid(error)))?;
        decoder.end().map_err(invalid)?;
        admit_coordinates(&value, space, limits, work)
    }
}

struct JsonInput<'a> {
    limits: &'a Limits,
    work: &'a mut GeometryWork,
    refusal: Option<GeometryRefusal>,
}

impl JsonInput<'_> {
    fn refuse<E: serde::de::Error>(&mut self, error: GeometryRefusal) -> E {
        self.refusal = Some(error);
        E::custom("geometry input exceeds its budget")
    }
}

impl<'de> serde::de::DeserializeSeed<'de> for &mut JsonInput<'_> {
    type Value = Gv;

    fn deserialize<D: serde::Deserializer<'de>>(self, decoder: D) -> std::result::Result<Gv, D::Error> {
        decoder.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for &mut JsonInput<'_> {
    type Value = Gv;

    fn expecting(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str("a GeoJSON geometry, coordinate array, type or number")
    }

    fn visit_i64<E>(self, n: i64) -> std::result::Result<Gv, E> { Ok(Gv::Int64(n)) }
    fn visit_u64<E>(self, n: u64) -> std::result::Result<Gv, E> { Ok(Gv::Float(n as f64)) }
    fn visit_f64<E>(self, n: f64) -> std::result::Result<Gv, E> { Ok(Gv::Float(n)) }

    fn visit_str<E: serde::de::Error>(self, s: &str) -> std::result::Result<Gv, E> {
        self.work.allocate(s.len()).map_err(|error| self.refuse::<E>(error))?;
        Ok(Gv::String(s.into()))
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Gv, A::Error> {
        let mut items = Vec::new();
        while let Some(item) = seq.next_element_seed(&mut *self)? {
            push(&mut items, item, self.limits, self.work).map_err(|error| self.refuse::<A::Error>(error))?;
        }
        Ok(Gv::Array(items))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> std::result::Result<Gv, A::Error> {
        use serde::de::Error;

        self.work.allocate(2 * size_of::<(String, Gv)>()).map_err(|error| self.refuse::<A::Error>(error))?;
        let mut fields: Vec<(String, Gv)> = Vec::with_capacity(2);
        while let Some(key) = map.next_key::<String>()? {
            if fields.len() == 2 || fields.iter().any(|(name, _)| name == &key) {
                return Err(A::Error::custom("unexpected or repeated GeoJSON member"));
            }
            self.work.allocate(key.len()).map_err(|error| self.refuse::<A::Error>(error))?;
            fields.push((key, map.next_value_seed(&mut *self)?));
        }
        Ok(Gv::Object(fields))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LARGE, STANDARD, wkb};

    fn decode(text: &str) -> Result<Geometry> {
        decode_with_work(text, &GeometrySpace::wgs84_xy(), &LARGE, &mut GeometryWork::default())
    }

    #[test]
    fn canonical_text_round_trips_all_kinds_and_empty_members() {
        for text in [
            "POINT(-0.1 40)",
            "LINESTRING(179 1,-179 2)",
            "POLYGON((0 0,1 0,1 1,0 0))",
            "MULTIPOINT((1 2),EMPTY,(-3 4))",
            "MULTILINESTRING(EMPTY,(1 2,3 4))",
            "MULTIPOLYGON(((0 0,1 0,1 1,0 0)),EMPTY)",
            "GEOMETRYCOLLECTION(POINT EMPTY,GEOMETRYCOLLECTION(MULTIPOINT(EMPTY)))",
        ] {
            let g = decode(text).unwrap();
            assert_eq!(encode_with_work(&g, &mut GeometryWork::default()).unwrap(), text);
            assert_eq!(wkb::decode(&g.wkb(), &g.space, &LARGE).unwrap(), g);
            assert_eq!(Geometry::from_geojson_with_work(&g.js_json(), &g.space, &LARGE, &mut GeometryWork::default()).unwrap(), g);
        }
        for kind in Kind::ALL {
            let text = format!("{} EMPTY", kind.name().to_ascii_uppercase());
            let g = decode(&text).unwrap();
            assert!(g.is_empty());
            assert_eq!(g.kind, kind);
            assert_eq!(encode_with_work(&g, &mut GeometryWork::default()).unwrap(), text);
        }
        let g = decode(" \tmUlTiPoInT ( +1e0 -0, .5 2. ) \n").unwrap();
        assert_eq!(encode_with_work(&g, &mut GeometryWork::default()).unwrap(), "MULTIPOINT((1 0),(0.5 2))");
        let mixed = decode("MULTIPOINT(EMPTY,1 2,(3 4))").unwrap();
        assert_eq!(encode_with_work(&mixed, &mut GeometryWork::default()).unwrap(), "MULTIPOINT(EMPTY,(1 2),(3 4))");
        let text = "POINT Z(1 2 3)";
        let g = decode_with_work(text, &GeometrySpace::wgs84_xyz(), &STANDARD, &mut GeometryWork::default()).unwrap();
        assert_eq!(encode_with_work(&g, &mut GeometryWork::default()).unwrap(), text);
    }

    #[test]
    fn encoding_stops_at_the_first_unaffordable_z_marker() {
        let point = decode_with_work(
            "POINT Z(1 2 3)", &GeometrySpace::wgs84_xyz(), &STANDARD, &mut GeometryWork::default(),
        ).unwrap();
        let mut work = GeometryWork::with_limits("POINT".len() + 1, 4096);
        let error = encode_with_work(&point, &mut work).unwrap_err();
        assert_eq!(error.code, crate::GeometryRefusalCode::SpatialWorkLimit);
        assert_eq!(error.bound.unwrap().kind, TierBound::WorkSteps);
        assert_eq!(work.usage().steps, "POINT".len());
    }

    #[test]
    fn text_refuses_malformed_ordinates_structure_and_topology() {
        for bad in [
            "", "POINT()", "POINT(1)", "POINT(1-2)", "POINT(NaN 0)", "POINT(1e500 0)",
            "POINT(1 2 3)", "POINT Z(1 2 3)", "POINT M(1 2 3)", "POINT(181 0)", "POINT(0 -91)",
            "POINT EMPTY!", "POINT(1 2) POINT(3 4)", "SRID=4326;POINT(1 2)", "LINESTRING(0 0)",
            "LINESTRING(0 0,180 0)", "MULTIPOINT(1 2,)", "POLYGON((0 0,1 0,1 1,0 1))",
            "POLYGON((0 0,1 1,0 1,1 0,0 0))", "GEOMETRYCOLLECTION(EMPTY)",
        ] {
            assert!(decode(bad).is_err(), "{bad}");
        }
        for bad in [
            r#"{"type":"Point","coordinates":[0,91]}"#,
            r#"{"type":"Point","coordinates":[1,2],"type":"Point"}"#,
            r#"{"type":"Point","coordinates":[1,2]} {}"#,
            r#"{"type":"Feature","geometry":null}"#,
        ] {
            assert!(Geometry::from_geojson_with_work(bad, &GeometrySpace::wgs84_xy(), &LARGE, &mut GeometryWork::default()).is_err());
        }
    }

    #[test]
    fn text_charges_input_arrays_nesting_and_output() {
        let space = GeometrySpace::wgs84_xy();
        let text = "MULTIPOINT(1 2,3 4)";
        let limits = Limits { ring_coordinates: 1, ..STANDARD };
        let error = decode_with_work(text, &space, &limits, &mut GeometryWork::default()).unwrap_err();
        assert_eq!(error.bound.unwrap().kind, TierBound::Array);
        let nested = format!("{}POINT EMPTY{}", "GEOMETRYCOLLECTION(".repeat(17), ")".repeat(17));
        assert_eq!(decode(&nested).unwrap_err().bound.unwrap().kind, TierBound::Depth);
        let g = decode(text).unwrap();
        for (steps, bytes, bound) in [(1, 4096, TierBound::WorkSteps), (4096, 1, TierBound::AllocatedBytes)] {
            let budget = || GeometryWork::with_limits(steps, bytes);
            for error in [
                decode_with_work(text, &space, &STANDARD, &mut budget()).unwrap_err(),
                Geometry::from_geojson_with_work(&g.js_json(), &space, &STANDARD, &mut budget()).unwrap_err(),
                encode_with_work(&g, &mut budget()).unwrap_err(),
            ] {
                assert_eq!(error.bound.unwrap().kind, bound);
            }
        }
    }
}
