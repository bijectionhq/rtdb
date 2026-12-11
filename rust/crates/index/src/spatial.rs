//! Cover keys for spatial row images in signed sections.

use rtdb_geometry::{
    Coords, GeometryWork,
    spatial_index::{empty_key, point_key, shape_keys},
    spatial_read::{Location, WORK_BYTES, WORK_STEPS, geometry_error, invalid},
};
use rtdb_value::{error::Result, index_key::ordered_instant};

pub const COVER_RECIPE: &str = rtdb_geometry::spatial_index::ENCODING;
pub const COVERING_GEOMETRY: u8 = 0;
/// This row requires exact evaluation even if a query's cover names no posting for it.
pub const GEOMETRY_RESIDUAL: u8 = 1;

pub fn covering_key(key: i64) -> [u8; 9] {
    let mut encoded = [COVERING_GEOMETRY; 9];
    encoded[1..].copy_from_slice(&ordered_instant(key));
    encoded
}

/// One version's spatial input, as supplied by its row representation.
pub enum SpatialImage<'a> {
    Null,
    Point { lon: f64, lat: f64 },
    Tagged(&'a [u8]),
    Residual,
}

impl SpatialImage<'_> {
    pub(super) fn project(self, mut post: impl FnMut(&[u8], &[u8])) {
        match self {
            Self::Null => {}
            Self::Point { lon, lat } => {
                if !lon.is_finite() || !lat.is_finite() { return; }
                let leaf = rtdb_geometry::cells::leaf_of([lon, lat]);
                let mut payload = [0; 16];
                payload[..8].copy_from_slice(&lon.to_be_bytes());
                payload[8..].copy_from_slice(&lat.to_be_bytes());
                post(&leaf.raw().to_be_bytes(), &payload);
            }
            Self::Tagged(bytes) => {
                let mut work = GeometryWork::with_limits(WORK_STEPS, WORK_BYTES);
                match Location::decode(bytes, &mut work).and_then(|location| posting_keys(&location, &mut work)) {
                    Ok(keys) => {
                        for &key in keys.as_slice() { post(&covering_key(key), &[]); }
                    }
                    Err(_) => post(&[GEOMETRY_RESIDUAL], &[]),
                }
            }
            Self::Residual => post(&[GEOMETRY_RESIDUAL], &[]),
        }
    }
}

pub enum PostingKeys {
    One(i64),
    Cover(Vec<i64>),
}

impl PostingKeys {
    pub fn as_slice(&self) -> &[i64] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Cover(keys) => keys,
        }
    }
}

fn posting_keys(location: &Location, work: &mut GeometryWork) -> Result<PostingKeys> {
    match &location.geometry.coords {
        Coords::Point(coords) => point_key(coords, location.position_accuracy().unwrap_or(Some(0.0)))
            .map(PostingKeys::One)
            .map_err(|error| invalid(error.to_string())),
        _ if location.geometry.is_empty() => Ok(PostingKeys::One(empty_key())),
        _ => shape_keys(&location.geometry, work)
            .map(PostingKeys::Cover)
            .map_err(geometry_error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_geometry::{Geometry, GeometrySpace, Kind};
    use rtdb_value::spatial_geometry::SpatialValue;

    #[test]
    fn tagged_wkb_geometry_and_positions_decode_and_produce_posting_keys() {
        let mut work = GeometryWork::default();
        let wkb = Geometry::new(Kind::Point, Coords::Point([1.0, 2.0]), GeometrySpace::wgs84_xy()).wkb();
        let geom = Location::decode(&SpatialValue::Geometry(&wkb).encode().unwrap(), &mut work).unwrap();
        assert!(geom.is_point_geometry());
        let pos_no_acc = Location::decode(&SpatialValue::Position { point: &wkb, accuracy: None }.encode().unwrap(), &mut work).unwrap();
        assert!(!pos_no_acc.is_point_geometry());
        let pos_acc = Location::decode(&SpatialValue::Position { point: &wkb, accuracy: Some(5.0) }.encode().unwrap(), &mut work).unwrap();
        assert!(!pos_acc.is_point_geometry());
        assert_eq!(posting_keys(&geom, &mut work).unwrap().as_slice().len(), 1);
        assert_eq!(posting_keys(&pos_no_acc, &mut work).unwrap().as_slice().len(), 1);
        assert_eq!(posting_keys(&pos_acc, &mut work).unwrap().as_slice().len(), 1);

        let line_wkb = Geometry::new(Kind::LineString, Coords::Points(vec![[0.0, 0.0], [1.0, 1.0]]), GeometrySpace::wgs84_xy()).wkb();
        let invalid_pos = SpatialValue::Position { point: &line_wkb, accuracy: None }.encode().unwrap();
        assert_eq!(Location::decode(&invalid_pos, &mut work).err().unwrap().code.name, "rtdb.spatial/invalid");
    }
}
