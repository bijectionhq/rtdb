//! RTDB's tagged spatial values, reference accounting and typed refusals.

use bijection_geometry::{Geometry, GeometryError, GeometryErrorKind, GeometryWork, predicates::prepared::PreparedGeometry};
use rtdb_storage_encoding::spatial_geometry::SpatialValue;
use rtdb_value::error::{Anomaly, Result};

pub use crate::errors::geometry_error;
pub use bijection_geometry::spatial_read::{Classification, Location, Predicate, WORK_BYTES, WORK_STEPS};

pub fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_SPATIAL, message)
}

pub fn encode_geometry(geometry: &Geometry) -> Result<Vec<u8>> {
    SpatialValue::Geometry(&geometry.wkb()).encode()
}

pub fn decode_location(bytes: &[u8], work: &mut GeometryWork) -> Result<Location> {
    Location::decode(bytes, work).map_err(geometry_error)
}

pub fn parse_predicate(name: &str, radius_m: Option<f64>, reported_center: bool) -> Result<Predicate> {
    Predicate::parse(name, radius_m, reported_center).map_err(geometry_error)
}

/// Datum returns the original geometry on either failure. Keep the caller's
/// full anomaly alongside the work refusal that stops preparation.
pub fn prepare_geometry(
    predicate: Predicate,
    region: Geometry,
    work: &mut GeometryWork,
    mut account_references: impl FnMut(usize, usize) -> Result<()>,
) -> std::result::Result<PreparedGeometry, (Geometry, Anomaly)> {
    let mut refusal = None;
    let prepared = predicate.prepare_geometry(region, work, |reserved, growth| {
        account_references(reserved, growth).map_err(|error| {
            let message = error.message.clone().unwrap_or_default();
            refusal = Some(error);
            GeometryError { kind: GeometryErrorKind::WorkLimit, message }
        })
    });
    prepared.map_err(|(region, error)| (region, refusal.unwrap_or_else(|| geometry_error(error))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Coords, GeometrySpace, Kind};
    use rtdb_value::error::{Kind as ErrorKind, UnavailableKind};

    #[test]
    fn stored_positions_keep_accuracy_and_geometry_failures_keep_their_wording() -> Result<()> {
        let point = Geometry::new(Kind::Point, Coords::Point([1.0, 2.0]), GeometrySpace::wgs84_xy());
        let wkb = point.wkb();
        for accuracy in [None, Some(2.5)] {
            let bytes = SpatialValue::Position { point: &wkb, accuracy }.encode()?;
            let location = decode_location(&bytes, &mut GeometryWork::default())?;
            assert_eq!(location.position_accuracy(), Some(accuracy));
            assert_eq!(location.geometry.wkb(), wkb);
        }
        let bytes = encode_geometry(&point)?;
        let location = decode_location(&bytes, &mut GeometryWork::default())?;
        assert_eq!(location.position_accuracy(), None);
        let invalid = decode_location(&[3], &mut GeometryWork::default()).err().unwrap();
        assert_eq!(invalid.code, rtdb_value::errors::INVALID_GEOMETRY);
        assert_eq!(invalid.message.as_deref(), Some("Unknown location encoding"));

        let exhausted = || GeometryWork::with_limits(0, 0);
        let original = Location::decode(&bytes, &mut exhausted()).err().unwrap();
        let error = decode_location(&bytes, &mut exhausted()).err().unwrap();
        assert_eq!(error.code.name, "rtdb.spatial/work-limit");
        assert_eq!(error.kind, ErrorKind::Unavailable(UnavailableKind::Unavailable));
        assert_eq!(error.message, Some(original.message));
        Ok(())
    }
}
