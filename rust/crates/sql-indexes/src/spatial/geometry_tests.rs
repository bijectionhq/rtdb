use rtdb_geometry::{Coords, Geometry, GeometrySpace, GeometryWork, Kind};
use rtdb_geometry::spatial_read::{Predicate, prepare_geometry};

fn work_limit() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("rtdb.spatial/work-limit", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Spatial preparation exceeded its work budget")
}

#[test]
fn spatial_preparation_moves_the_decoded_coordinates_and_returns_them_on_refusal() {
    let build = || Geometry::new(
        Kind::LineString,
        Coords::Points(vec![[0.0, 0.0], [1.0, 1.0]]),
        GeometrySpace::wgs84_xy(),
    );
    let origin = build();
    let Coords::Points(points) = &origin.coords else { unreachable!() };
    let original = points.as_ptr();
    let predicate = Predicate::WithinDistance(100.0);
    let mut work = GeometryWork::default();
    let prepared = prepare_geometry(predicate, origin, &mut work, |_, _| Ok(())).unwrap();
    let Coords::Points(points) = &prepared.coords else { unreachable!() };
    assert_eq!(points.as_ptr(), original);

    let origin = build();
    let Coords::Points(points) = &origin.coords else { unreachable!() };
    let original = points.as_ptr();
    let mut work = GeometryWork::default();
    let error = prepare_geometry(predicate, origin, &mut work, |_, _| Err(work_limit()));
    let Err((returned, error)) = error else { panic!("expected preparation refusal") };
    let Coords::Points(points) = returned.coords else { unreachable!() };
    assert_eq!(points.as_ptr(), original);
    assert_eq!(error, work_limit());
}
