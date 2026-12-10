use rtdb_geometry::{Coords, Geometry, GeometrySpace, GeometryWork, Kind};
use rtdb_value::spatial_geometry::SpatialValue;

use rtdb_geometry::spatial_read::{Location, Predicate};

fn work_limit() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_value::error::Code::new("rtdb.spatial/work-limit", rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid)), "Spatial preparation exceeded its work budget")
}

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
    assert_eq!(geom.keys(&mut work).unwrap().as_slice().len(), 1);
    assert_eq!(pos_no_acc.keys(&mut work).unwrap().as_slice().len(), 1);
    assert_eq!(pos_acc.keys(&mut work).unwrap().as_slice().len(), 1);

    let line_wkb = Geometry::new(Kind::LineString, Coords::Points(vec![[0.0, 0.0], [1.0, 1.0]]), GeometrySpace::wgs84_xy()).wkb();
    let invalid_pos = SpatialValue::Position { point: &line_wkb, accuracy: None }.encode().unwrap();
    assert_eq!(Location::decode(&invalid_pos, &mut work).err().unwrap().code.name, "rtdb.spatial/invalid");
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
    let prepared = predicate.prepare_geometry(origin, &mut work, |_, _| Ok(())).unwrap();
    let Coords::Points(points) = &prepared.coords else { unreachable!() };
    assert_eq!(points.as_ptr(), original);

    let origin = build();
    let Coords::Points(points) = &origin.coords else { unreachable!() };
    let original = points.as_ptr();
    let mut work = GeometryWork::default();
    let error = predicate.prepare_geometry(origin, &mut work, |_, _| Err(work_limit()));
    let Err((returned, error)) = error else { panic!("expected preparation refusal") };
    let Coords::Points(points) = returned.coords else { unreachable!() };
    assert_eq!(points.as_ptr(), original);
    assert_eq!(error.code, work_limit().code);
}
