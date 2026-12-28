use super::*;
use crate::{GeometryRefusalCode, Kind, LinearUnit, SegmentModel};

fn planar(text: &str) -> Result<Geometry, GeometryRefusal> {
    let space = GeometrySpace {
        frame: CoordinateFrame::Cartesian { name: "site".into(), unit: LinearUnit::metre() },
        segments: SegmentModel::CoordinateLinear,
        ..GeometrySpace::wgs84_xy()
    };
    crate::wkt::decode_with_work(text, &space, &crate::LARGE, &mut GeometryWork::default())
}

fn area(of: &Geometry) -> Result<f64, GeometryRefusal> {
    crate::measure::measure(of, Measurement::Area, &mut GeometryWork::default())
}

fn assert_one_hole(value: &Geometry) {
    assert_eq!(value.kind, Kind::Polygon);
    assert_eq!(value.ring_count(), 2);
}

#[test]
fn union_splits_the_void_from_the_shell_at_their_shared_corner() -> Result<(), GeometryRefusal> {
    let a = planar("POLYGON ((0 0,4 0,4 1,1 1,1 3,2 3,2 4,0 4,0 0))")?;
    let b = planar("POLYGON ((2 3,4 1,4 4,2 4,2 3))")?;
    for (left, right) in [(&a, &b), (&b, &a)] {
        let result = overlay(left, right, Overlay::Union, &mut GeometryWork::default())?;
        assert_one_hole(&result);
        assert_eq!(area(&result)?, 12.0);
    }
    Ok(())
}

#[test]
fn difference_keeps_a_hole_tangent_to_a_shell_edge() -> Result<(), GeometryRefusal> {
    let square = planar("POLYGON ((0 0,4 0,4 4,0 4,0 0))")?;
    let diamond = planar("POLYGON ((2 0,3 1,2 2,1 1,2 0))")?;
    let result = overlay(&square, &diamond, Overlay::Difference, &mut GeometryWork::default())?;
    assert_one_hole(&result);
    assert_eq!(area(&result)?, 14.0);
    Ok(())
}

#[test]
fn buffer_caps_touching_at_one_vertex_enclose_a_hole() -> Result<(), GeometryRefusal> {
    let curve = planar("LINESTRING (6 2,6 0,0 0,0 6,6 6,6 4)")?;
    let result = buffer(&curve, 1.0, 0.2, &mut GeometryWork::default())?;
    assert_one_hole(&result);
    let centre = planar("POINT (3 3)")?;
    assert!(!crate::predicates::covered_by(&centre, &result, &mut GeometryWork::default())?);
    Ok(())
}

#[test]
fn isolated_hole_contacts_allow_a_common_junction_and_a_shared_start() -> Result<(), GeometryRefusal> {
    let pair = planar("POLYGON ((0 0,6 0,6 6,0 6,0 0),
        (3 3,1 3,1 1,3 1,3 3),(3 3,5 3,5 5,3 5,3 3))")?;
    assert_eq!(area(&pair)?, 28.0);
    let junction = planar("POLYGON ((3 0,6 0,6 6,0 6,0 0,3 0),
        (3 0,2 2,1 1,3 0),(3 0,5 1,4 2,3 0))")?;
    assert_eq!(area(&junction)?, 33.0);
    Ok(())
}

#[test]
fn admission_refuses_separators_crossings_shared_edges_and_self_touches() {
    for holes in [
        "(3 0,5 3,3 6,1 3,3 0)",
        "(3 0,4 1,3 3,2 1,3 0),(3 3,4 5,3 6,2 5,3 3)",
        "(1 1,4 1,4 4,1 4,1 1),(2 2,5 2,5 5,2 5,2 2)",
        "(1 1,4 1,4 4,1 4,1 1),(1 1,3 2,2 3,1 1)",
        "(1 1,3 1,3 3,1 3,1 1),(3 1,5 1,5 3,3 3,3 1)",
        "(2 0,4 0,4 2,2 2,2 0)",
        "(2 0,3 -1,1 -1,2 0)",
        "(2 -1,3 1,1 1,2 -1)",
        "(3 3,1 3,1 1,3 3,5 3,5 5,3 3)",
    ] {
        let text = format!("POLYGON ((0 0,6 0,6 6,0 6,0 0),{holes})");
        assert_eq!(planar(&text).expect_err(&text).code, GeometryRefusalCode::InvalidGeometry);
    }
}
