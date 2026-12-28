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

#[test]
fn symmetric_difference_evaluates_in_one_arrangement_and_releases_scratch() -> Result<(), GeometryRefusal> {
    let a = planar("POLYGON ((0 0,2 0,2 2,0 2,0 0))")?;
    let b = planar("POLYGON ((1 1,3 1,3 3,1 3,1 1))")?;
    let ab = overlay(&a, &b, Overlay::SymmetricDifference, &mut GeometryWork::default())?;
    let ba = overlay(&b, &a, Overlay::SymmetricDifference, &mut GeometryWork::default())?;
    assert_eq!(ab.kind, Kind::MultiPolygon);
    assert_eq!(area(&ab)?, 6.0);
    assert_eq!(area(&ba)?, 6.0);
    assert!(crate::predicates::topology(
        &ab,
        &ba,
        crate::predicates::TopologyPredicate::Equals,
        &mut GeometryWork::default(),
    )?);

    let self_diff = overlay(&a, &a, Overlay::SymmetricDifference, &mut GeometryWork::default())?;
    assert!(self_diff.is_empty());

    // Edge-adjacent squares dissolve their shared interior edge into one rectangle.
    let adjacent = planar("POLYGON ((2 0,4 0,4 2,2 2,2 0))")?;
    let merged = overlay(&a, &adjacent, Overlay::SymmetricDifference, &mut GeometryWork::default())?;
    assert_eq!(merged.kind, Kind::Polygon);
    assert_eq!(area(&merged)?, 8.0);

    // An inner square becomes a hole in the outer square.
    let outer = planar("POLYGON ((0 0,4 0,4 4,0 4,0 0))")?;
    let inner = planar("POLYGON ((1 1,3 1,3 3,1 3,1 1))")?;
    let holed = overlay(&outer, &inner, Overlay::SymmetricDifference, &mut GeometryWork::default())?;
    assert_one_hole(&holed);
    assert_eq!(area(&holed)?, 12.0);

    // Repeated calls reuse one scoped work account without accumulating scratch.
    let mut once = GeometryWork::default();
    let _ = overlay(&a, &b, Overlay::SymmetricDifference, &mut once)?;
    let single_peak = once.usage().peak_allocated_bytes;
    let mut repeated = GeometryWork::default();
    for _ in 0..4 {
        let _ = overlay(&a, &b, Overlay::SymmetricDifference, &mut repeated)?;
    }
    assert_eq!(repeated.usage().peak_allocated_bytes, single_peak);
    Ok(())
}

#[test]
fn symmetric_difference_survives_a_sub_rounding_sliver_on_one_side() -> Result<(), GeometryRefusal> {
    // `a \ b` collapses below binary64 resolution at x = 12.999999999999998 while `b \ a` has area ~8.
    let a = planar("POLYGON ((10 0.9999999999999998,13 1,10 1,10 0.9999999999999998))")?;
    let b = planar("POLYGON ((9 0,12.999999999999998 0,12.999999999999998 2,9 2,9 0))")?;
    for (left, right) in [(&a, &b), (&b, &a)] {
        let result = overlay(left, right, Overlay::SymmetricDifference, &mut GeometryWork::default())?;
        assert_eq!(result.kind, Kind::Polygon);
        assert!((area(&result)? - 8.0).abs() < 1e-9);
    }
    Ok(())
}

#[test]
fn sphere_polar_buffers_produce_valid_caps_around_both_poles() -> Result<(), GeometryRefusal> {
    let radius_m = 6_371_000.0;
    let space = GeometrySpace::wgs84_sphere(radius_m).expect("sphere space");
    for lat in [90.0, -90.0] {
        let pole = Geometry::new(Kind::Point, crate::Coords::Point([0.0, lat]), space.clone());
        let cap = buffer(&pole, 50_000.0, 500.0, &mut GeometryWork::default())?;
        assert_eq!(cap.kind, Kind::Polygon);
        assert!(crate::predicates::covered_by(&pole, &cap, &mut GeometryWork::default())?);
        let expected_area = 2.0 * core::f64::consts::PI * radius_m * radius_m
            * (1.0 - libm::cos(50_000.0 / radius_m));
        let measured = area(&cap)?;
        assert!((measured - expected_area).abs() / expected_area < 0.05, "lat={lat} area={measured}");
    }
    Ok(())
}

#[test]
fn geographic_buffer_measures_outward_chord_bow_past_quarter_meridian() -> Result<(), GeometryRefusal> {
    let radius_m = 6_371_000.0;
    let space = GeometrySpace::wgs84_sphere(radius_m).expect("sphere space");
    let origin = Geometry::new(Kind::Point, crate::Coords::Point([0.0, 90.0]), space.clone());
    // 15,000 km exceeds pi*R/2 (~10,007 km), so chords bow outward toward the south pole.
    let metres = 15_000_000.0;
    let budget = 50_000.0;
    let (inner, deviation, _) = crate::offset::buffer(
        &space,
        &origin,
        metres,
        budget,
        crate::generator::generator_step::Side::Inner,
        &mut GeometryWork::default(),
    )?;
    assert!(deviation > 0.0 && deviation <= budget, "deviation={deviation}");
    for ring in inner.polygons().into_iter().flatten() {
        for pair in ring.windows(2) {
            let mid = crate::generator::along(&space, (pair[0], pair[1]), 0.5);
            let d = radius_m * crate::sphere::angle([0.0, 90.0], mid);
            assert!(d <= metres, "inner chord midpoint {d} exceeded {metres}");
        }
    }
    Ok(())
}

#[test]
fn collapsed_buffer_stadium_refuses_precision_loss_not_invalid_geometry() {
    let radius_m = 6_371_000.0;
    let sphere = GeometrySpace::wgs84_sphere(radius_m).expect("sphere space");
    let pole = Geometry::new(Kind::Point, crate::Coords::Point([0.0, 90.0]), sphere);
    let polar_tiny = buffer(&pole, 1e-10, 1.0, &mut GeometryWork::default())
        .expect_err("polar sub-resolution stadium collapses");
    assert_eq!(polar_tiny.code, GeometryRefusalCode::SpatialPrecisionLoss);

    let point = Geometry::new(Kind::Point, crate::Coords::Point([10.0, 20.0]), GeometrySpace::wgs84_xy());
    let tiny = buffer(&point, 1e-12, 1.0, &mut GeometryWork::default())
        .expect_err("sub-resolution stadium collapses");
    assert_eq!(tiny.code, GeometryRefusalCode::SpatialPrecisionLoss);
}

#[test]
fn geographic_buffer_at_or_past_half_meridian_refuses_whole_earth_and_outer_overshoot() -> Result<(), GeometryRefusal> {
    let radius_m = 6_371_000.0;
    let sphere = GeometrySpace::wgs84_sphere(radius_m).expect("sphere space");
    let sphere_origin = Geometry::new(Kind::Point, crate::Coords::Point([0.0, 0.0]), sphere.clone());
    let sphere_pole = Geometry::new(Kind::Point, crate::Coords::Point([0.0, 90.0]), sphere.clone());
    let sphere_half = core::f64::consts::PI * radius_m;

    for (geom, metres, budget) in [
        (&sphere_origin, 20_020_000.0, 10_000.0),
        (&sphere_pole, sphere_half, 1_000.0),
    ] {
        let err = buffer(geom, metres, budget, &mut GeometryWork::default())
            .expect_err("sphere buffer at or past pi*R covers the whole earth");
        assert_eq!(err.code, GeometryRefusalCode::InvalidGeometry, "{err:?}");
        assert!(err.message.contains("whole earth"), "{err:?}");
    }

    let wgs84 = GeometrySpace::wgs84_xy();
    let wgs84_origin = Geometry::new(Kind::Point, crate::Coords::Point([0.0, 0.0]), wgs84.clone());
    for metres in [20_020_000.0, crate::predicates::MAX_POINT_DISTANCE_METRES] {
        let err = buffer(&wgs84_origin, metres, 10_000.0, &mut GeometryWork::default())
            .expect_err("wgs84 buffer at or past half-meridian covers the whole earth");
        assert_eq!(err.code, GeometryRefusalCode::InvalidGeometry, "{err:?}");
        assert!(err.message.contains("whole earth"), "{err:?}");
    }

    // Empty inputs remain unchanged regardless of buffer distance.
    for space in [sphere.clone(), wgs84.clone()] {
        let empty = Geometry::new(Kind::Point, crate::Coords::Empty, space);
        let unchanged = buffer(&empty, 20_020_000.0, 10_000.0, &mut GeometryWork::default())?;
        assert!(unchanged.is_empty());
    }

    // Outer buffer close enough to the half-meridian that its offset radius overshoots past the antipode refuses cleanly.
    let outer_sphere = crate::offset::buffer(
        &sphere,
        &sphere_origin,
        sphere_half - 100.0,
        10_000.0,
        crate::generator::generator_step::Side::Outer,
        &mut GeometryWork::default(),
    )
    .expect_err("outer sphere buffer pushing past pi*R must refuse");
    assert_eq!(outer_sphere.code, GeometryRefusalCode::SpatialPrecisionLoss, "{outer_sphere:?}");

    let outer_wgs84 = crate::offset::buffer(
        &wgs84,
        &wgs84_origin,
        crate::predicates::MAX_POINT_DISTANCE_METRES - 100.0,
        10_000.0,
        crate::generator::generator_step::Side::Outer,
        &mut GeometryWork::default(),
    )
    .expect_err("outer wgs84 buffer pushing past half-meridian must refuse");
    assert_eq!(outer_wgs84.code, GeometryRefusalCode::SpatialPrecisionLoss, "{outer_wgs84:?}");
    Ok(())
}

#[test]
fn direct_boundary_handles_points_lines_polygons_collections_and_refusals() -> Result<(), GeometryRefusal> {
    let point = planar("POINT (1 2)")?;
    let point_boundary = boundary(&point, &mut GeometryWork::default())?;
    assert_eq!(point_boundary.kind, Kind::GeometryCollection);
    assert!(point_boundary.is_empty());

    let open_line = planar("LINESTRING (0 0,1 1,2 0)")?;
    let ends = boundary(&open_line, &mut GeometryWork::default())?;
    assert_eq!(ends.kind, Kind::MultiPoint);
    assert_eq!(ends.position_count(), 2);

    let closed_line = planar("LINESTRING (0 0,1 0,1 1,0 0)")?;
    let closed_boundary = boundary(&closed_line, &mut GeometryWork::default())?;
    assert_eq!(closed_boundary.kind, Kind::GeometryCollection);
    assert!(closed_boundary.is_empty());

    // Mod-2 rule: overlapping lines cancel their interior meeting vertex.
    let multi = planar("MULTILINESTRING ((0 0,1 0),(0 0,2 0))")?;
    let multi_ends = boundary(&multi, &mut GeometryWork::default())?;
    assert_eq!(multi_ends.kind, Kind::MultiPoint);
    assert_eq!(multi_ends.position_count(), 2);

    // Single-ring polygon emits a LineString; polygon with hole emits a MultiLineString.
    let square = planar("POLYGON ((0 0,2 0,2 2,0 2,0 0))")?;
    let shell = boundary(&square, &mut GeometryWork::default())?;
    assert_eq!(shell.kind, Kind::LineString);
    assert_eq!(
        crate::topology::relation::matrix(&shell, &square, &mut GeometryWork::default())?,
        "F1FFFF2F2",
    );

    // Polygon with hole emits both boundary rings and relates to the polygon as its boundary.
    let holed = planar("POLYGON ((0 0,4 0,4 4,0 4,0 0),(1 1,1 3,3 3,3 1,1 1))")?;
    let rings = boundary(&holed, &mut GeometryWork::default())?;
    assert_eq!(rings.kind, Kind::MultiLineString);
    assert_eq!(rings.lines().len(), 2);
    assert_eq!(
        crate::topology::relation::matrix(&rings, &holed, &mut GeometryWork::default())?,
        "F1FFFF2F2",
    );

    // Mixed-dimension collection is refused as InvalidGeometry.
    let mixed = planar("GEOMETRYCOLLECTION (POINT (0 0),LINESTRING (0 0,1 0))")?;
    assert_eq!(
        boundary(&mixed, &mut GeometryWork::default()).expect_err("mixed dimensions").code,
        GeometryRefusalCode::InvalidGeometry,
    );
    Ok(())
}

#[test]
fn geographic_edge_buffers_past_quarter_meridian_avoid_caustic_bow_ties() -> Result<(), GeometryRefusal> {
    let radius_m = 6_371_000.0;
    let sphere = GeometrySpace::wgs84_sphere(radius_m).expect("sphere space");
    let line = Geometry::new(
        Kind::LineString,
        crate::Coords::Points(vec![[0.0, 0.0], [10.0, 0.0]]),
        sphere.clone(),
    );
    // 12,000 km exceeds pi*R/2 (~10,007.5 km); on the sphere the exact buffer
    // of a segment past the quarter meridian is the union of its two endpoint disks.
    let metres = 12_000_000.0;
    let budget = 50_000.0;
    for side in [
        crate::generator::generator_step::Side::Nearest,
        crate::generator::generator_step::Side::Inner,
        crate::generator::generator_step::Side::Outer,
    ] {
        let (buffered, deviation, _) = crate::offset::buffer(
            &sphere,
            &line,
            metres,
            budget,
            side,
            &mut GeometryWork::default(),
        )?;
        assert_eq!(buffered.kind, Kind::Polygon, "side={side:?}");
        assert!(deviation <= budget, "side={side:?} deviation={deviation}");
        for inside in [[0.0, 0.0], [5.0, 0.0], [10.0, 0.0], [5.0, 90.0], [5.0, -90.0]] {
            let pt = Geometry::new(Kind::Point, crate::Coords::Point(inside), sphere.clone());
            assert!(
                crate::predicates::covered_by(&pt, &buffered, &mut GeometryWork::default())?,
                "side={side:?} missing {inside:?}",
            );
        }
        let far = Geometry::new(Kind::Point, crate::Coords::Point([-175.0, 0.0]), sphere.clone());
        assert!(
            !crate::predicates::covered_by(&far, &buffered, &mut GeometryWork::default())?,
            "side={side:?} should exclude antipodal midpoint",
        );
        for ring in buffered.polygons().into_iter().flatten() {
            for pair in ring.windows(2) {
                let mid = crate::generator::along(&sphere, (pair[0], pair[1]), 0.5);
                let d = crate::predicates::space_segment_distance(
                    &sphere,
                    (mid, mid),
                    ([0.0, 0.0], [10.0, 0.0]),
                    f64::INFINITY,
                    &mut GeometryWork::default(),
                )?;
                match side {
                    crate::generator::generator_step::Side::Inner => {
                        assert!(d <= metres, "inner chord midpoint {d} exceeded {metres}");
                    },
                    crate::generator::generator_step::Side::Outer => {
                        assert!(d >= metres, "outer chord midpoint {d} fell below {metres}");
                    },
                    crate::generator::generator_step::Side::Nearest => {
                        assert!((d - metres).abs() <= budget, "nearest chord midpoint {d} vs {metres}");
                    },
                }
            }
        }
    }

    // A long sphere segment whose endpoint disks cover the whole globe refuses cleanly by name.
    let long_line = Geometry::new(
        Kind::LineString,
        crate::Coords::Points(vec![[0.0, 0.0], [170.0, 0.0]]),
        sphere.clone(),
    );
    let whole = buffer(&long_line, metres, budget, &mut GeometryWork::default())
        .expect_err("segment whose endpoint disks cover the whole sphere must refuse");
    assert_eq!(whole.code, GeometryRefusalCode::InvalidGeometry, "{whole:?}");
    assert!(whole.message.contains("whole earth"), "{whole:?}");

    // On ellipsoidal WGS84, an edge buffer past the quarter-meridian caustic refuses
    // honestly instead of constructing a bow-tie or reporting sub-resolution collapse.
    let wgs84 = GeometrySpace::wgs84_xy();
    let wgs84_line = Geometry::new(
        Kind::LineString,
        crate::Coords::Points(vec![[0.0, 0.0], [10.0, 0.0]]),
        wgs84.clone(),
    );
    let caustic = buffer(&wgs84_line, metres, budget, &mut GeometryWork::default())
        .expect_err("wgs84 edge buffer past quarter-meridian caustic must refuse");
    assert_eq!(caustic.code, GeometryRefusalCode::SpatialPrecisionLoss, "{caustic:?}");
    assert!(caustic.message.contains("caustic"), "{caustic:?}");
    assert!(!caustic.message.contains("coordinate resolution"), "{caustic:?}");

    // Below the caustic, WGS84 edge buffers continue to succeed cleanly.
    let sub_caustic = buffer(&wgs84_line, 1_000_000.0, 10_000.0, &mut GeometryWork::default())?;
    assert_eq!(sub_caustic.kind, Kind::Polygon);
    Ok(())
}

#[test]
fn exported_relate_bearing_destination_and_r17_kernels_work_publicly() -> Result<(), GeometryRefusal> {
    let mut work = GeometryWork::default();
    let square = planar("POLYGON ((0 0, 2 0, 2 2, 0 2, 0 0))")?;
    let inside = planar("POINT (1 1)")?;
    assert_eq!(relate(&square, &inside, &mut work)?, "0F2FF1FF2");
    assert!(relate_pattern(&square, &inside, "0*****FF*", &mut work)?);
    assert!(relate_pattern(&square, &inside, "T*****ff*", &mut work)?);
    assert!(!relate_pattern(&square, &inside, "F********", &mut work)?);
    assert!(relate_pattern(&square, &inside, "bad", &mut work).is_err());

    let wgs84 = GeometrySpace::wgs84_xy();
    let origin = Geometry::new(Kind::Point, crate::Coords::Point([0.0, 0.0]), wgs84);
    let moved = crate::construction::destination(origin, 90.0, 10_000.0, &mut work)?;
    let crate::Coords::Point(target) = moved.coords else { panic!("expected point") };
    assert!((crate::construction::initial_bearing([0.0, 0.0], target) - 90.0).abs() < 1e-9);
    assert!(crate::construction::destination(square.clone(), 0.0, 10.0, &mut work).is_err());
    Ok(())
}
