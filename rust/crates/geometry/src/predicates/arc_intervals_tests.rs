use super::prepared::{
    Preparation,
    PreparedGeometry,
};
use crate::{
    Coords,
    Geometry,
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Kind,
    Pos,
};

fn rectangle(west: f64, south: f64, east: f64, north: f64) -> Vec<Pos> {
    vec![
        [west, south],
        [east, south],
        [east, north],
        [west, north],
        [west, south],
    ]
}
fn selected(geometry: Geometry, a: Pos, b: Pos) -> Result<Vec<(f64, f64)>, GeometryRefusal> {
    let mut work = GeometryWork::default();
    let area = PreparedGeometry::new(
        geometry,
        Preparation::Topology,
        &mut work,
    )?;
    Ok(area.trajectory_intervals(a, b, &mut work)?
        .into_iter()
        .map(|part| (part.from, part.to))
        .collect())
}

/// Fractions along an arc are angles on the auxiliary sphere, where
/// reduced latitudes move a meridian's halfway point by about 1e-6.
fn close(actual: Vec<(f64, f64)>, expected: &[(f64, f64)]) {
    assert_eq!(actual.len(), expected.len(), "{actual:?} {expected:?}");
    for (a, e) in actual.iter().zip(expected) {
        assert!(
            (a.0 - e.0).abs() < 1e-5 && (a.1 - e.1).abs() < 1e-5,
            "{actual:?} {expected:?}"
        );
    }
}

#[test]
fn trajectory_region_clips_holes_contacts_and_stationary_paths() -> Result<(), GeometryRefusal>
{
    let shell = rectangle(-1.0, -1.0, 1.0, 1.0);
    let area = Geometry::new(
        Kind::Polygon,
        Coords::Lines(vec![shell.clone()]),
        GeometrySpace::wgs84_xy(),
    );
    close(selected(area.clone(), [-2.0, 0.0], [2.0, 0.0])?, &[(0.25, 0.75)]);
    // The step's longer arc bulges north of the square's top arc.
    assert!(selected(area.clone(), [-2.0, 1.0], [2.0, 1.0])?.is_empty());
    assert_eq!(
        selected(area.clone(), [-2.0, 1.0], [-1.0, 1.0])?,
        vec![(1.0, 1.0)]
    );
    assert_eq!(
        selected(area.clone(), [0.0, 0.0], [0.0, 0.0])?,
        vec![(0.0, 1.0)]
    );
    assert!(selected(area, [2.0, 0.0], [2.0, 0.0])?.is_empty());
    // Holes run clockwise.
    let mut hole = rectangle(-0.5, -0.5, 0.5, 0.5);
    hole.reverse();
    let holed = Geometry::new(
        Kind::Polygon,
        Coords::Lines(vec![shell, hole]),
        GeometrySpace::wgs84_xy(),
    );
    close(
        selected(holed, [-2.0, 0.0], [2.0, 0.0])?,
        &[(0.25, 0.375), (0.625, 0.75)],
    );
    Ok(())
}

#[test]
fn trajectory_region_keeps_thin_visits() -> Result<(), GeometryRefusal> {
    let area = Geometry::new(
        Kind::Polygon,
        Coords::Lines(vec![rectangle(0.0, -1.0, 1e-10, 1.0)]),
        GeometrySpace::wgs84_xy(),
    );
    let ranges = selected(area, [-80.0, 0.0], [80.0, 0.0])?;
    assert_eq!(ranges.len(), 1);
    assert!((ranges[0].0 - 0.5).abs() < 1e-12);
    assert!(ranges[0].1 > ranges[0].0);
    assert!(
        ranges[0].1 - ranges[0].0 < 1e-12,
        "a fixed parameter epsilon would discard this visit"
    );
    Ok(())
}

#[test]
fn isolated_seam_contacts_keep_zero_duration() -> Result<(), GeometryRefusal> {
    for longitude in [-180., 180.] {
        let region = Geometry::new(
            Kind::Point,
            Coords::Point([longitude, 0.]),
            GeometrySpace::wgs84_xy(),
        );
        let contacts = selected(region, [170., 0.], [-170., 0.])?;
        assert_eq!(contacts.len(), 1);
        assert_eq!(contacts[0].0, contacts[0].1);
        assert!((contacts[0].0 - 0.5).abs() < 1e-12);
    }
    Ok(())
}

#[test]
fn trajectory_cells_preserve_exact_contacts_and_refuse_collapsed_boundaries(
) -> Result<(), GeometryRefusal> {
    let line = |y| {
        Geometry::new(
            Kind::LineString,
            Coords::Points(vec![[0., y], [1., y]]),
            GeometrySpace::wgs84_xy(),
        )
    };
    // A subnormal latitude's direction rounds onto the equator itself.
    for y in [1e-300, -1e-300, 1e-12, -1e-12] {
        assert!(selected(line(y), [-1., 0.], [2., 0.])?.is_empty());
    }
    close(
        selected(line(0.), [-1., 0.], [2., 0.])?,
        &[(1. / 3., 2. / 3.)],
    );
    let point = Geometry::new(
        Kind::Point,
        Coords::Point([0.1, 0.]),
        GeometrySpace::wgs84_xy(),
    );
    let mut work = GeometryWork::default();
    let point = PreparedGeometry::new(
        point,
        Preparation::Topology,
        &mut work,
    )?;
    let contacts = point.trajectory_intervals([-1., 0.], [2., 0.], &mut work)?;
    assert_eq!(contacts.len(), 1);
    assert_eq!(contacts[0].from, contacts[0].to);
    assert_eq!(contacts[0].start, [0.1, 0.]);
    assert_eq!(contacts[0].end, [0.1, 0.]);
    // 1e-300 degrees of longitude is a distinct direction whose angle
    // from the step's start rounds to its neighbour's.
    let thin = Geometry::new(
        Kind::Polygon,
        Coords::Lines(vec![rectangle(0., -1., 1e-300, 1.)]),
        GeometrySpace::wgs84_xy(),
    );
    let refusal = selected(thin, [-1., 0.], [1., 0.]).unwrap_err();
    assert_eq!(
        refusal.code,
        crate::GeometryRefusalCode::SpatialPrecisionLoss,
        "{refusal:?}"
    );
    // Two components separated by a real gap cannot become one visit when
    // their exact cut parameters round to the same binary64 fraction.
    let gap = Geometry::new(
        Kind::MultiLineString,
        Coords::Lines(vec![
            vec![[-1., 0.], [0., 0.]],
            vec![[1e-300, 0.], [1., 0.]],
        ]),
        GeometrySpace::wgs84_xy(),
    );
    assert_eq!(
        selected(gap, [-2., 0.], [2., 0.]).unwrap_err().code,
        crate::GeometryRefusalCode::SpatialPrecisionLoss
    );
    Ok(())
}

#[test]
fn trajectory_region_splits_the_seam_and_unifies_its_aliases() -> Result<(), GeometryRefusal> {
    let area = Geometry::new(
        Kind::MultiPolygon,
        Coords::Polygons(vec![
            vec![rectangle(179.5, -1.0, 180.0, 1.0)],
            vec![rectangle(-180.0, -1.0, -179.5, 1.0)],
        ]),
        GeometrySpace::wgs84_xy(),
    );
    for (a, b) in [([179.0, 0.0], [-179.0, 0.0]), ([-179.0, 0.0], [179.0, 0.0])] {
        close(selected(area.clone(), a, b)?, &[(0.25, 0.75)]);
    }
    let west = Geometry::new(
        Kind::Polygon,
        Coords::Lines(vec![rectangle(-180.0, -1.0, -179.5, 1.0)]),
        GeometrySpace::wgs84_xy(),
    );
    assert_eq!(
        selected(west.clone(), [180.0, 0.0], [180.0, 0.0])?,
        vec![(0.0, 1.0)]
    );
    close(
        selected(west.clone(), [180.0, 0.0], [-180.0, 2.0])?,
        &[(0.0, 0.5)],
    );
    close(
        selected(west.clone(), [180.0, 0.0], [-179.0, 0.0])?,
        &[(0.0, 0.5)],
    );
    assert_eq!(
        selected(west, [179.0, 0.0], [180.0, 0.0])?,
        vec![(1.0, 1.0)]
    );
    let greenwich = Geometry::new(
        Kind::Polygon,
        Coords::Lines(vec![rectangle(-1.0, -1.0, 1.0, 1.0)]),
        GeometrySpace::wgs84_xy(),
    );
    assert!(selected(greenwich, [179.0, 0.0], [-179.0, 0.0])?.is_empty());
    // Motion follows the great elliptic arc: across the seam along the
    // equator, and over the pole between nearly opposite meridians.
    let seam = crate::trajectory::position_at([170.0, 0.0], [-170.0, 0.0], 0.5);
    assert!((seam[0].abs() - 180.0).abs() <= 1e-9 && seam[1].abs() <= 1e-9);
    let over = crate::trajectory::position_at([0.0, 0.0], [180.0, 2.0], 0.5);
    assert!(over[0] == 0.0 && over[1] > 89.0);
    Ok(())
}
