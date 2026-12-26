//! Union boundary refinement for uncertain positions on mixed collections.
use super::{
    places::{in_either, settled},
    point_relation,
    reach::within_slack,
    space_segment_distance,
    Classification,
};
use crate::{
    topology::{
        visit_boundary_at,
        BoundaryDomain,
    },
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Pos,
    Rel,
};

#[path = "collection_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod collection_step;

use collection_step::{member_asks, traces_union, MemberAsks};

/// Whether the boundary of the members' union comes as near to a position as
/// its accuracy, at the edges that are asked for.
pub(super) fn reaches_boundary(
    point: Pos,
    accuracy: f64,
    geometry: &Geometry,
    members: &[&Geometry],
    asked: &dyn Fn((Pos, Pos)) -> bool,
    work: &mut GeometryWork,
) -> Result<bool, GeometryRefusal> {
    visit_boundary_at(geometry, members, BoundaryDomain::Union, asked, work, &mut |piece, work| {
        let distance = space_segment_distance(
            &geometry.space,
            (point, point),
            (piece.start, piece.end),
            f64::INFINITY,
            work,
        )?;
        Ok(within_slack(distance, accuracy + piece.rounding_error_m))
    })
}

/// Whether an equal member is held already. Each comparison is charged.
fn is_held(relevant: &[&Geometry], member: &Geometry, work: &mut GeometryWork) -> Result<bool, GeometryRefusal> {
    for prior in relevant {
        work.charge(member.position_count())?;
        if *prior == member {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The classification from the members one by one, and the distinct members that are uncertain. The first member that the
/// position is inside ends the search.
fn by_member<'m>(
    point: Pos,
    accuracy: f64,
    members: &'m [Geometry],
    work: &mut GeometryWork,
) -> Result<(Classification, Vec<&'m Geometry>), GeometryRefusal> {
    let mut relevant = Vec::new();
    let mut found = Classification::Outside;
    for member in members {
        let one = super::classify(point, Some(accuracy), member, work)?;
        found = in_either(found, one);
        match member_asks(one) {
            MemberAsks::Settles => break,
            MemberAsks::Passes => {},
            MemberAsks::Refines => {
                if !is_held(&relevant, member, work)? {
                    relevant.push(member);
                }
            },
            MemberAsks::Refuses => return Err(crate::invalid("A member has no classification at a known accuracy")),
        }
    }
    Ok((found, relevant))
}

/// A collection is a union. Member boundaries covered by another member's
/// interior, or by area on both sides of a shared edge, are not its boundary.
/// Refinement partitions edges at every crossing before deciding exposure.
pub(super) fn classify(
    point: Pos,
    accuracy: f64,
    geometry: &Geometry,
    members: &[Geometry],
    work: &mut GeometryWork,
) -> Result<Classification, GeometryRefusal> {
    work.scoped(|work| {
        work.allocate(
            members
                .len()
                .saturating_mul(std::mem::size_of::<&Geometry>()),
        )?;
        let (found, relevant) = by_member(point, accuracy, members, work)?;
        if !traces_union(found, relevant.len()) {
            return Ok(found);
        }
        let inside = relevant.iter().try_fold(false, |inside, member| {
            Ok::<_, GeometryRefusal>(inside || point_relation(point, member, work)? != Rel::Outside)
        })?;
        let reaches = reaches_boundary(point, accuracy, geometry, &relevant, &|_| true, work)?;
        Ok(settled(reaches, !inside))
    })
}

#[cfg(test)]
mod tests {
    use serde_json::{
        json,
        Value,
    };

    use super::*;
    use crate::{
        CoordinateFrame,
        GeometryDeclaration,
        GeometrySpace,
        LinearUnit,
        Size,
    };

    fn square(west: f64, south: f64, east: f64, north: f64) -> Value {
        json!({"type":"Polygon","coordinates":[[[west,south],[east,south],[east,north],[west,north],[west,south]]]})
    }
    fn verify(
        value: Value,
        space: GeometrySpace,
        point: Pos,
        accuracy: f64,
        expected: &str,
    ) -> Result<(), GeometryRefusal> {
        let geometry = crate::admit_value(
            &crate::Gv::from(&value),
            &GeometryDeclaration {
                space,
                size: Size::Large,
            },
        )?;
        assert_eq!(
            super::super::classify(
                point,
                Some(accuracy),
                &geometry,
                &mut GeometryWork::default()
            )?
            .name(),
            expected
        );
        let prepared = super::super::prepared::PreparedGeometry::new(
            geometry,
            crate::predicates::prepared::Preparation::Topology,
            &mut GeometryWork::default(),
        )?;
        assert_eq!(
            prepared.classify(point, Some(accuracy), &mut GeometryWork::default())?.name(),
            expected
        );
        Ok(())
    }
    #[test]
    fn collection_uncertainty_uses_exposed_union_boundaries() -> Result<(), GeometryRefusal> {
        let mut space = GeometrySpace::wgs84_xy();
        space.segments = crate::SegmentModel::CoordinateLinear;
        space.frame = CoordinateFrame::Cartesian {
            name: "local".into(),
            unit: LinearUnit::metre(),
        };
        let adjacent = json!({"type":"GeometryCollection","geometries":[square(-2.0,-1.0,0.0,1.0),square(0.0,-1.0,2.0,1.0)]});
        verify(adjacent, space.clone(), [0.0, 0.0], 0.25, "inside")?;
        let junction = json!({"type":"GeometryCollection","geometries":[square(-2.0,-2.0,0.0,2.0),square(0.0,-2.0,2.0,0.0),square(0.0,0.0,2.0,2.0),{"type":"Point","coordinates":[0,0]},{"type":"LineString","coordinates":[[0,-1],[0,1]]}]});
        verify(junction, space.clone(), [0.0, 0.0], 0.25, "inside")?;
        let diagonal = json!({"type":"GeometryCollection","geometries":[{"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,0]]]},{"type":"Polygon","coordinates":[[[0,0],[1,1],[2,2],[0,2],[0,0]]]}]});
        verify(diagonal, space.clone(), [1.0, 1.0], 0.25, "inside")?;
        let duplicate = json!({"type":"GeometryCollection","geometries":[square(-2.0,-1.0,0.0,1.0),square(-2.0,-1.0,0.0,1.0)]});
        verify(duplicate, space.clone(), [0.0, 0.0], 0.25, "uncertain")?;
        let corners = json!({"type":"GeometryCollection","geometries":[square(-1.0,-1.0,0.0,0.0),square(0.0,0.0,1.0,1.0)]});
        verify(corners, space, [0.0, 0.0], 0.25, "uncertain")?;
        let seam = json!({"type":"GeometryCollection","geometries":[square(179.0,-1.0,180.0,1.0),square(-180.0,-1.0,-179.0,1.0)]});
        verify(
            seam,
            GeometrySpace::wgs84_xy(),
            [180.0, 0.0],
            100.0,
            "inside",
        )?;
        let north = json!({"type":"GeometryCollection","geometries":[square(-180.0,89.0,-90.0,90.0),square(-90.0,89.0,0.0,90.0),square(0.0,89.0,90.0,90.0),square(90.0,89.0,180.0,90.0)]});
        verify(
            north,
            GeometrySpace::wgs84_xy(),
            [0.0, 90.0],
            100.0,
            "inside",
        )?;
        let partial = json!({"type":"GeometryCollection","geometries":[square(-180.0,89.0,-90.0,90.0),square(-90.0,89.0,0.0,90.0),square(0.0,89.0,90.0,90.0)]});
        verify(
            partial,
            GeometrySpace::wgs84_xy(),
            [0.0, 90.0],
            100.0,
            "uncertain",
        )?;
        Ok(())
    }
    /// One shape written on either side of the antimeridian and one that is
    /// cut there have the same classifications.
    #[test]
    fn a_cut_along_the_antimeridian_is_no_boundary() -> Result<(), GeometryRefusal> {
        let split = json!({"type":"MultiPolygon","coordinates":[square(179.0,-1.0,180.0,1.0)["coordinates"],square(-180.0,-1.0,-179.0,1.0)["coordinates"]]});
        let whole = square(-1.0, -1.0, 1.0, 1.0);
        let cap = json!({"type":"Polygon","coordinates":[[[-180,60],[-90,60],[0,60],[90,60],[180,60],[180,90],[-180,90],[-180,60]]]});
        let half = square(179.0, -1.0, 180.0, 1.0);
        for (at, turned) in [([180.0, 0.0], [0.0, 0.0]), ([-179.99, 0.5], [0.01, 0.5]), ([179.0, 0.0], [-1.0, 0.0]), ([180.0, 1.0], [0.0, 1.0]), ([178.0, 0.0], [-2.0, 0.0])] {
            let expected = match turned[0] {
                -1.0 => "uncertain",
                -2.0 => "outside",
                _ if turned[1] == 1.0 => "uncertain",
                _ => "inside",
            };
            verify(split.clone(), GeometrySpace::wgs84_xy(), at, 100.0, expected)?;
            verify(whole.clone(), GeometrySpace::wgs84_xy(), turned, 100.0, expected)?;
        }
        verify(cap.clone(), GeometrySpace::wgs84_xy(), [180.0, 80.0], 100.0, "inside")?;
        verify(cap, GeometrySpace::wgs84_xy(), [77.0, 90.0], 100.0, "inside")?;
        // Without its other half the antimeridian bounds it.
        verify(half, GeometrySpace::wgs84_xy(), [180.0, 0.0], 100.0, "uncertain")
    }
    #[test]
    fn prepared_classification_never_implicitly_projects_height() -> Result<(), GeometryRefusal> {
        let geometry = crate::admit_value(
            &crate::Gv::from(&json!({"type":"Point","coordinates":[0,0,1]})),
            &GeometryDeclaration {
                space: GeometrySpace::wgs84_xyz(),
                size: Size::Standard,
            },
        )?;
        let prepared = super::super::prepared::PreparedGeometry::new(
            geometry.clone(),
            crate::predicates::prepared::Preparation::Topology,
            &mut GeometryWork::default(),
        )?;
        for accuracy in [None, Some(0.0), Some(1.0)] {
            assert!(super::super::classify(
                [0.0, 0.0],
                accuracy,
                &geometry,
                &mut GeometryWork::default()
            )
            .is_err());
            assert!(prepared
                .classify([0.0, 0.0], accuracy, &mut GeometryWork::default())
                .is_err());
        }
        Ok(())
    }
}
