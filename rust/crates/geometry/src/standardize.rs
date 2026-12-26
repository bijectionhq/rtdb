//! Representation normalization preserves coordinates, dimensions and members.
//! It does not repair topology, snap coordinates or dissolve overlapping sets.
//! A WGS84 ring's orientation fixes its interior, so only Cartesian rings are
//! reoriented: shells counterclockwise, holes clockwise.
#[path = "standardize_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod standardize_step;
use standardize_step as step;

use std::cmp::Ordering;

use num_traits::Zero;

use crate::{
    Coords,
    Geometry,
    GeometryRefusal,
    GeometryWork,
    Kind,
    Pos,
};

type Vertex = [f64; 3];
type Heights = Option<std::vec::IntoIter<f64>>;

fn compare(a: &Vertex, b: &Vertex) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(a, b)| a.total_cmp(b))
        .find(|order| *order != Ordering::Equal)
        .unwrap_or(Ordering::Equal)
}

fn sequence(a: &[Vertex], b: &[Vertex]) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(a, b)| compare(a, b))
        .find(|order| *order != Ordering::Equal)
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

fn polygon_order(a: &[Vec<Vertex>], b: &[Vec<Vertex>]) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(a, b)| sequence(a, b))
        .find(|order| *order != Ordering::Equal)
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

fn take(points: Vec<Pos>, heights: &mut Heights) -> Vec<Vertex> {
    points
        .into_iter()
        .map(|point| vertex(point, heights))
        .collect()
}

#[allow(clippy::expect_used, reason = "A geometry holds one height for each of its positions.")]
fn vertex(point: Pos, heights: &mut Heights) -> Vertex {
    [
        point[0],
        point[1],
        heights
            .as_mut()
            .map_or(0.0, |heights| heights.next().expect("admitted height")),
    ]
}

fn restore(points: Vec<Vertex>, heights: &mut Option<Vec<f64>>) -> Vec<Pos> {
    points
        .into_iter()
        .map(|point| position(point, heights))
        .collect()
}

fn position(point: Vertex, heights: &mut Option<Vec<f64>>) -> Pos {
    if let Some(heights) = heights {
        heights.push(point[2]);
    }
    [point[0], point[1]]
}

fn line(points: &mut [Vertex]) {
    let order = points
        .iter()
        .zip(points.iter().rev())
        .map(|(a, b)| compare(a, b))
        .find(|order| *order != Ordering::Equal);
    // Retain the established convention: the larger endpoint comes first.
    if step::reverse_line(order.map(|ordering| ordering as i8)) {
        points.reverse();
    }
}

fn polygon(
    rings: &mut [Vec<Vertex>],
    planar: bool,
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    for (index, ring) in rings.iter_mut().enumerate() {
        if step::orient(planar, ring.len()) {
            let xy: Vec<Pos> = ring.iter().map(|point| [point[0], point[1]]).collect();
            let counterclockwise = work.scoped(|work| {
                Ok::<_, GeometryRefusal>(
                    crate::topology::twice_ring_area(&xy, work)? > crate::exact::Rational::zero(),
                )
            })?;
            if step::reverse_ring(index, counterclockwise) {
                ring.reverse();
            }
        }
        if ring.is_empty() { continue; }
        ring.pop();
        let Some((first, &start)) = ring
            .iter()
            .enumerate()
            .min_by(|(_, a), (_, b)| compare(a, b))
        else {
            return Err(crate::invalid("ring bound or unclosed ring"));
        };
        ring.rotate_left(first);
        ring.push(start);
    }
    if let Some((_, holes)) = rings.split_first_mut() {
        holes.sort_by(|a, b| sequence(a, b));
    }
    Ok(())
}

fn slots(value: &Geometry) -> usize {
    match &value.coords {
        Coords::Empty => 1,
        Coords::Point(_) => 1,
        Coords::MultiPoint(points) => points.len(),
        Coords::Points(points) => points.len(),
        Coords::Lines(lines) => lines.len() + lines.iter().map(Vec::len).sum::<usize>(),
        Coords::Polygons(polygons) => {
            polygons.len()
                + polygons
                    .iter()
                    .map(|rings| rings.len() + rings.iter().map(Vec::len).sum::<usize>())
                    .sum::<usize>()
        },
        Coords::Collection(members) => members.len() + members.iter().map(slots).sum::<usize>(),
    }
}

fn reserve(value: &Geometry, work: &mut GeometryWork) -> Result<usize, GeometryRefusal> {
    let count = value.position_count();
    let slots = slots(value);
    let factor = step::scan_factor(step::log_input(slots).ilog2() as usize);
    let components = value.component_count();
    work.charge(step::scan_steps(slots, factor, components))?;
    work.allocate(step::workspace_bytes(value.retained_bytes(), count, components))?;
    Ok(count)
}

pub(crate) fn standardize(
    mut value: Geometry,
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    work.scoped(|work| {
        let count = reserve(&value, work)?;
        let planar = !value.space.frame.is_geographic();
        let mut input = value.heights.take().map(Vec::into_iter);
        let mut output = input.as_ref().map(|_| Vec::with_capacity(count));
        value.coords = normalize(value.coords, value.kind, planar, &mut input, &mut output, work)?;
        value.heights = output;
        Ok(value)
    })
}

type Output = Option<Vec<f64>>;

fn normalize(
    coords: Coords, kind: Kind, planar: bool, input: &mut Heights, output: &mut Output, work: &mut GeometryWork,
) -> Result<Coords, GeometryRefusal> {
    Ok(match coords {
        Coords::Empty => Coords::Empty,
        Coords::Point(point) => Coords::Point(position(vertex(point, input), output)),
        Coords::MultiPoint(points) => multipoint(points, input, output),
        Coords::Points(points) => {
            let mut points = take(points, input);
            line(&mut points);
            Coords::Points(restore(points, output))
        }
        Coords::Lines(lines) => normalize_lines(lines, kind, planar, input, output, work)?,
        Coords::Polygons(polygons) => normalize_polygons(polygons, planar, input, output, work)?,
        Coords::Collection(members) => Coords::Collection(
            members.into_iter().map(|member| standardize(member, work)).collect::<Result<_, _>>()?,
        ),
    })
}

fn multipoint(points: Vec<Option<Pos>>, input: &mut Heights, output: &mut Output) -> Coords {
    let mut points: Vec<_> = points.into_iter().map(|point| point.map(|p| vertex(p, input))).collect();
    points.sort_by(|a, b| match (a, b) {
        (Some(a), Some(b)) => compare(a, b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
    });
    Coords::MultiPoint(points.into_iter().map(|point| point.map(|p| position(p, output))).collect())
}

fn normalize_lines(
    lines: Vec<Vec<Pos>>, kind: Kind, planar: bool, input: &mut Heights, output: &mut Output, work: &mut GeometryWork,
) -> Result<Coords, GeometryRefusal> {
    let mut lines: Vec<_> = lines.into_iter().map(|points| take(points, input)).collect();
    if kind == Kind::Polygon {
        polygon(&mut lines, planar, work)?;
    } else {
        lines.iter_mut().for_each(|points| line(points));
        lines.sort_by(|a, b| sequence(a, b));
    }
    Ok(Coords::Lines(lines.into_iter().map(|points| restore(points, output)).collect()))
}

fn normalize_polygons(
    polygons: Vec<Vec<Vec<Pos>>>, planar: bool, input: &mut Heights, output: &mut Output, work: &mut GeometryWork,
) -> Result<Coords, GeometryRefusal> {
    let mut polygons: Vec<Vec<_>> = polygons.into_iter()
        .map(|rings| rings.into_iter().map(|points| take(points, input)).collect())
        .collect();
    for rings in &mut polygons {
        polygon(rings, planar, work)?;
    }
    polygons.sort_by(|a, b| polygon_order(a, b));
    Ok(Coords::Polygons(polygons.into_iter()
        .map(|rings| rings.into_iter().map(|points| restore(points, output)).collect())
        .collect()))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::{
        GeometryDeclaration,
        GeometrySpace,
        Gv,
        Size,
    };

    #[test]
    fn normalization_charges_all_slots_but_only_occupied_positions() -> anyhow::Result<()> {
        let value = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![None, Some([1.0, 0.0]), None, Some([2.0, 0.0])]),
            GeometrySpace::wgs84_xy(),
        );
        let steps = 4 * (2 + 3) + 1;
        let bytes = value.retained_bytes() * 8 + 2 * 32 + 256;
        let mut exact = GeometryWork::with_limits(steps, bytes);
        assert_eq!(reserve(&value, &mut exact)?, 2);
        assert_eq!(exact.usage().steps, steps);
        assert_eq!(exact.usage().peak_allocated_bytes, bytes);
        let mut short = GeometryWork::with_limits(steps - 1, bytes);
        assert!(reserve(&value, &mut short).is_err());
        assert_eq!(short.usage().peak_allocated_bytes, 0);
        assert!(reserve(&value, &mut GeometryWork::with_limits(steps, bytes - 1)).is_err());
        assert_eq!(step::scan_steps(usize::MAX, 2, 1), usize::MAX);
        assert_eq!(step::workspace_bytes(usize::MAX / 8, 1, 0), usize::MAX);
        assert_eq!(step::workspace_bytes(0, 0, usize::MAX), usize::MAX);
        Ok(())
    }

    #[test]
    fn empty_members_still_consume_sorting_work() {
        let value = Geometry::new(
            Kind::MultiPoint,
            Coords::MultiPoint(vec![None; 128]),
            GeometrySpace::wgs84_xy(),
        );
        assert!(standardize(value, &mut GeometryWork::with_limits(128, 1 << 20)).is_err());
    }

    #[test]
    fn exact_standardization_preserves_empty_members_and_height_order() -> anyhow::Result<()> {
        let declaration = GeometryDeclaration {
            space: GeometrySpace::wgs84_xyz(),
            size: Size::Large,
        };
        let input = json!({"type":"GeometryCollection","geometries":[
            {"type":"MultiLineString","coordinates":[[],[[0,0,1],[1,1,2]],[[0,0,3],[1,1,4]]]},
            {"type":"MultiPoint","coordinates":[[1,2,8],[],[1,2,7]]},
            {"type":"Polygon","coordinates":[[[0,0,3],[0,1e-12,2],[1e-12,0,1],[0,0,3]]]}
        ]});
        let value = crate::admit_value_with_work(
            &Gv::from(&input),
            &declaration,
            &mut GeometryWork::default(),
        )?;
        let once = standardize(value, &mut GeometryWork::default())?;
        let expected = json!({"type":"GeometryCollection","geometries":[
            {"type":"MultiLineString","coordinates":[[],[[1,1,2],[0,0,1]],[[1,1,4],[0,0,3]]]},
            {"type":"MultiPoint","coordinates":[[],[1,2,7],[1,2,8]]},
            {"type":"Polygon","coordinates":[[[0,0,3],[0,1e-12,2],[1e-12,0,1],[0,0,3]]]}
        ]});
        // A WGS84 ring's orientation is its interior: this clockwise ring is
        // everything but the tiny triangle, so it is not reversed.
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&once.js_json())?,
            expected
        );
        assert_eq!(
            standardize(once.clone(), &mut GeometryWork::default())?,
            once
        );
        Ok(())
    }
}
