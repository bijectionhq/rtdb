//! Exact binary64 affine operands, rounded once per output ordinate. The
//! resulting value is admitted again in its unchanged coordinate space.
#[path = "affine_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod affine_step;
use affine_step as step;

use num_traits::ToPrimitive;

use crate::{
    exact::{
        arithmetic,
        binary64,
        bytes,
        Rational,
    },
    operations::Finite,
    Coords,
    Geometry,
    GeometryDeclaration,
    GeometryRefusal,
    GeometryWork,
    Gv,
    Pos,
    Size,
};

/// Hands each position to `position`, in the order of the heights.
fn each_position(
    coords: &mut Coords,
    mut position: impl FnMut(&mut Pos) -> Result<(), GeometryRefusal>,
) -> Result<(), GeometryRefusal> {
    match coords {
        Coords::Empty => Ok(()),
        Coords::Point(point) => position(point),
        Coords::MultiPoint(points) => points.iter_mut().flatten().try_for_each(position),
        Coords::Points(points) => points.iter_mut().try_for_each(position),
        Coords::Lines(lines) => lines.iter_mut().flatten().try_for_each(position),
        Coords::Polygons(polygons) => polygons.iter_mut().flatten().flatten().try_for_each(position),
        Coords::Collection(_) => Err(crate::invalid("A collection holds no position of its own")),
    }
}

/// One row of the matrix applied to a position, rounded once.
fn ordinate(
    row: &[Rational; 4],
    input: &[Rational; 3],
    work: &mut GeometryWork,
) -> Result<f64, GeometryRefusal> {
    work.allocate(bytes(&row[3]))?;
    let mut sum = row[3].clone();
    for (coefficient, coordinate) in row[..3].iter().zip(input) {
        sum = arithmetic(work, &[&sum, coefficient, coordinate], || {
            &sum + coefficient * coordinate
        })?;
        work.allocate(bytes(&sum))?;
    }
    let rounded = arithmetic(work, &[&sum], || sum.to_f64())?;
    step::stored(rounded.map(|value| (value, value.is_finite(), value == 0.0)), 0.0)
        .ok_or_else(|| crate::invalid("Affine coordinate exceeds finite binary64"))
}

fn transformed(
    position: [f64; 3],
    matrix: &[[Rational; 4]; 3],
    work: &mut GeometryWork,
) -> Result<[f64; 3], GeometryRefusal> {
    work.scoped(|work| {
        let input = binary64(position, work)?;
        let mut output = [0.0; 3];
        for (axis, row) in output.iter_mut().zip(matrix) {
            *axis = ordinate(row, &input, work)?;
        }
        Ok(output)
    })
}

fn map(
    value: &mut Geometry,
    matrix: &[[Rational; 4]; 3],
    work: &mut GeometryWork,
) -> Result<(), GeometryRefusal> {
    if let Coords::Collection(members) = &mut value.coords {
        return members.iter_mut().try_for_each(|member| map(member, matrix, work));
    }
    let mut heights = value
        .heights
        .as_mut()
        .ok_or_else(|| crate::unsupported_space("Height operations require declared XYZ geometry"))?
        .iter_mut();
    each_position(&mut value.coords, |point| {
        let height = heights.next().ok_or_else(|| crate::invalid("A position has no height"))?;
        (*point, *height) = step::parted(transformed(step::joined(*point, *height), matrix, work)?);
        Ok(())
    })
}

pub(crate) fn apply(
    mut value: Geometry,
    matrix: &[[Finite; 4]; 3],
    work: &mut GeometryWork,
) -> Result<Geometry, GeometryRefusal> {
    work.scoped(|work| {
        let matrix = [
            binary64(matrix[0].map(Finite::get), work)?,
            binary64(matrix[1].map(Finite::get), work)?,
            binary64(matrix[2].map(Finite::get), work)?,
        ];
        map(&mut value, &matrix, work)?;
        work.charge(step::admission_steps(value.position_count(), value.component_count()))?;
        work.allocate(step::raw_bytes(value.retained_bytes()))?;
        let raw = Gv::from(&value);
        crate::admit_value_with_work(
            &raw,
            &GeometryDeclaration {
                space: value.space,
                size: Size::Large,
            },
            work,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        CoordinateFrame,
        Dimensions,
        GeometrySpace,
        Kind,
        LinearUnit,
        VerticalReference,
    };

    #[test]
    fn affine_rounds_after_cancellation_and_preserves_empty_xyz() -> anyhow::Result<()> {
        let space = GeometrySpace {
            segments: crate::SegmentModel::CoordinateLinear,
            frame: CoordinateFrame::Cartesian {
                name: "local".into(),
                unit: LinearUnit::metre(),
            },
            dimensions: Dimensions::Xyz {
                vertical: VerticalReference::CartesianAxis,
                unit: LinearUnit::metre(),
            },
            ..GeometrySpace::wgs84_xy()
        };
        let value = Geometry {
            kind: Kind::MultiPoint,
            coords: Coords::MultiPoint(vec![None, Some([1e16, 1.0])]),
            heights: Some(vec![-1e16]),
            space,
        };
        let matrix = [[1., 1., 1., 0.], [0., 1., 0., 0.], [0., 0., 1., 0.]]
            .map(|row| row.map(|value| Finite::try_from(value).unwrap()));
        let output = apply(value, &matrix, &mut GeometryWork::default())?;
        assert_eq!(
            output.coords,
            Coords::MultiPoint(vec![None, Some([1., 1.])])
        );
        assert_eq!(output.heights, Some(vec![-1e16]));
        Ok(())
    }
}
