//! Derived track simplification measured against the native drawn segment, a
//! great elliptic arc. Candidate lower and upper bounds avoid refining points
//! that cannot win a split; every refinement uses the shared arc distance.
use serde::{
    Deserialize,
    Serialize,
};

use super::{simplify_step as span, trajectory_step::{retained_runs, significant_count}};
use crate::{
    admission_step,
    arcs,
    predicates::{
        distance_slack,
        point_distance,
        segment_distance::{
            arc_position,
            lower_bound,
        },
    },
    GeometryRefusal,
    GeometrySpace,
    GeometryWork,
    Pos,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod simplify_w41_step;
use simplify_w41_step::Turn;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Simplification {
    pub tolerance_m: f64,
    pub kept: Vec<Vec<u32>>,
}

fn distance(point: Pos, a: Pos, b: Pos, work: &mut GeometryWork) -> Result<f64, GeometryRefusal> {
    work.scoped(|work| {
        crate::predicates::segments_distance(
            &GeometrySpace::wgs84_xy(),
            [point, point],
            [a, b],
            work,
        )
    })
}

/// Each point with the most that it can lie from the arc from `a` to `b`, and the least that the farthest one does. A point's
/// auxiliary-sphere foot gives the first, and b times its auxiliary angle the second.
fn bounds(
    points: &[Pos],
    a: Pos,
    b: Pos,
    work: &mut GeometryWork,
) -> Result<(Vec<(Pos, f64)>, f64), GeometryRefusal> {
    let (av, bv) = (arcs::direction(a), arcs::direction(b));
    let arc = arcs::angle(av, bv);
    let mut near = Vec::with_capacity(points.len());
    let mut floor = f64::NEG_INFINITY;
    for point in points {
        work.charge(4)?;
        let (angle, along) = arcs::nearest_on_arc(arcs::direction(*point), av, bv);
        let upper = point_distance(*point, arc_position(a, b, along));
        floor = floor.max(lower_bound(angle, arc));
        near.push((*point, upper));
    }
    Ok((near, floor))
}

/// The farthest of the `points` between `a`, which stands at `first`, and `b`: where it stands, and how far it lies.
fn farthest(
    points: &[Pos],
    first: usize,
    a: Pos,
    b: Pos,
    work: &mut GeometryWork,
) -> Result<(usize, f64), GeometryRefusal> {
    work.allocate(span::candidate_bytes(points.len()))?;
    let (near, floor) = bounds(points, a, b, work)?;
    let (mut index, mut best) = (span::interior_start(first), -1.0);
    for (i, (point, upper)) in near.into_iter().enumerate() {
        if upper + distance_slack(upper) < floor {
            continue;
        }
        let candidate = distance(point, a, b, work)?;
        if candidate > best {
            best = candidate;
            index = span::source_index(first, i);
        }
    }
    Ok((index, best))
}

#[allow(clippy::indexing_slicing, reason = "A span on the stack runs between two positions of `points`, and `values` is as long.")]
fn significance(
    points: &[Pos],
    tolerance: f64,
    work: &mut GeometryWork,
) -> Result<Vec<f64>, GeometryRefusal> {
    work.allocate(span::run_bytes(points.len()))?;
    let mut values = vec![f64::INFINITY; points.len()];
    let Some(end) = span::initial_end(points.len()) else {
        return Ok(values);
    };
    let mut stack = vec![(0, end, f64::INFINITY)];
    while let Some((first, last, cap)) = stack.pop() {
        work.charge(1)?;
        if !span::has_interior(first, last) {
            continue;
        }
        let interior = &points[span::interior_start(first)..last];
        let (index, best) = work.scoped(|work| farthest(interior, first, points[first], points[last], work))?;
        let bounded = best.min(cap);
        match simplify_w41_step::turn(bounded <= tolerance, first, index, last) {
            Turn::Level { from, to } => {
                work.charge(span::interior_count(first, last))?;
                values[from..to].fill(bounded);
            }
            Turn::Split { at } => {
                values[at] = bounded;
                let (left, right) = span::children(first, at, last, bounded);
                stack.push(left);
                stack.push(right);
            }
        }
    }
    Ok(values)
}

pub fn simplify(
    runs: &[Vec<Pos>],
    tolerance_m: f64,
    max_points: usize,
    work: &mut GeometryWork,
) -> Result<Simplification, GeometryRefusal> {
    let (count, required) = admission_step::trajectory_totals(runs);
    if !admission_step::trajectory_allowance(count, runs.len(), max_points, tolerance_m.to_bits()) {
        return Err(crate::invalid(
            "Invalid trajectory simplification allowance or tolerance",
        ));
    }
    for point in runs.iter().flatten() {
        super::validate_position(*point)?;
    }
    work.charge(count)?;
    work.allocate(admission_step::trajectory_workspace(count, runs.len()))?;
    let slots = admission_step::interior_slots(required, max_points)
        .ok_or_else(|| crate::invalid("Trajectory run endpoints exceed max_points"))?;
    let values = runs
        .iter()
        .map(|run| significance(run, tolerance_m, work))
        .collect::<Result<Vec<_>, _>>()?;
    let mut interior = values
        .iter()
        .flatten()
        .copied()
        .filter(|v| v.is_finite())
        .collect::<Vec<_>>();
    work.charge(span::sort_work(interior.len(), span::sort_base(interior.len()).ilog2()))?;
    interior.sort_by(|a, b| b.total_cmp(a));
    let above = significant_count(&interior, tolerance_m);
    let tolerance_m = match admission_step::tolerance_rank(above, slots) {
        Some(rank) => *interior.get(rank).ok_or_else(|| {
            crate::invalid("Invalid trajectory simplification allowance or tolerance")
        })?,
        None => tolerance_m,
    };
    let kept = retained_runs(&values, tolerance_m);
    Ok(Simplification { tolerance_m, kept })
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::trajectory_step::retained_indices;

    #[test]
    fn a_nearly_antipodal_span_keeps_its_farthest_fix() -> Result<(), GeometryRefusal> {
        let work = &mut GeometryWork::default();
        let (a, b) = ([0.0, 10.0], [179.999_999_999_999_9, -10.0]);
        let interior = [arc_position(a, b, 0.25), [90.0, 1.0], arc_position(a, b, 0.75)];
        let (near, floor) = bounds(&interior, a, b, work)?;
        assert!(near.iter().any(|(_, upper)| *upper >= floor));
        let (index, metres) = farthest(&interior, 0, a, b, work)?;
        assert_eq!(index, 2);
        assert!(metres > 100_000.0);
        Ok(())
    }

    #[test]
    fn selection_uses_local_indices_and_one_cutoff_for_every_run() {
        let scores = [
            vec![f64::INFINITY, 2.0, 7.0, f64::INFINITY],
            vec![],
            vec![f64::INFINITY],
            vec![f64::INFINITY, 3.0, 2.0, 2.0, f64::INFINITY],
        ];
        assert_eq!(retained_runs(&scores, 2.0), vec![vec![0, 2, 3], vec![], vec![0], vec![0, 1, 4]]);
        assert_eq!(retained_runs(&scores, 7.0), vec![vec![0, 3], vec![], vec![0], vec![0, 4]]);
    }

    #[test]
    fn a_split_excludes_only_its_winner_and_keeps_source_offsets() {
        assert_eq!(span::initial_end(2), None);
        assert_eq!(span::initial_end(3), Some(2));
        assert!(!span::has_interior(5, 6));
        assert_eq!(span::interior_start(5), 6);
        let count = span::interior_count(5, 11);
        assert_eq!(count, 5);
        for offset in 0..count {
            let winner = span::source_index(5, offset);
            assert_eq!(winner, 6 + offset);
            assert_eq!(span::children(5, winner, 11, 42), ((5, winner, 42), (winner, 11, 42)));
        }
        assert_eq!(span::candidate_bytes(count), 320);
        assert_eq!(span::run_bytes(usize::MAX), usize::MAX);
        assert_eq!(span::candidate_bytes(usize::MAX), usize::MAX);
        for count in [0, 1, 2, 3, 4, 7, 8, usize::MAX] {
            assert_eq!(span::sort_work(count, span::sort_base(count).ilog2()),
                count.saturating_mul(count.max(2).ilog2() as usize + 1));
        }
    }

    #[test]
    fn a_tied_cutoff_drops_both_equal_scores_without_moving_endpoints() -> anyhow::Result<()> {
        let run = vec![[0.0, 0.0], [1.0, 1.0], [2.0, 0.0]];
        let result = simplify(&[run.clone(), run], 1.0, 5, &mut GeometryWork::default())?;
        assert!(result.tolerance_m > 1.0);
        assert_eq!(result.kept, vec![vec![0, 2], vec![0, 2]]);
        let scores = [f64::INFINITY, -0.0, 0.0, f64::from_bits(1), f64::NAN, f64::INFINITY];
        assert_eq!(significant_count(&scores, -0.0), 3);
        assert_eq!(retained_indices(&scores, -0.0), vec![0, 3, 5]);
        Ok(())
    }

    #[test]
    fn empty_runs_reserve_space_and_retain_the_exact_admitted_tolerance() -> anyhow::Result<()> {
        let runs = vec![vec![], vec![]];
        let upper = 100_000.0_f64;
        for metres in [-0.0, 0.0, f64::from_bits(1), upper] {
            let result = simplify(&runs, metres, 2, &mut GeometryWork::with_limits(0, 128))?;
            assert_eq!(result.tolerance_m.to_bits(), metres.to_bits());
            assert_eq!(result.kept, vec![Vec::<u32>::new(), Vec::new()]);
        }
        for metres in [-f64::from_bits(1), f64::from_bits(upper.to_bits() + 1), f64::INFINITY, f64::NAN] {
            assert!(simplify(&runs, metres, 2, &mut GeometryWork::default()).is_err());
        }
        assert!(simplify(&runs, upper, 2, &mut GeometryWork::with_limits(0, 127)).is_err());
        assert_eq!(admission_step::trajectory_workspace(usize::MAX, 1), usize::MAX);
        Ok(())
    }

    #[test]
    fn a_singleton_reserves_one_slot_and_an_exact_fit_keeps_the_tolerance() -> anyhow::Result<()> {
        let runs = vec![vec![], vec![[0.0, 0.0]], vec![[0.0, 0.0], [1.0, 1.0], [2.0, 0.0]]];
        assert_eq!(admission_step::trajectory_totals(&runs), (4, 3));
        let oversized = [vec![[0.0, 0.0]; 5_000], vec![[0.0, 0.0]; 5_001]];
        assert_eq!(admission_step::trajectory_totals(&oversized), (10_001, 4));
        assert!(simplify(&oversized, 1.0, 10_000, &mut GeometryWork::default()).is_err());
        let exact = simplify(&runs, 1.0, 4, &mut GeometryWork::default())?;
        assert_eq!(exact.kept, vec![vec![], vec![0], vec![0, 1, 2]]);
        assert_eq!(exact.tolerance_m, 1.0);
        let reduced = simplify(&runs, 1.0, 3, &mut GeometryWork::default())?;
        assert_eq!(reduced.kept, vec![vec![], vec![0], vec![0, 2]]);
        assert!(simplify(&runs, 1.0, 2, &mut GeometryWork::default()).is_err());
        Ok(())
    }

    #[test]
    fn simplification_preserves_source_indices_and_refuses_without_a_proof() -> anyhow::Result<()> {
        let runs = vec![
            vec![[179.0, 0.0], [-179.5, 0.0], [-178.0, 0.0]],
            vec![[0.0, 0.0], [1.0, 1.0], [2.0, 0.0]],
        ];
        let result = simplify(&runs, 1.0, 10, &mut GeometryWork::default())?;
        assert_eq!(result.kept, vec![vec![0, 2], vec![0, 1, 2]]);
        let reduced = simplify(&runs, 1.0, 4, &mut GeometryWork::default())?;
        assert_eq!(reduced.kept, vec![vec![0, 2], vec![0, 2]]);
        assert!(reduced.tolerance_m > 1.0);
        assert!(simplify(&runs, 1.0, 3, &mut GeometryWork::default()).is_err());
        assert!(simplify(&runs, 1.0, 10, &mut GeometryWork::with_limits(0, 1 << 20)).is_err());
        Ok(())
    }
}
