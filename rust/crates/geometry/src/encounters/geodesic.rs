//! WGS84 geodesic separation of two points moving along their great elliptic
//! arcs at constant auxiliary-sphere angular speed. Critical points come from
//! the analytic derivative of the auxiliary-sphere dot product, with bounded
//! subdivision rather than a grid of sampled positions; separations between
//! them are ellipsoidal.
#[path = "geodesic_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod geodesic_step;
#[path = "geodesic_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod geodesic_w29_step;

use super::{Encounter, pieces::{append, instant, throughout}};
use geodesic_step::Crossing;
use crate::{
    float::{at_most, is_above},
    predicates::point_distance,
    trajectory::position_at,
    GeometryRefusal,
    GeometryWork,
    Pos,
};

pub const PROFILE: &str = "wgs84-linear-geodesic-v1";
/// Boundary isolation resolution between the exact overlap anchors.
/// This is numerical precision, independently of reported position accuracy.
pub const FRACTION_PRECISION: f64 = 2.2737367544323206e-13; // 2^-42
pub const DISTANCE_PRECISION: f64 = 64.0 * f64::EPSILON * crate::geodesy::SEMI_MAJOR_AXIS_METRES;
const CRITICAL_DEPTH: u32 = 50;

#[derive(Clone, Copy)]
struct Wave {
    frequency: f64,
    cosine: f64,
    sine: f64,
}

/// The auxiliary-sphere frame of a motion: unit start, unit tangent and the
/// angle swept, zero for a stationary point.
fn motion(path: [Pos; 2]) -> ([f64; 3], [f64; 3], f64) {
    crate::measure::arc_frame(path[0], path[1]).unwrap_or_else(|_| {
        (
            crate::arcs::unit(crate::arcs::direction(path[0])),
            [0.0; 3],
            0.0,
        )
    })
}

/// u₁·u₂ for u = a cos(ωt) + t sin(ωt): the products expand into waves at
/// ω₁ − ω₂ and ω₁ + ω₂. Its critical points are the separation's, and equal
/// frequencies combine, including exact cancellation for shared motion.
///
/// Near each other the paths have a product near one, whose rounding hides
/// what a separation of half a metre changes in it. So what varies is taken
/// from the differences p = a₁ − a₂ and v = t₁ − t₂, which round in
/// proportion to themselves: with a ⊥ t, t₁·a₂ − a₁·t₂ = −p·(t₁ + t₂),
/// t₁·a₂ + a₁·t₂ = −p·v, and 2(a₁·a₂ − t₁·t₂) = v² − p² where both move.
fn derivative_waves(left: [Pos; 2], right: [Pos; 2]) -> Vec<Wave> {
    let (a1, t1, w1) = motion(left);
    let (a2, t2, w2) = motion(right);
    let dot = |x: [f64; 3], y: [f64; 3]| x[0] * y[0] + x[1] * y[1] + x[2] * y[2];
    let part = |x: [f64; 3], y: [f64; 3]| [x[0] - y[0], x[1] - y[1], x[2] - y[2]];
    let (p, v) = (part(a1, a2), part(t1, t2));
    let both = [t1[0] + t2[0], t1[1] + t2[1], t1[2] + t2[2]];
    let (aa, tt) = (dot(a1, a2), dot(t1, t2));
    let fast = if w1 > 0.0 && w2 > 0.0 { 0.25 * (dot(v, v) - dot(p, p)) } else { 0.5 * (aa - tt) };
    let mut waves: Vec<Wave> = Vec::new();
    for (frequency, cosine, sine) in [
        (w1 - w2, 0.5 * (aa + tt), -0.5 * dot(p, both)),
        (w1 + w2, fast, -0.5 * dot(p, v)),
    ] {
        combine(&mut waves, frequency, cosine, sine);
    }
    // Unit vectors round, so a separation that stays the same leaves residues
    // near ε times the differences rather than exact zeros. A wave this small
    // moves the separation by under DISTANCE_PRECISION.
    let apart = dot(p, p).sqrt() + dot(v, v).sqrt();
    waves.retain(|wave| libm::hypot(wave.cosine, wave.sine) > 8.0 * f64::EPSILON * apart);
    waves
}

/// Adds a term to the wave of its frequency. A term that does not vary is none.
fn combine(waves: &mut Vec<Wave>, frequency: f64, cosine: f64, sine: f64) {
    if geodesic_w29_step::is_same(frequency, 0.0) {
        return;
    }
    let sine = sine * frequency.signum();
    let frequency = frequency.abs();
    if let Some(wave) = waves.iter_mut().find(|wave| geodesic_w29_step::is_same(wave.frequency, frequency)) {
        wave.cosine += cosine;
        wave.sine += sine;
    } else {
        waves.push(Wave {
            frequency,
            cosine,
            sine,
        });
    }
}

/// The derivative of the separation at `fraction`: the sum of the terms, and that of their sizes.
fn slope(waves: &[Wave], fraction: f64) -> (f64, f64) {
    let (mut derivative, mut size) = (0.0_f64, 0.0_f64);
    for wave in waves {
        let phase = wave.frequency * fraction;
        let (rising, falling) = (wave.sine * libm::cos(phase), wave.cosine * libm::sin(phase));
        derivative += wave.frequency * (rising - falling);
        size += wave.frequency * (rising.abs() + falling.abs());
    }
    (derivative, size)
}

/// Notes that the interval holds a critical point, together with one just before it.
fn note_root(roots: &mut Vec<(f64, f64)>, from: f64, to: f64, work: &mut GeometryWork) -> Result<(), GeometryRefusal> {
    if let Some(previous) = roots
        .last_mut()
        .filter(|previous| geodesic_w29_step::joins_root(previous.0, to, FRACTION_PRECISION))
    {
        previous.1 = to;
    } else {
        work.allocate(256)?;
        roots.push((from, to));
    }
    Ok(())
}

fn critical_points(waves: &[Wave], work: &mut GeometryWork) -> Result<Vec<f64>, GeometryRefusal> {
    let second_bound: f64 = waves
        .iter()
        .map(|wave| libm::hypot(wave.cosine, wave.sine) * crate::square(wave.frequency))
        .sum();
    if geodesic_w29_step::is_same(second_bound, 0.0) {
        return Ok(Vec::new());
    }
    work.allocate(4096)?;
    let mut pending = vec![(0.0, 1.0, 0)];
    let mut roots: Vec<(f64, f64)> = Vec::new();
    while let Some((from, to, depth)) = pending.pop() {
        work.charge(geodesic_step::evaluation_steps(waves.len()))?;
        let middle = geodesic_w29_step::middle_of(from, to);
        let (derivative, size) = slope(waves, middle);
        // Mean-value bound of the derivative over the whole interval, and an
        // allowance for the rounding of these terms. An allowance for the
        // waves' whole amplitude would be far above the terms of a short path,
        // where thousands of neighbouring instants would pass for critical.
        let error = second_bound * (to - from) * 0.5 + size * 16.0 * f64::EPSILON;
        if is_above(derivative.abs(), error) {
            continue;
        }
        let shortest = geodesic_w29_step::is_shortest(from, middle, to);
        let Some(halves) = geodesic_step::split_depth(depth, CRITICAL_DEPTH, shortest) else {
            note_root(&mut roots, from, to, work)?;
            continue;
        };
        // LIFO visits intervals in ascending order; stack depth is at
        // most 51. Resource exhaustion propagates without a prefix.
        for upper in [true, false] {
            let (from, to) = geodesic_w29_step::half((from, to), middle, upper);
            pending.push((from, to, halves));
        }
    }
    Ok(roots
        .into_iter()
        .map(|(from, to)| geodesic_w29_step::middle_of(from, to))
        .collect())
}

fn distance(left: [Pos; 2], right: [Pos; 2], fraction: f64) -> f64 {
    point_distance(
        position_at(left[0], left[1], fraction),
        position_at(right[0], right[1], fraction),
    )
}

/// Instants where the two positions coincide: an end, or a critical point of
/// the separation at zero.
fn zero_contacts(
    left: [Pos; 2],
    right: [Pos; 2],
    waves: &[Wave],
    work: &mut GeometryWork,
) -> Result<Vec<f64>, GeometryRefusal> {
    let mut candidates = vec![0.0, 1.0];
    candidates.extend(critical_points(waves, work)?);
    Ok(candidates
        .into_iter()
        .filter(|at| at_most(distance(left, right, *at), DISTANCE_PRECISION))
        .collect())
}

pub(super) fn validate_radius(within_m: f64) -> Result<(), GeometryRefusal> {
    if !super::encounter_step::admits_radius(within_m.to_bits()) {
        return Err(crate::invalid(
            "Geodesic encounters require radius 0..100000000 metres",
        ));
    }
    Ok(())
}

/// All positions must already pass ground-profile admission.
pub fn intervals(
    left: [Pos; 2],
    right: [Pos; 2],
    within_m: f64,
    work: &mut GeometryWork,
) -> Result<Vec<Encounter>, GeometryRefusal> {
    validate_radius(within_m)?;
    work.charge(128)?;
    work.allocate(2048)?;
    if geodesic_step::stands_on_pole(
        left[0][1].to_bits(), left[1][1].to_bits(),
        right[0][1].to_bits(), right[1][1].to_bits(),
    ) {
        return Ok(vec![throughout(0.0)]);
    }
    let waves = derivative_waves(left, right);
    if waves.is_empty() {
        let value = distance(left, right, 0.0);
        let within = geodesic_w29_step::reaches(value, within_m, DISTANCE_PRECISION);
        return Ok(if within { vec![throughout(value)] } else { Vec::new() });
    }
    if geodesic_w29_step::is_same(within_m, 0.0) {
        return contacts(left, right, &waves, work);
    }
    within_radius(&Profile::of(left, right, within_m, &waves, work)?, work)
}

/// The encounters within a radius above zero, in ascending order and joined where they touch.
fn within_radius(profile: &Profile, work: &mut GeometryWork) -> Result<Vec<Encounter>, GeometryRefusal> {
    let mut pieces = profile.crossings(work)?;
    profile.lone_contacts(&mut pieces);
    work.charge(geodesic_step::sort_steps(
        pieces.len(),
        pieces.len().max(2).ilog2() as usize + 1,
    ))?;
    pieces.sort_by(|a, b| a.from.total_cmp(&b.from).then(a.to.total_cmp(&b.to)));
    let mut answer = Vec::new();
    for piece in pieces {
        append(&mut answer, piece);
    }
    Ok(answer)
}

/// The encounters within a radius of zero: single instants.
fn contacts(
    left: [Pos; 2],
    right: [Pos; 2],
    waves: &[Wave],
    work: &mut GeometryWork,
) -> Result<Vec<Encounter>, GeometryRefusal> {
    let mut contacts = zero_contacts(left, right, waves, work)?;
    contacts.sort_by(f64::total_cmp);
    contacts.dedup();
    Ok(contacts
        .into_iter()
        .map(|at| instant(at, distance(left, right, at)))
        .collect())
}

/// The separation at the ends and at each critical point between them, in ascending order. Between two neighbouring cuts it
/// only rises or only falls.
struct Profile {
    left: [Pos; 2],
    right: [Pos; 2],
    within_m: f64,
    cuts: Vec<f64>,
    distances: Vec<f64>,
    /// The cuts where the paths touch the radius from outside.
    tangent: Vec<bool>,
}

#[allow(clippy::indexing_slicing, reason = "`tangent` and `distances` are as long as `cuts`, which holds both ends.")]
impl Profile {
    fn of(
        left: [Pos; 2],
        right: [Pos; 2],
        within_m: f64,
        waves: &[Wave],
        work: &mut GeometryWork,
    ) -> Result<Self, GeometryRefusal> {
        let ends = [distance(left, right, 0.0), distance(left, right, 1.0)];
        let mut cuts = vec![0.0];
        cuts.extend(critical_points(waves, work)?.into_iter().filter(|at| {
            geodesic_step::keeps_cut(
                *at <= FRACTION_PRECISION,
                ends[0] == within_m,
                1.0 - *at <= FRACTION_PRECISION,
                ends[1] == within_m,
            )
        }));
        cuts.push(1.0);
        cuts.sort_by(f64::total_cmp);
        cuts.dedup();
        let distances = cuts
            .iter()
            .map(|at| distance(left, right, *at))
            .collect::<Vec<_>>();
        let mut profile = Self { left, right, within_m, cuts, distances, tangent: Vec::new() };
        profile.tangent = (0..profile.cuts.len()).map(|index| profile.is_tangent(index)).collect();
        Ok(profile)
    }

    /// How a neighbour of the cut at `index` stands to it. None past either end.
    fn neighbour(&self, index: usize, neighbour: Option<usize>) -> Option<(bool, bool)> {
        let beside = *self.distances.get(neighbour?)?;
        Some(geodesic_step::compare_neighbour(self.distances[index], beside, self.within_m))
    }

    fn before(&self, index: usize) -> Option<(bool, bool)> {
        self.neighbour(index, index.checked_sub(1))
    }

    fn after(&self, index: usize) -> Option<(bool, bool)> {
        self.neighbour(index, index.checked_add(1))
    }

    fn is_tangent(&self, index: usize) -> bool {
        let delta = self.distances[index] - self.within_m;
        let near = geodesic_step::contact_band(delta.to_bits(), DISTANCE_PRECISION.to_bits());
        geodesic_step::is_tangent(self.before(index), self.after(index), near)
    }

    fn is_inside(&self, index: usize) -> bool {
        geodesic_step::inside_cut(self.tangent[index], self.distances[index], self.within_m)
    }

    /// The part of each piece between two neighbouring cuts that lies within the radius.
    fn crossings(&self, work: &mut GeometryWork) -> Result<Vec<Encounter>, GeometryRefusal> {
        let mut pieces = Vec::new();
        for index in 0..self.cuts.len() - 1 {
            work.charge(8)?;
            let crossing = geodesic_step::crossing(
                self.is_inside(index),
                self.is_inside(index + 1),
                self.distances[index] == self.within_m,
                self.distances[index + 1] == self.within_m,
            );
            let (from, to) = (self.cuts[index], self.cuts[index + 1]);
            let Some((start, end)) = self.span(crossing, from, to, work)? else {
                continue;
            };
            let closest = geodesic_step::closest_cut(from, to, self.distances[index], self.distances[index + 1]);
            pieces.push(Encounter {
                from: start,
                to: end,
                closest,
                distance_m: distance(self.left, self.right, closest),
            });
        }
        Ok(pieces)
    }

    fn span(
        &self,
        crossing: Crossing,
        from: f64,
        to: f64,
        work: &mut GeometryWork,
    ) -> Result<Option<(f64, f64)>, GeometryRefusal> {
        Ok(match crossing {
            Crossing::Outside => None,
            Crossing::Whole => Some((from, to)),
            Crossing::AtStart => Some((from, from)),
            Crossing::AtEnd => Some((to, to)),
            Crossing::Leaves => Some((from, self.boundary(from, to, true, work)?)),
            Crossing::Enters => Some((self.boundary(from, to, false, work)?, to)),
        })
    }

    /// The instant between `from` and `to` at which the paths cross the radius.
    fn boundary(
        &self,
        from: f64,
        to: f64,
        starts_inside: bool,
        work: &mut GeometryWork,
    ) -> Result<f64, GeometryRefusal> {
        let (mut low, mut high) = (from, to);
        while geodesic_w29_step::is_unresolved(low, high, FRACTION_PRECISION) {
            work.charge(32)?;
            let middle = geodesic_w29_step::middle_of(low, high);
            let inside = at_most(distance(self.left, self.right, middle), self.within_m);
            let upper = geodesic_step::is_above_middle(inside, starts_inside);
            (low, high) = geodesic_w29_step::half((low, high), middle, upper);
        }
        Ok(geodesic_w29_step::middle_of(low, high))
    }

    /// Adds the cuts that are encounters of their own.
    fn lone_contacts(&self, pieces: &mut Vec<Encounter>) {
        for (index, at) in self.cuts.iter().copied().enumerate() {
            let value = self.distances[index];
            let just_outside = value >= self.within_m
                && geodesic_step::contact_band((value - self.within_m).to_bits(), DISTANCE_PRECISION.to_bits());
            if geodesic_step::is_lone_contact(self.tangent[index], just_outside, self.before(index), self.after(index)) {
                pieces.push(instant(at, value));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::predicates::distance_slack;

    #[test]
    fn encounter_radius_is_closed_at_both_zeros_and_one_hundred_million_metres() {
        let upper = 100_000_000.0_f64;
        for value in [0.0, -0.0, f64::from_bits(1), upper] {
            assert!(validate_radius(value).is_ok());
        }
        for value in [-f64::from_bits(1), f64::from_bits(upper.to_bits() + 1), f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            assert!(validate_radius(value).is_err());
        }
    }

    #[test]
    fn a_pole_requires_all_four_fixes_and_the_contact_band_is_closed_on_both_sides() {
        let north = 90.0_f64.to_bits();
        let south = (-90.0_f64).to_bits();
        for pole in [north, south] {
            assert!(geodesic_step::stands_on_pole(pole, pole, pole, pole));
            assert!(!geodesic_step::stands_on_pole(pole, pole, pole, pole - 1));
            assert!(!geodesic_step::stands_on_pole(pole - 1, pole - 1, pole - 1, pole - 1));
        }
        assert!(!geodesic_step::stands_on_pole(north, north, south, south));
        let bound = DISTANCE_PRECISION.to_bits();
        let outside = f64::from_bits(bound + 1);
        for gap in [0.0, -0.0, DISTANCE_PRECISION, -DISTANCE_PRECISION, outside, -outside, f64::NAN, f64::INFINITY] {
            assert_eq!(geodesic_step::contact_band(gap.to_bits(), bound), gap.abs() <= DISTANCE_PRECISION);
        }
    }

    #[test]
    fn a_tangent_is_a_lone_contact_and_equal_minima_keep_the_first_cut() {
        let tied = geodesic_step::compare_neighbour(1.0, 1.0, 1.0);
        assert_eq!(tied, (true, false));
        let next = Some(geodesic_step::compare_neighbour(1.0, 2.0, 1.0));
        let touches = geodesic_step::is_tangent(next, next, true);
        assert!(touches);
        assert!(!geodesic_step::inside_cut(touches, 1.0, 1.0));
        assert!(geodesic_step::inside_cut(false, 1.0, 1.0));
        assert!(geodesic_step::is_lone_contact(touches, false, next, next));
        assert_eq!(geodesic_step::closest_cut(0.25, 0.75, 1.0, 1.0), 0.25);
        assert_eq!(geodesic_step::closest_cut(0.25, 0.75, 2.0, 1.0), 0.75);
    }

    #[test]
    fn spherical_crossings_and_tangencies_keep_continuous_contacts() -> Result<(), GeometryRefusal>
    {
        let path = [[-1.0, 0.0], [1.0, 0.0]];
        let origin = [[0.0, 0.0]; 2];
        // The equator is a geodesic of length a per radian of longitude.
        let radius = crate::geodesy::SEMI_MAJOR_AXIS_METRES * 0.25_f64.to_radians();
        let selected = intervals(path, origin, radius, &mut GeometryWork::default())?;
        assert_eq!(selected.len(), 1);
        assert!((selected[0].from - 0.375).abs() <= FRACTION_PRECISION);
        assert!((selected[0].to - 0.625).abs() <= FRACTION_PRECISION);
        assert!((selected[0].closest - 0.5).abs() <= FRACTION_PRECISION);
        assert!(selected[0].distance_m < 1e-5);
        let target = [[0.0, 1.0]; 2];
        let radius = point_distance([0.0, 0.0], target[0]);
        let tangent = intervals(path, target, radius, &mut GeometryWork::default())?;
        assert_eq!(tangent.len(), 1);
        assert!((tangent[0].from - 0.5).abs() <= FRACTION_PRECISION);
        assert_eq!(tangent[0].from, tangent[0].to);
        let upper = intervals(
            [[-1.0, 0.0], [0.0, 0.0]],
            target,
            radius,
            &mut GeometryWork::default(),
        )?;
        assert_eq!(upper.len(), 1);
        assert_eq!(
            (upper[0].from, upper[0].to),
            (1.0, 1.0),
            "an endpoint contact must retain the exact excluded upper anchor"
        );
        let lower = intervals(
            [[0.0, 0.0], [1.0, 0.0]],
            target,
            radius,
            &mut GeometryWork::default(),
        )?;
        assert_eq!((lower[0].from, lower[0].to), (0.0, 0.0));
        Ok(())
    }

    #[test]
    fn spherical_zero_radius_keeps_seams_poles_and_shared_movement() -> Result<(), GeometryRefusal>
    {
        let seam = intervals(
            [[179.0, 0.0], [-179.0, 0.0]],
            [[180.0, 0.0]; 2],
            0.0,
            &mut GeometryWork::default(),
        )?;
        assert_eq!(seam.len(), 1);
        assert_eq!((seam[0].from, seam[0].to), (0.5, 0.5));
        let path = [[-30.0, -45.0], [130.0, 72.0]];
        let shared = intervals(path, path, 0.0, &mut GeometryWork::default())?;
        assert_eq!(shared.len(), 1);
        assert_eq!(
            (shared[0].from, shared[0].to, shared[0].distance_m),
            (0.0, 1.0, 0.0)
        );
        // A pole's longitude is not part of its position, so these paths
        // share their arc.
        let poles = intervals(
            [[0.0, -90.0], [0.0, -10.0]],
            [[90.0, -90.0], [0.0, -10.0]],
            0.0,
            &mut GeometryWork::default(),
        )?;
        assert_eq!(poles.len(), 1);
        assert_eq!((poles[0].from, poles[0].to), (0.0, 1.0));
        let pole = intervals(
            [[0.0, 90.0], [179.0, 90.0]],
            [[-40.0, 90.0], [-179.0, 90.0]],
            0.0,
            &mut GeometryWork::default(),
        )?;
        assert_eq!(
            (pole[0].from, pole[0].to, pole[0].distance_m),
            (0.0, 1.0, 0.0)
        );
        Ok(())
    }

    #[test]
    fn spherical_intervals_agree_with_point_distance_away_from_boundaries(
    ) -> Result<(), GeometryRefusal> {
        let mut seed = 41u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            ((seed >> 11) as f64) / ((1u64 << 53) as f64)
        };
        for _ in 0..32 {
            let mut point = || [next() * 360.0 - 180.0, next() * 170.0 - 85.0];
            let left = [point(), point()];
            let right = [point(), point()];
            let radius = 6_000_000.0;
            let selected = intervals(left, right, radius, &mut GeometryWork::default())?;
            for step in 0..=256 {
                let at = f64::from(step) / 256.0;
                let separation = distance(left, right, at);
                if (separation - radius).abs() <= distance_slack(separation) {
                    continue;
                }
                assert_eq!(
                    selected
                        .iter()
                        .any(|interval| interval.from <= at && at <= interval.to),
                    separation < radius,
                    "{left:?} {right:?} at {at}"
                );
            }
            for interval in selected {
                assert!(interval.from <= interval.closest && interval.closest <= interval.to);
                assert!(
                    (distance(left, right, interval.closest) - interval.distance_m).abs() < 1e-6
                );
            }
        }
        Ok(())
    }

    /// Paths that pass within half a metre, on legs from a metre to 46 degrees.
    /// Each has one encounter, and it is found within a small part of the
    /// work that one evaluation may use.
    #[test]
    fn near_paths_meet_at_every_length() -> Result<(), GeometryRefusal> {
        let metre = 1.0 / 111_319.490_793;
        let mut cases = vec![(
            // Half a wave of the separation is below the rounding of a product near one.
            [[0.0, -23.0], [0.0, 23.0]],
            [[3e-7, -23.0], [-3e-7, 23.0]],
            0.02,
            0.5,
        )];
        for length in [1.0_f64, 10.0, 100.0, 3_000.0, 100_000.0] {
            let end = length * metre;
            let aside = (0.02 * length).min(0.4) * metre;
            let ahead = (0.1 * length).min(5.0) * metre;
            let path = [[0.0, 0.0], [0.0, end]];
            // Crossing, and overtaking on one line.
            cases.push((path, [[aside, 0.0], [-aside, end]], 0.01 * length.min(20.0), 0.5));
            cases.push((path, [[0.0, -ahead], [0.0, end + ahead]], 0.05 * length.min(50.0), 0.5));
        }
        for (left, right, radius, closest) in cases {
            let mut work = GeometryWork::with_limits(20_000, 1 << 16);
            let found = intervals(left, right, radius, &mut work)?;
            assert_eq!(found.len(), 1, "{left:?} {right:?}: {found:?}");
            assert!((found[0].closest - closest).abs() < 1e-3, "{left:?} {right:?}: {found:?}");
            assert!(found[0].distance_m < radius && found[0].from < closest && closest < found[0].to);
        }
        Ok(())
    }

    #[test]
    fn spherical_bounds_refuse_complete_results() -> Result<(), GeometryRefusal> {
        let mut work = GeometryWork::default();
        work.charge(crate::TierBound::WorkSteps.limit() as usize)?;
        assert!(intervals([[0.0, 0.0]; 2], [[0.0, 0.0]; 2], 1.0, &mut work)
            .unwrap_err()
            .bound
            .is_some());
        for radius in [-1.0, f64::INFINITY, f64::NAN, 100_000_001.0] {
            assert!(intervals(
                [[0.0, 0.0]; 2],
                [[0.0, 0.0]; 2],
                radius,
                &mut GeometryWork::default()
            )
            .is_err());
        }
        Ok(())
    }
}
