//! Readings of one resolved instant series at chosen instants.
//!
//! The caller owns the samples' meaning, as for [`crate::series_buckets`]: it selects one series at one knowledge cut,
//! applies its retraction and correction rule, its staged writes, erasure and place admission, and pushes each visible
//! sample once, in strictly ascending instant order. This module owns the readings: which samples decide an instant
//! the series may not hold, the value there, and which samples it came from. It reads nothing.
//!
//! A reading never extrapolates. Every method is bounded by `max_gap`, and an instant whose method finds no sample
//! within it reads [`Basis::Missing`], which is neither zero nor null:
//!
//! - at a sample's own instant every method answers that sample ([`Basis::Observed`]);
//! - [`Method::Previous`] holds a sample on `[t, t + max_gap)`, up to the next sample;
//! - [`Method::Next`] holds a sample back on `(t - max_gap, t]`, down to the previous sample;
//! - [`Method::Linear`] joins two neighbours at most `max_gap` apart, and answers nothing before the first sample or
//!   after the last.
//!
//! The nearest sample always decides. One whose field is null, absent or NaN has no number, so the reading is null on
//! its basis: the sample before it is never carried across it. A linear reading with an end that is infinite or has no
//! number is null too.

use rtdb_value::error::public;
use rtdb_schema::model::{F64, Value};
use crate::series_axis;
use crate::series_buckets::Number;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, LimitKind, Result};

use crate::series_axis::{Listed, NoGrid};
pub use crate::series_axis::{Basis, MAX_RESAMPLE_INSTANTS, Method};

#[path = "series_resample_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_resample_step;
use series_resample_step as step;

fn incorrect(detail: &str) -> Anomaly {
    Anomaly::from_code(public::INVALID_PREDICATE.code(), detail)
}

fn too_many() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
        "A resampling answers at most 8192 instants")
}

/// The instants read: 1 to [`MAX_RESAMPLE_INSTANTS`], strictly ascending, in microseconds. `i64::MAX` is no instant,
/// for a grid or a sample: no half-open range of `i64` ends holds it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Instants(Vec<i64>);

impl Instants {
    pub fn listed(instants: Vec<i64>) -> Result<Self> {
        match series_axis::listed_grid(&instants) {
            Listed::TooMany => Err(too_many()),
            Listed::Unordered => Err(incorrect("A resampling names at least one instant, strictly ascending")),
            Listed::OffAxis => Err(incorrect("A resampling's instants are below the end of the axis")),
            Listed::Ready => Ok(Self(instants)),
        }
    }

    /// Every `origin + k * every` in `[from, to)`, for any integer `k`: the grid is aligned to its origin and never to
    /// `from`, so two overlapping ranges read the same instants. Counted before anything is allocated.
    pub fn every(from: i64, to: i64, every: i64, origin: i64) -> Result<Self> {
        let (first, count) = series_axis::grid_plan(from, to, every, origin).map_err(|why| match why {
            NoGrid::Invalid => incorrect("A resampling grid has a positive step and a nonempty range"),
            NoGrid::Empty => incorrect("A resampling grid has no instant in its range"),
            NoGrid::TooMany => too_many(),
        })?;
        Ok(Self(series_axis::grid_times(first, every, count)))
    }

    pub fn as_slice(&self) -> &[i64] { &self.0 }

    /// The bytes this instant grid occupies in memory.
    pub fn held_bytes(&self) -> u64 {
        step::held_bytes(std::mem::size_of::<Self>(), step::grid_payload(self.0.len()))
    }
}

/// One instant's reading. `value` is null when the basis is missing, or when a sample it rests on has no number.
#[derive(Clone, Debug, PartialEq)]
pub struct Reading {
    pub at: i64,
    pub value: Value,
    pub basis: Basis,
    /// The sample used at or before the instant.
    pub before: Option<i64>,
    /// The sample used at or after the instant. An observed reading names its one sample on both sides.
    pub after: Option<i64>,
}

impl Reading {
    /// The bytes this reading occupies in memory.
    pub fn held_bytes(&self) -> u64 {
        step::held_bytes(std::mem::size_of::<Self>(), self.value.heap_bytes())
    }
}

#[derive(Clone, Copy, Debug)]
struct Sample {
    at: i64,
    number: Option<Number>,
}

/// The resampling of one series. Push each visible sample once, in strictly ascending instant order, then
/// [`Resampler::finish`]. It holds two samples at most, whatever the number pushed: each reading is handed to `emit` as
/// soon as a sample decides it, ascending, and a failing `emit` stops the fold.
pub struct Resampler<'a> {
    pending: &'a [i64],
    method: Method,
    max_gap: i64,
    support: (i64, i64),
    latest: Option<Sample>,
}

impl<'a> Resampler<'a> {
    pub fn new(instants: &'a Instants, method: Method, max_gap: i64) -> Result<Self> {
        if !step::valid_gap(max_gap) {
            return Err(incorrect("A resampling's gap is positive"));
        }
        let pending = instants.as_slice();
        let (Some(&first), Some(&last)) = (pending.first(), pending.last()) else {
            return Err(incorrect("A resampling names at least one instant, strictly ascending"));
        };
        Ok(Self { pending, method, max_gap, support: series_axis::support(method, max_gap, first, last), latest: None })
    }

    /// The half-open range of sample instants that can decide any of the readings. A caller that selects less answers
    /// [`Basis::Missing`] where the sample it left out would have decided.
    pub fn support(&self) -> (i64, i64) { self.support }

    /// Fold the sample at `at`, whose field holds `value`. A sample at or before the previous one or at `i64::MAX`, or
    /// a value that is not a number, refuses.
    pub fn push<E: From<Anomaly>>(
        &mut self, at: i64, value: Option<&Value>, mut emit: impl FnMut(Reading) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        if !step::accepts(at, crate::bucket_step::follows(self.latest.map(|latest| latest.at), at)) {
            return Err(incorrect("A resampling takes each instant once, ascending, below the end of the axis").into());
        }
        let sample = Sample { at, number: Number::of(value)? };
        while let Some((&instant, rest)) = self.pending.split_first() {
            if !series_axis::reading_due(instant, at) {
                break;
            }
            self.pending = rest;
            emit(self.reading(instant, Some(sample)))?;
        }
        self.latest = Some(sample);
        Ok(())
    }

    /// The readings no later sample decides.
    pub fn finish<E>(self, mut emit: impl FnMut(Reading) -> std::result::Result<(), E>) -> std::result::Result<(), E> {
        for &instant in self.pending {
            emit(self.reading(instant, None))?;
        }
        Ok(())
    }

    /// The reading at `at`, after the latest sample and at or before `next`, its nearest samples.
    fn reading(&self, at: i64, next: Option<Sample>) -> Reading {
        // `push` leaves no instant at or before the latest sample pending.
        let basis = series_axis::basis(self.method, self.max_gap, at, self.latest.map(|sample| sample.at), next.map(|sample| sample.at));
        match (basis, self.latest, next) {
            (Basis::Observed | Basis::Next, _, Some(next)) => held_reading(at, basis, next),
            (Basis::Previous, Some(previous), _) => held_reading(at, basis, previous),
            (Basis::Linear, Some(previous), Some(next)) => linear_reading(at, previous, next),
            _ => Reading { at, value: Value::Null, basis: Basis::Missing, before: None, after: None },
        }
    }
}

fn held_reading(at: i64, basis: Basis, sample: Sample) -> Reading {
    Reading {
        at, value: sample.number.map_or(Value::Null, Number::value), basis,
        before: step::before(at, sample.at), after: step::after(at, sample.at),
    }
}

fn linear_reading(at: i64, previous: Sample, next: Sample) -> Reading {
    Reading {
        at, value: line(at, previous, next).map_or(Value::Null, |x| Value::Float64(F64(x))), basis: Basis::Linear,
        before: Some(previous.at), after: Some(next.at),
    }
}

/// The double on the line between two samples, never outside their values. Null unless both hold a finite number.
fn line(at: i64, previous: Sample, next: Sample) -> Option<f64> {
    let (x, y) = (previous.number?.as_f64(), next.number?.as_f64());
    if !step::can_interpolate(x.is_finite(), y.is_finite()) {
        return None;
    }
    let (elapsed, span) = step::fraction(at, previous.at, next.at);
    let part = elapsed as f64 / span as f64;
    let rise = y - x;
    // Two finite ends of opposite sign can be further apart than the largest double.
    let value = if rise.is_finite() { x + rise * part } else { x * (1.0 - part) + y * part };
    Some(value.clamp(x.min(y), x.max(y)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn float(x: f64) -> Value { Value::Float64(F64(x)) }

    fn read(instants: &[i64], method: Method, max_gap: i64, samples: &[(i64, Value)]) -> Vec<Reading> {
        let instants = Instants::listed(instants.to_vec()).unwrap();
        let mut resampler = Resampler::new(&instants, method, max_gap).unwrap();
        let mut readings = Vec::new();
        let mut emit = |reading| { readings.push(reading); Ok::<(), Anomaly>(()) };
        for (at, value) in samples {
            resampler.push(*at, Some(value), &mut emit).unwrap();
        }
        resampler.finish(&mut emit).unwrap();
        readings
    }

    fn support(instants: &[i64], method: Method, max_gap: i64) -> (i64, i64) {
        Resampler::new(&Instants::listed(instants.to_vec()).unwrap(), method, max_gap).unwrap().support()
    }

    fn missing(at: i64) -> Reading {
        Reading { at, value: Value::Null, basis: Basis::Missing, before: None, after: None }
    }

    #[test]
    fn a_grid_is_aligned_to_its_origin_and_bounded_before_it_is_built() {
        assert_eq!(Instants::every(-25, 21, 10, 0).unwrap().as_slice(), [-20, -10, 0, 10, 20]);
        assert_eq!(Instants::every(0, 20, 10, 3).unwrap().as_slice(), [3, 13]);
        assert_eq!(Instants::every(0, 20, 10, -7).unwrap().as_slice(), [3, 13]);
        // The end is excluded, and an aligned start is included.
        assert_eq!(Instants::every(10, 20, 10, 0).unwrap().as_slice(), [10]);
        assert!(Instants::every(1, 9, 10, 0).is_err());
        assert!(Instants::every(0, 10, 0, 0).is_err());
        assert!(Instants::every(10, 10, 1, 0).is_err());
        assert_eq!(Instants::every(0, 8192, 1, 0).unwrap().as_slice().len(), 8192);
        assert!(Instants::every(0, 8193, 1, 0).is_err());
        assert!(Instants::every(i64::MIN, i64::MAX, 1, 0).is_err());
        assert_eq!(series_axis::grid_plan(0, 10, -1, 0), Err(NoGrid::Invalid));
        assert_eq!(series_axis::grid_plan(1, 10, 10, 0), Err(NoGrid::Empty));
        assert_eq!(series_axis::grid_plan(i64::MIN, i64::MAX, 1, 0), Err(NoGrid::TooMany));
        assert_eq!(Instants::every(i64::MIN, i64::MAX, i64::MAX, i64::MAX).unwrap().as_slice(), [-i64::MAX, 0]);
        assert_eq!(Instants::every(-10, 10, 10, -20).unwrap().as_slice(), [-10, 0]);
        let far = Instants::every(i64::MIN, i64::MAX, i64::MAX, i64::MIN).unwrap();
        assert_eq!(far.as_slice(), [i64::MIN, -1, i64::MAX - 1]);
        assert_eq!(Instants::listed(far.as_slice().to_vec()).unwrap(), far);
        assert_eq!(Instants::every(i64::MAX - 1, i64::MAX, 1, i64::MIN).unwrap().as_slice(), [i64::MAX - 1]);
        assert_eq!(series_axis::listed_grid(&vec![i64::MAX; MAX_RESAMPLE_INSTANTS + 1]), Listed::TooMany);
        assert_eq!(series_axis::listed_grid(&[i64::MAX, i64::MAX]), Listed::Unordered);
        assert_eq!(series_axis::listed_grid(&[i64::MAX]), Listed::OffAxis);
        assert_eq!(series_axis::listed_grid(&[i64::MIN]), Listed::Ready);
        assert!(Instants::listed((0..MAX_RESAMPLE_INSTANTS as i64).collect()).is_ok());
        assert!(Instants::listed(vec![]).is_err());
        assert!(Instants::listed(vec![2, 2]).is_err());
        assert!(Instants::listed(vec![2, i64::MAX]).is_err());
        assert!(Instants::listed(vec![1, 2]).unwrap().held_bytes() > Instants::listed(vec![1]).unwrap().held_bytes());
        assert!(missing(1).held_bytes() >= std::mem::size_of::<Reading>() as u64);
    }

    #[test]
    fn previous_holds_up_to_but_not_at_the_gap_and_never_before_the_first_sample() {
        let readings = read(&[0, 10, 14, 19, 20, 30], Method::Previous, 10, &[(10, float(0.0)), (30, float(3.0))]);
        assert_eq!(readings, vec![
            missing(0),
            Reading { at: 10, value: float(0.0), basis: Basis::Observed, before: Some(10), after: Some(10) },
            // A held zero is a reading, not a gap.
            Reading { at: 14, value: float(0.0), basis: Basis::Previous, before: Some(10), after: None },
            Reading { at: 19, value: float(0.0), basis: Basis::Previous, before: Some(10), after: None },
            missing(20),
            Reading { at: 30, value: float(3.0), basis: Basis::Observed, before: Some(30), after: Some(30) },
        ]);
    }

    #[test]
    fn next_holds_back_below_the_gap_and_never_after_the_last_sample() {
        let readings = read(&[0, 1, 10, 11], Method::Next, 10, &[(10, Value::Int64(7))]);
        assert_eq!(readings, vec![
            missing(0),
            Reading { at: 1, value: Value::Int64(7), basis: Basis::Next, before: None, after: Some(10) },
            Reading { at: 10, value: Value::Int64(7), basis: Basis::Observed, before: Some(10), after: Some(10) },
            missing(11),
        ]);
    }

    #[test]
    fn linear_joins_neighbours_at_the_gap_exactly_and_never_extrapolates() {
        let samples = [(0, Value::Int64(1)), (100, Value::Int64(2)), (201, Value::Int64(4))];
        let readings = read(&[-1, 0, 50, 150, 202], Method::Linear, 100, &samples);
        assert_eq!(readings, vec![
            missing(-1),
            // An observed integer stays one; only a line is a double.
            Reading { at: 0, value: Value::Int64(1), basis: Basis::Observed, before: Some(0), after: Some(0) },
            Reading { at: 50, value: float(1.5), basis: Basis::Linear, before: Some(0), after: Some(100) },
            missing(150),
            missing(202),
        ]);
    }

    #[test]
    fn a_sample_without_a_number_decides_its_readings_as_null() {
        for hole in [Value::Null, float(f64::NAN)] {
            let samples = [(0, float(1.0)), (10, hole), (20, float(3.0))];
            let held = read(&[5, 10, 15], Method::Previous, 100, &samples);
            assert_eq!(held[0].value, float(1.0));
            assert_eq!(held[1], Reading { at: 10, value: Value::Null, basis: Basis::Observed, before: Some(10), after: Some(10) });
            // The sample at 0 is within the gap, and is not carried across the null one.
            assert_eq!(held[2], Reading { at: 15, value: Value::Null, basis: Basis::Previous, before: Some(10), after: None });
            let line = read(&[5], Method::Linear, 100, &samples);
            assert_eq!(line[0], Reading { at: 5, value: Value::Null, basis: Basis::Linear, before: Some(0), after: Some(10) });
        }
    }

    #[test]
    fn a_line_stays_finite_and_between_its_ends() {
        let at = |x: f64, y: f64| {
            let Value::Float64(F64(value)) = read(&[1], Method::Linear, 3, &[(0, float(x)), (3, float(y))])[0].value else {
                panic!("a double")
            };
            value
        };
        assert!(at(-f64::MAX, f64::MAX).is_finite());
        assert_eq!(at(0.1, 0.1), 0.1);
        let between = at(1e16, -1.0);
        assert!((-1.0..=1e16).contains(&between));
        let infinite = read(&[0, 1], Method::Linear, 3, &[(0, float(f64::INFINITY)), (3, float(1.0))]);
        assert_eq!(infinite[0].value, float(f64::INFINITY));
        assert_eq!(infinite[1].value, Value::Null);
    }

    #[test]
    fn the_support_is_exactly_what_can_decide_a_reading() {
        for (method, expected) in [(Method::Previous, (91, 201)), (Method::Next, (100, 210)), (Method::Linear, (91, 210))] {
            assert_eq!(support(&[100, 200], method, 10), expected);
        }
        // The first and last sample in the support decide, and the ones just outside it do not.
        let samples = |from: i64, to: i64| [(from, float(1.0)), (to, float(2.0))];
        assert_eq!(read(&[100], Method::Previous, 10, &samples(91, 300))[0].before, Some(91));
        assert_eq!(read(&[100], Method::Previous, 10, &samples(90, 300))[0], missing(100));
        assert_eq!(read(&[200], Method::Next, 10, &samples(0, 209))[0].after, Some(209));
        assert_eq!(read(&[200], Method::Next, 10, &samples(0, 210))[0], missing(200));
        assert_eq!(read(&[200], Method::Linear, 10, &samples(199, 209))[0].after, Some(209));
        assert_eq!(support(&[i64::MIN, i64::MAX - 1], Method::Linear, i64::MAX), (i64::MIN, i64::MAX));
    }

    #[test]
    fn each_push_drains_through_its_own_instant_once() {
        let instants = Instants::listed(vec![-1, 0, 1, 2]).unwrap();
        let mut fold = Resampler::new(&instants, Method::Next, 3).unwrap();
        let mut seen = Vec::new();
        fold.push(0, Some(&float(1.0)), |r| {
            seen.push((r.at, r.basis));
            Ok::<(), Anomaly>(())
        }).unwrap();
        assert_eq!(seen, [(-1, Basis::Next), (0, Basis::Observed)]);
        fold.push(1, Some(&float(2.0)), |r| {
            seen.push((r.at, r.basis));
            Ok::<(), Anomaly>(())
        }).unwrap();
        fold.finish(|r| {
            seen.push((r.at, r.basis));
            Ok::<(), Anomaly>(())
        }).unwrap();
        assert_eq!(seen, [(-1, Basis::Next), (0, Basis::Observed), (1, Basis::Observed), (2, Basis::Missing)]);
    }

    #[test]
    fn samples_out_of_order_and_text_refuse_and_a_refused_reading_stops_the_fold() {
        let instants = Instants::listed(vec![1, 2]).unwrap();
        assert!(Resampler::new(&instants, Method::Previous, 0).is_err());
        let mut resampler = Resampler::new(&instants, Method::Previous, 10).unwrap();
        let ignore = |_| Ok::<(), Anomaly>(());
        resampler.push(0, Some(&float(1.0)), ignore).unwrap();
        assert!(resampler.push(0, Some(&float(1.0)), ignore).is_err());
        assert!(resampler.push(i64::MAX, Some(&float(1.0)), ignore).is_err());
        assert!(resampler.push(1, Some(&Value::Utf8("hot".into())), ignore).is_err());
        let mut seen = 0;
        assert!(resampler.push(5, Some(&float(1.0)), |_| { seen += 1; Err(incorrect("full")) }).is_err());
        assert_eq!(seen, 1);
    }

    #[test]
    fn a_grid_split_at_any_instant_reads_the_same_with_its_own_support() {
        let samples: Vec<(i64, Value)> = [3, 11, 12, 40, 47].into_iter().map(|at| (at, float(at as f64 * 0.1))).collect();
        let whole: Vec<i64> = (0..60).step_by(5).collect();
        for method in [Method::Previous, Method::Next, Method::Linear] {
            let expected = read(&whole, method, 12, &samples);
            for split in 1..whole.len() {
                let mut pages = Vec::new();
                for part in [&whole[..split], &whole[split..]] {
                    let (from, to) = support(part, method, 12);
                    let selected: Vec<_> = samples.iter().filter(|(at, _)| (from..to).contains(at)).cloned().collect();
                    pages.extend(read(part, method, 12, &selected));
                }
                assert_eq!(pages, expected, "{method:?} split at {split}");
            }
        }
    }

    #[test]
    fn decimals_resample_exactly_for_held_bases_and_linearly_as_double() {
        let dec = |unscaled, scale| Value::Decimal { scale, unscaled };
        let samples = [(0, dec(125, 2)), (100, dec(375, 2))];
        let held = read(&[0, 50, 100], Method::Previous, 100, &samples);
        assert_eq!(held[0].value, dec(125, 2));
        assert_eq!(held[1].value, dec(125, 2));
        assert_eq!(held[2].value, dec(375, 2));

        let linear = read(&[0, 50, 100], Method::Linear, 100, &samples);
        assert_eq!(linear[0].value, dec(125, 2));
        assert_eq!(linear[1].value, float(2.5));
        assert_eq!(linear[2].value, dec(375, 2));
    }
}
