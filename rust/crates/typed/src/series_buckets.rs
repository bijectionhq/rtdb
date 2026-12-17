//! Bounded time-bucket reductions over one resolved instant series.
//!
//! The caller owns the samples' meaning: it selects one series at one knowledge cut, applies its retraction and
//! correction rule, its staged writes, erasure and place admission, and pushes each visible sample once, in strictly
//! ascending instant order. This module owns the reduction: which bucket a sample belongs to, and every measure of a
//! bucket, with sums exact under [`LinearSum`] as every other typed fold's are. Like [`crate::temporal_join`], it
//! reads nothing and never reconstructs a series from history.
//!
//! A window is `[from, to)` cut into buckets `[start, start + every)` whose starts are multiples of `every`
//! microseconds, so a sample exactly on an edge belongs to the later bucket only. Only non-empty buckets are answered,
//! ascending by start: an empty bucket is a gap, never a bucket of zeros. A measured field that is absent, null or a
//! floating NaN is a sample without that field: it counts toward [`SeriesMeasure::Count`] and toward nothing else.

use crate::model::{F64, Value};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, LimitKind, Result};
use rtdb_value::exact_sum::{LinearSum, Total};
use std::cmp::Ordering;
use std::collections::BTreeMap;

/// The most buckets one window spans. A window answers only its non-empty buckets, so this also bounds the fold's
/// state: one measure vector per bucket.
pub const MAX_SERIES_BUCKETS: usize = 8192;

/// One measure of a bucket. Every measure but `Count` names a numeric field.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SeriesMeasure {
    /// The bucket's samples, whatever their fields hold.
    Count,
    /// The samples whose field holds a number (not null, absent or NaN).
    Present(String),
    /// The exact sum of the field's numbers, rounded once. Null without any.
    Sum(String),
    /// The exact sum of each number's square, each square rounded once to a double. Null without any.
    SumSquares(String),
    /// The least number. Among equal numbers (`-0.0` and `0.0` included) the earliest sample's.
    Min(String),
    /// The greatest number. Among equal numbers the earliest sample's.
    Max(String),
    /// The earliest sample's number.
    First(String),
    /// The latest sample's number.
    Last(String),
}

impl SeriesMeasure {
    fn field(&self) -> Option<&str> {
        match self {
            Self::Count => None,
            Self::Present(field) | Self::Sum(field) | Self::SumSquares(field) | Self::Min(field) | Self::Max(field)
            | Self::First(field) | Self::Last(field) => Some(field),
        }
    }
}

/// The aligned window `[from, to)` in buckets of `every` microseconds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    from: i64,
    to: i64,
    every: i64,
}

fn incorrect(detail: &str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::InvalidPredicate).code(), detail)
}

impl Window {
    /// A window whose bounds are multiples of a positive `every`, `from` first, spanning at most
    /// [`MAX_SERIES_BUCKETS`] buckets.
    pub fn new(from: i64, to: i64, every: i64) -> Result<Self> {
        if every <= 0 || from > to || from.rem_euclid(every) != 0 || to.rem_euclid(every) != 0 {
            return Err(incorrect("A series window's bounds are multiples of its positive bucket width, from first"));
        }
        // `to - from` cannot overflow once both are multiples of `every` and ordered, unless they straddle the range.
        let span = i128::from(to) - i128::from(from);
        if span / i128::from(every) > MAX_SERIES_BUCKETS as i128 {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
                "A series window spans at most 8192 buckets"));
        }
        Ok(Self { from, to, every })
    }

    /// The start of the bucket holding `at`, or `None` outside `[from, to)`.
    pub fn start(&self, at: i64) -> Option<i64> {
        (self.from..self.to).contains(&at).then(|| at - at.rem_euclid(self.every))
    }

    pub fn every(&self) -> i64 { self.every }
}

/// A number a measure folds. Integers and doubles stay distinct so an integer sum stays exact.
#[derive(Clone, Copy, Debug)]
enum Number {
    Integer(i64),
    Float(f64),
}

impl Number {
    fn of(value: Option<&Value>) -> Result<Option<Self>> {
        match value {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Float64(F64(x))) if x.is_nan() => Ok(None),
            Some(Value::Float64(F64(x))) => Ok(Some(Self::Float(*x))),
            Some(Value::Int64(n)) => Ok(Some(Self::Integer(*n))),
            Some(_) => Err(incorrect("A series bucket measures a numeric field")),
        }
    }

    fn as_f64(self) -> f64 {
        match self {
            Self::Integer(n) => n as f64,
            Self::Float(x) => x,
        }
    }

    /// Numeric order. Two integers compare exactly; otherwise as doubles, `-0.0` equal to `0.0`.
    fn compare(self, other: Self) -> Ordering {
        match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => a.cmp(&b),
            (a, b) => a.as_f64().partial_cmp(&b.as_f64()).unwrap_or(Ordering::Equal),
        }
    }

    fn value(self) -> Value {
        match self {
            Self::Integer(n) => Value::Int64(n),
            Self::Float(x) => Value::Float64(F64(x)),
        }
    }
}

#[derive(Clone, Debug)]
enum Term {
    Count(u64),
    Present(u64),
    Sum(LinearSum),
    Squares(LinearSum),
    Min(Option<Number>),
    Max(Option<Number>),
    First(Option<Number>),
    Last(Option<Number>),
}

impl Term {
    fn empty(measure: &SeriesMeasure) -> Self {
        match measure {
            SeriesMeasure::Count => Self::Count(0),
            SeriesMeasure::Present(_) => Self::Present(0),
            SeriesMeasure::Sum(_) => Self::Sum(LinearSum::default()),
            SeriesMeasure::SumSquares(_) => Self::Squares(LinearSum::default()),
            SeriesMeasure::Min(_) => Self::Min(None),
            SeriesMeasure::Max(_) => Self::Max(None),
            SeriesMeasure::First(_) => Self::First(None),
            SeriesMeasure::Last(_) => Self::Last(None),
        }
    }

    fn push(&mut self, number: Option<Number>) {
        match (self, number) {
            (Self::Count(count), _) => *count += 1,
            (_, None) => {},
            (Self::Present(count), Some(_)) => *count += 1,
            (Self::Sum(sum), Some(Number::Integer(n))) => sum.add_integer(n, 1),
            (Self::Sum(sum), Some(Number::Float(x))) => sum.add_float(x, 1),
            (Self::Squares(sum), Some(number)) => {
                let x = number.as_f64();
                sum.add_float(x * x, 1);
            },
            (Self::Min(best), Some(number)) => {
                if best.is_none_or(|best| number.compare(best) == Ordering::Less) { *best = Some(number); }
            },
            (Self::Max(best), Some(number)) => {
                if best.is_none_or(|best| number.compare(best) == Ordering::Greater) { *best = Some(number); }
            },
            (Self::First(first), Some(number)) => { first.get_or_insert(number); },
            (Self::Last(last), Some(number)) => *last = Some(number),
        }
    }

    fn finish(self) -> Value {
        match self {
            Self::Count(count) | Self::Present(count) => i64::try_from(count).map_or(Value::Null, Value::Int64),
            // An integer sum outside Int64 finishes null beside a non-zero `Present`; the caller refuses it as an
            // overflow, as it does for every typed sum. A floating sum may be nonfinite; the caller refuses that too.
            Self::Sum(sum) | Self::Squares(sum) => match sum.total() {
                Total::Empty => Value::Null,
                Total::Integer(sum) => i64::try_from(sum).map_or(Value::Null, Value::Int64),
                Total::Float(sum) => Value::Float64(F64(sum)),
            },
            Self::Min(number) | Self::Max(number) | Self::First(number) | Self::Last(number) =>
                number.map_or(Value::Null, Number::value),
        }
    }

    fn retained_bytes(&self) -> usize {
        match self {
            Self::Sum(sum) | Self::Squares(sum) => sum.retained_bytes(),
            _ => 0,
        }
    }
}

/// One non-empty bucket: its start and its measures, in the order they were asked.
#[derive(Clone, Debug, PartialEq)]
pub struct Bucket {
    pub start: i64,
    pub measures: Vec<Value>,
}

/// The fold of one window. Push each visible sample once, in strictly ascending instant order.
pub struct BucketFold<'a> {
    window: Window,
    measures: &'a [SeriesMeasure],
    buckets: Vec<(i64, Vec<Term>)>,
    latest: Option<i64>,
    samples: u64,
}

impl<'a> BucketFold<'a> {
    pub fn new(window: Window, measures: &'a [SeriesMeasure]) -> Self {
        Self { window, measures, buckets: Vec::new(), latest: None, samples: 0 }
    }

    /// Fold the sample at `at` with its `fields`. A sample outside the window, at or before the previous sample, or
    /// with a non-numeric measured field refuses: the caller's selection or resolution is wrong, and no partial
    /// bucket is ever answered.
    pub fn push(&mut self, at: i64, fields: &BTreeMap<String, Value>) -> Result<()> {
        let start = self.window.start(at).ok_or_else(|| incorrect("A series sample lies outside its window"))?;
        if self.latest.is_some_and(|latest| at <= latest) {
            return Err(incorrect("A series bucket fold takes each instant once, ascending"));
        }
        let numbers = self.measures.iter()
            .map(|measure| measure.field().map_or(Ok(None), |field| Number::of(fields.get(field))))
            .collect::<Result<Vec<_>>>()?;
        self.latest = Some(at);
        self.samples += 1;
        if self.buckets.last().is_none_or(|(last, _)| *last != start) {
            self.buckets.push((start, self.measures.iter().map(Term::empty).collect()));
        }
        let (_, terms) = self.buckets.last_mut().expect("the sample's bucket was just ensured");
        for (term, number) in terms.iter_mut().zip(numbers) {
            term.push(number);
        }
        Ok(())
    }

    /// The samples folded so far: the work the fold did, whatever the number of buckets.
    pub fn samples(&self) -> u64 { self.samples }

    /// Heap bytes the fold holds: one measure vector per non-empty bucket and each sum's exact state.
    pub fn retained_bytes(&self) -> usize {
        self.buckets.iter().map(|(_, terms)| {
            std::mem::size_of::<(i64, Vec<Term>)>() + terms.len() * std::mem::size_of::<Term>()
                + terms.iter().map(Term::retained_bytes).sum::<usize>()
        }).sum()
    }

    /// The non-empty buckets, ascending by start.
    pub fn finish(self) -> Vec<Bucket> {
        self.buckets.into_iter().map(|(start, terms)| Bucket {
            start,
            measures: terms.into_iter().map(Term::finish).collect(),
        }).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000_000;

    fn sample(x: Value) -> BTreeMap<String, Value> {
        BTreeMap::from([("c".to_string(), x)])
    }

    fn float(x: f64) -> Value { Value::Float64(F64(x)) }

    fn all() -> Vec<SeriesMeasure> {
        let c = || "c".to_string();
        vec![
            SeriesMeasure::Count, SeriesMeasure::Present(c()), SeriesMeasure::Sum(c()), SeriesMeasure::SumSquares(c()),
            SeriesMeasure::Min(c()), SeriesMeasure::Max(c()), SeriesMeasure::First(c()), SeriesMeasure::Last(c()),
        ]
    }

    #[test]
    fn an_edge_sample_belongs_to_the_later_bucket_and_gaps_are_absent() {
        let window = Window::new(0, 4 * MINUTE, MINUTE).unwrap();
        let measures = all();
        let mut fold = BucketFold::new(window, &measures);
        fold.push(MINUTE - 1, &sample(float(1.0))).unwrap();
        fold.push(MINUTE, &sample(float(2.0))).unwrap();
        // Minute 2 is a gap; minute 3 holds a sample without the field.
        fold.push(3 * MINUTE, &sample(Value::Null)).unwrap();
        let buckets = fold.finish();
        assert_eq!(buckets.iter().map(|bucket| bucket.start).collect::<Vec<_>>(), vec![0, MINUTE, 3 * MINUTE]);
        assert_eq!(buckets[0].measures[..3], [Value::Int64(1), Value::Int64(1), float(1.0)]);
        assert_eq!(buckets[1].measures[..3], [Value::Int64(1), Value::Int64(1), float(2.0)]);
        // A sample without the field counts, and measures nothing: its sum is null, not zero.
        assert_eq!(buckets[2].measures, vec![Value::Int64(1), Value::Int64(0), Value::Null, Value::Null,
            Value::Null, Value::Null, Value::Null, Value::Null]);
    }

    #[test]
    fn the_window_is_aligned_bounded_and_half_open() {
        assert!(Window::new(1, MINUTE, MINUTE).is_err());
        assert!(Window::new(0, MINUTE, 0).is_err());
        assert!(Window::new(MINUTE, 0, MINUTE).is_err());
        assert!(Window::new(0, 8192 * MINUTE, MINUTE).is_ok());
        assert!(Window::new(0, 8193 * MINUTE, MINUTE).is_err());
        assert!(Window::new(-2 * MINUTE, 0, MINUTE).unwrap().start(-1) == Some(-MINUTE));
        let window = Window::new(0, MINUTE, MINUTE).unwrap();
        assert_eq!(window.start(MINUTE), None);
        let measures = all();
        let mut fold = BucketFold::new(window, &measures);
        assert!(fold.push(MINUTE, &sample(float(1.0))).is_err());
        fold.push(5, &sample(float(1.0))).unwrap();
        // The resolution keeps one sample per instant, ascending.
        assert!(fold.push(5, &sample(float(2.0))).is_err());
        assert!(fold.push(4, &sample(float(2.0))).is_err());
        assert!(fold.push(6, &sample(Value::Utf8("hot".into()))).is_err());
        assert_eq!(fold.samples(), 1);
    }

    #[test]
    fn nan_is_absent_sums_are_exact_and_ties_keep_the_earliest_sample() {
        let window = Window::new(0, MINUTE, MINUTE).unwrap();
        let measures = all();
        let mut fold = BucketFold::new(window, &measures);
        for (at, x) in [(1, 1e16), (2, f64::NAN), (3, 1.0), (4, -1e16), (5, -0.0), (6, 0.0)] {
            fold.push(at, &sample(float(x))).unwrap();
        }
        let bucket = &fold.finish()[0];
        assert_eq!(bucket.measures[0], Value::Int64(6));
        assert_eq!(bucket.measures[1], Value::Int64(5));
        // A left-to-right double sum would answer 0.0; the exact sum rounded once is 1.0.
        assert_eq!(bucket.measures[2], float(1.0));
        assert_eq!(bucket.measures[4], float(-1e16));
        assert_eq!(bucket.measures[5], float(1e16));
        assert_eq!(bucket.measures[6], float(1e16));
        assert_eq!(bucket.measures[7], float(0.0));
        // `-0.0` and `0.0` tie as the extremum of a bucket holding only them: the earlier sample's stands.
        let mut zeros = BucketFold::new(window, &measures);
        zeros.push(1, &sample(float(-0.0))).unwrap();
        zeros.push(2, &sample(float(0.0))).unwrap();
        let Value::Float64(F64(min)) = zeros.finish()[0].measures[4] else { panic!("a double") };
        assert!(min.is_sign_negative());
    }

    #[test]
    fn an_integer_sum_past_int64_finishes_null_beside_its_present_count() {
        let window = Window::new(0, MINUTE, MINUTE).unwrap();
        let measures = vec![SeriesMeasure::Present("c".into()), SeriesMeasure::Sum("c".into())];
        let mut fold = BucketFold::new(window, &measures);
        fold.push(1, &sample(Value::Int64(i64::MAX))).unwrap();
        fold.push(2, &sample(Value::Int64(1))).unwrap();
        assert_eq!(fold.finish()[0].measures, vec![Value::Int64(2), Value::Null]);
    }
}
