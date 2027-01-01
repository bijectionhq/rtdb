//! Bounded time-window reductions over one resolved instant series.
//!
//! The caller owns the samples' meaning: it selects one series at one knowledge cut, applies its retraction and
//! correction rule, its staged writes, erasure and place admission, and pushes each visible sample once, in strictly
//! ascending instant order. This module owns the reduction: which window a sample belongs to, and every measure of a
//! window, with sums exact under [`LinearSum`](rtdb_storage_encoding::exact_sum::LinearSum) as every other typed fold's are. It
//! reads nothing and never reconstructs a series from history.
//!
//! [`Panes`] cut one read range into consecutive half-open panes, even from an origin or at explicit edges (calendar
//! days, shifts, a range starting inside a bucket). A sample exactly on an edge belongs to the later pane only. A
//! window is [`Panes::rolling`] consecutive panes, one for a tumbling window, and is answered only when the range
//! holds all of them. So a fold never hides a missing pane, and a reader resumes at any pane edge by reading the
//! window's other panes again: no state crosses reads, and every split answers the bits of the whole.
//!
//! A rolling window merges its panes' exact states and never subtracts one that left, so neither a float that
//! cancelled nor an infinity outlives its pane. Only non-empty windows are answered, ascending by start: an empty
//! window is a gap, never a window of zeros. A measured field that is absent, null or a floating NaN is a sample
//! without that field: it counts toward [`SeriesMeasure::Count`] and toward nothing else. An infinity is a number.
//!
//! A window's sums do not compose once rounded. [`SeriesMeasure::ExactSum`] and [`SeriesMeasure::ExactSumSquares`] answer
//! the exact sum itself, as canonical text, so windows folded apart (a rollup tier, a read split at any instant) add up
//! to the window folded whole. With the counts, extrema, first and last numbers of their parts, they compose every measure
//! here. Quantiles and distinct counts do not compose and are not measured.
//!
//! Every state is charged to the caller's [`Admission`] before it is allocated.

use rtdb_value::error::public;
use rtdb_schema::model::{F64, MAX_DECIMAL_PRECISION, Value};
#[cfg(feature = "execution")]
use rtdb_budget::admission::Admission;
use crate::series_axis::{Cut, NoCut};
#[cfg(feature = "execution")]
use crate::{pending::Pending, series_frames::Sample};
use rtdb_storage_encoding::decimal_float::decimal_i128_to_f64;
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, LimitKind, Result};
#[cfg(feature = "execution")]
use rtdb_storage_encoding::exact_sum::{DecimalSum, EXACT_TEXT_BYTES, ExactSum, LinearSum};
#[cfg(feature = "execution")]
use rtdb_storage_encoding::order::{DecimalCoeff, Direction, OrderKey, TotalF64};
#[cfg(feature = "execution")]
use std::{cmp::Ordering, collections::BTreeMap, mem::{size_of, size_of_val}};

use crate::bucket_step::{self, Accumulation, Selection};

const _: () = assert!(bucket_step::DECIMAL_DIGITS == MAX_DECIMAL_PRECISION);

/// The most panes one range spans. The fold holds one measure vector per non-empty pane, so this also bounds its
/// state.
pub const MAX_SERIES_BUCKETS: usize = crate::series_axis::MAX_PANES;

/// One measure of a bucket. Every measure but `Count` names a numeric field.
#[derive(Clone, Debug, PartialEq, Eq)]
#[derive(serde::Serialize, serde::Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SeriesMeasure {
    /// The bucket's samples, whatever their fields hold.
    Count,
    /// The samples whose field holds a number (not null, absent or NaN).
    Present(String),
    /// The exact sum of the field's numbers, rounded once. Null without any.
    Sum(String),
    /// The exact sum of each number's square, each square rounded once to a double. Null without any.
    SumSquares(String),
    /// The exact sum of the field's numbers, unrounded, as [`rtdb_storage_encoding::exact_sum::ExactSum::text`]. Null without any.
    /// It composes, and no sum leaves its range.
    ExactSum(String),
    /// The exact sum of the same rounded squares as [`Self::SumSquares`], unrounded, as the same text.
    ExactSumSquares(String),
    /// The least number. Among equal numbers (`-0.0` and `0.0` included) the earliest sample's.
    Min(String),
    /// The greatest number. Among equal numbers the earliest sample's.
    Max(String),
    /// The earliest sample's number.
    First(String),
    /// The latest sample's number.
    Last(String),
}

#[cfg_attr(not(feature = "execution"), allow(dead_code))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec(out =>
    ensures
        out is Count <==> (*measure) is Count,
        out is Present <==> (*measure) is Present,
        out is Sum <==> (*measure) is Sum || (*measure) is ExactSum,
        out is Squares <==> (*measure) is SumSquares || (*measure) is ExactSumSquares,
        out == Accumulation::Select(Selection::Min) <==> (*measure) is Min,
        out == Accumulation::Select(Selection::Max) <==> (*measure) is Max,
        out == Accumulation::Select(Selection::First) <==> (*measure) is First,
        out == Accumulation::Select(Selection::Last) <==> (*measure) is Last,
))]
fn accumulation(measure: &SeriesMeasure) -> Accumulation {
    match measure {
        SeriesMeasure::Count => Accumulation::Count,
        SeriesMeasure::Present(_) => Accumulation::Present,
        SeriesMeasure::Sum(_) | SeriesMeasure::ExactSum(_) => Accumulation::Sum,
        SeriesMeasure::SumSquares(_) | SeriesMeasure::ExactSumSquares(_) => Accumulation::Squares,
        SeriesMeasure::Min(_) => Accumulation::Select(Selection::Min),
        SeriesMeasure::Max(_) => Accumulation::Select(Selection::Max),
        SeriesMeasure::First(_) => Accumulation::Select(Selection::First),
        SeriesMeasure::Last(_) => Accumulation::Select(Selection::Last),
    }
}

#[cfg(feature = "execution")]
impl SeriesMeasure {
    fn field(&self) -> Option<&str> {
        match self {
            Self::Count => None,
            Self::Present(field) | Self::Sum(field) | Self::SumSquares(field) | Self::ExactSum(field)
            | Self::ExactSumSquares(field) | Self::Min(field) | Self::Max(field) | Self::First(field) | Self::Last(field) => Some(field),
        }
    }

    /// Whether the measure answers an exact sum's text, which is held on the heap.
    fn is_exact(&self) -> bool { matches!(self, Self::ExactSum(_) | Self::ExactSumSquares(_)) }
}

fn incorrect(detail: &str) -> Anomaly {
    Anomaly::from_code(public::INVALID_PREDICATE.code(), detail)
}

fn too_many() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::RowCount)).code(),
        "A series window spans at most 8192 buckets")
}

/// One read range cut into consecutive panes, and how many of them make a window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panes {
    cut: Cut,
    span: usize,
}

impl Panes {
    /// The panes of `every` microseconds in `[from, to)`, whose bounds lie a multiple of `every` from `origin`.
    pub fn every(from: i64, to: i64, every: i64, origin: i64) -> Result<Self> {
        let cut = Cut::every(from, to, every, origin).map_err(|why| match why {
            NoCut::Uneven => incorrect("A series window's bounds lie whole bucket widths from its origin, from first"),
            NoCut::TooMany => too_many(),
        })?;
        Ok(Self { cut, span: 1 })
    }

    /// The panes between consecutive `edges`, strictly ascending.
    pub fn edges(edges: Vec<i64>) -> Result<Self> {
        let cut = Cut::edges(edges).map_err(|why| match why {
            NoCut::Uneven => incorrect("A series window's edges are two or more strictly ascending instants"),
            NoCut::TooMany => too_many(),
        })?;
        Ok(Self { cut, span: 1 })
    }

    /// Windows of `span` consecutive panes, one starting at each pane that has `span - 1` panes after it.
    pub fn rolling(self, span: usize) -> Result<Self> {
        if !bucket_step::span_fits(span, self.count()) {
            return Err(incorrect("A rolling series window spans between one pane and every pane of its range"));
        }
        Ok(Self { span, ..self })
    }

    /// The panes the range spans, empty ones included.
    pub fn count(&self) -> usize { self.cut.count() }

    /// The windows the range holds whole, empty ones included.
    pub fn windows(&self) -> usize { bucket_step::window_count(self.count(), self.span) }

    /// The range the panes cover, or `None` without a pane.
    pub fn range(&self) -> Option<(i64, i64)> {
        (self.count() > 0).then(|| (self.edge(0), self.edge(self.count())))
    }

    /// The start of pane `index`, or the range's end at `index == count()`.
    fn edge(&self, index: usize) -> i64 { self.cut.edge(index) }

    /// The pane holding `at`, or `None` outside the range.
    pub fn pane(&self, at: i64) -> Option<usize> { self.cut.pane(at) }
}

/// A number a series operator folds. Integers, doubles, and decimals stay
/// distinct so integer and decimal sums and extrema stay exact.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Number {
    Integer(i64),
    Float(f64),
    Decimal { scale: u8, unscaled: i128 },
}

impl Number {
    /// The number a sample holds: `None` for an absent, null or NaN field.
    pub fn of(value: Option<&Value>) -> Result<Option<Self>> {
        match value {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Float64(F64(x))) => Ok(bucket_step::float_sample(Self::Float(*x), x.is_nan())),
            Some(Value::Int64(n)) => Ok(Some(Self::Integer(*n))),
            Some(other) => Self::decimal(other).map(Some),
        }
    }

    fn decimal(value: &Value) -> Result<Self> {
        if let Value::Decimal { scale, unscaled } = value
            && bucket_step::decimal_fits(*scale, unscaled.unsigned_abs())
        {
            return Ok(Self::Decimal { scale: *scale, unscaled: *unscaled });
        }
        Err(incorrect("A series bucket measures a numeric field"))
    }

    pub(crate) fn as_f64(self) -> f64 {
        match self {
            Self::Integer(n) => n as f64,
            Self::Float(x) => x,
            Self::Decimal { scale, unscaled } => decimal_i128_to_f64(unscaled, scale),
        }
    }

    pub fn value(self) -> Value {
        match self {
            Self::Integer(n) => Value::Int64(n),
            Self::Float(x) => Value::Float64(F64(x)),
            Self::Decimal { scale, unscaled } => Value::Decimal { scale, unscaled },
        }
    }
}

#[cfg(feature = "execution")]
impl Number {
    fn is_decimal(self) -> bool {
        matches!(self, Self::Decimal { .. })
    }

    /// Numeric order: the SQL value order (`OrderKey`), exact across integers, decimals and doubles at every
    /// magnitude (an integer above 2^53 is never rounded through binary64, verified `scalar_order::int_float`), with
    /// `-0.0` equal to `0.0` and every NaN one value after `+inf`, so the order is total and transitive.
    fn compare(self, other: Self) -> Ordering {
        Direction::ASC_NULLS_LAST.compare_key(&self.order_key(), &other.order_key())
    }

    fn takes(self, best: Option<Self>, selection: Selection) -> bool {
        bucket_step::takes_extremum(best.map(|best| {
            let order = match selection {
                Selection::First | Selection::Last => Ordering::Equal,
                Selection::Min | Selection::Max => self.compare(best),
            };
            bucket_step::selects_later(selection, order == Ordering::Less, order == Ordering::Greater)
        }))
    }

    fn order_key(self) -> OrderKey<'static> {
        match self {
            Self::Integer(n) => OrderKey::Int(i128::from(n)),
            Self::Float(x) => OrderKey::Float(TotalF64::new(x)),
            Self::Decimal { scale, unscaled } => {
                OrderKey::Decimal { unscaled: DecimalCoeff::I128(unscaled), scale: i32::from(scale) }
            },
        }
    }
}

#[cfg(feature = "execution")]
#[derive(Clone, Debug)]
enum SumTerm {
    Linear(LinearSum),
    Decimal(Box<DecimalSum>),
}

#[cfg(feature = "execution")]
impl SumTerm {
    fn push(&mut self, number: Number) -> Result<()> {
        match (self, number) {
            (Self::Linear(sum), Number::Integer(n)) => sum.add_integer(n, 1),
            (Self::Linear(sum), Number::Float(x)) => sum.add_float(x, 1),
            (sum, Number::Decimal { scale, unscaled }) => sum.push_decimal(scale, unscaled),
            (Self::Decimal(_), Number::Integer(_) | Number::Float(_)) =>
                return Err(incorrect("A series bucket does not mix decimal and binary numbers in one field")),
        }
        Ok(())
    }

    fn push_decimal(&mut self, scale: u8, unscaled: i128) {
        match self {
            Self::Decimal(dec) => dec.add_decimal(unscaled, scale),
            Self::Linear(_) => {
                let mut dec = Box::new(DecimalSum::default());
                dec.add_decimal(unscaled, scale);
                *self = Self::Decimal(dec);
            }
        }
    }

    /// The sum's value, or its text where the measure is `exact`. An integer or decimal sum outside its domain finishes null
    /// beside a non-zero `Present`; the caller refuses it as an overflow, as it does for every typed sum.
    fn finish(self, exact: bool) -> Value {
        if exact {
            return self.exact_value();
        }
        match self {
            Self::Linear(sum) => crate::fresh_sum(sum.total()),
            Self::Decimal(dec) => dec.to_decimal_128()
                .map_or(Value::Null, |(unscaled, scale)| Value::Decimal { scale, unscaled }),
        }
    }

    fn exact_value(self) -> Value {
        let text = match self {
            Self::Linear(sum) => sum.exact_text(),
            Self::Decimal(dec) => dec.exact_text(),
        };
        text.map_or(Value::Null, Value::Utf8)
    }

    /// Add the sum of a later part. A part without a decimal is still linear, and holds nothing where another part has one.
    fn merge(&mut self, later: &Self) {
        match (self, later) {
            (Self::Linear(sum), Self::Linear(more)) => sum.merge(more),
            (Self::Decimal(sum), Self::Decimal(more)) => sum.merge(more),
            (Self::Decimal(_), Self::Linear(_)) => {},
            (sum, Self::Decimal(more)) => *sum = Self::Decimal(more.clone()),
        }
    }
}

#[cfg(feature = "execution")]
fn count_value(count: u64) -> Value {
    i64::try_from(count).map_or(Value::Null, Value::Int64)
}

#[cfg(feature = "execution")]
fn improve(best: &mut Option<Number>, number: Option<Number>, selection: Selection) {
    if let Some(number) = number && number.takes(*best, selection) { *best = Some(number); }
}

#[cfg(feature = "execution")]
#[derive(Clone, Debug)]
enum Term {
    Count(u64),
    Present(u64),
    Sum(SumTerm),
    Squares(LinearSum),
    Select(Selection, Option<Number>),
}

#[cfg(feature = "execution")]
impl Term {
    fn empty(measure: &SeriesMeasure) -> Self {
        match accumulation(measure) {
            Accumulation::Count => Self::Count(0),
            Accumulation::Present => Self::Present(0),
            Accumulation::Sum => Self::Sum(SumTerm::Linear(LinearSum::default())),
            Accumulation::Squares => Self::Squares(LinearSum::default()),
            Accumulation::Select(selection) => Self::Select(selection, None),
        }
    }

    fn push(&mut self, number: Option<Number>) -> Result<()> {
        match number {
            Some(number) => self.push_number(number)?,
            None => if let Self::Count(count) = self { *count += 1; },
        }
        Ok(())
    }

    fn push_number(&mut self, number: Number) -> Result<()> {
        match self {
            Self::Count(count) | Self::Present(count) => *count += 1,
            Self::Sum(sum) => sum.push(number)?,
            Self::Squares(sum) => { let x = number.as_f64(); sum.add_float(x * x, 1); },
            Self::Select(selection, best) => improve(best, Some(number), *selection),
        }
        Ok(())
    }

    fn finish(self, measure: &SeriesMeasure) -> Value {
        match self {
            Self::Count(count) | Self::Present(count) => count_value(count),
            Self::Sum(sum) => sum.finish(measure.is_exact()),
            Self::Squares(sum) => SumTerm::Linear(sum).finish(measure.is_exact()),
            Self::Select(_, number) => number.map_or(Value::Null, Number::value),
        }
    }

    /// The earlier part stands on an extremum tie.
    fn merge(&mut self, later: &Self) -> Result<()> {
        match (self, later) {
            (Self::Count(count), Self::Count(more)) | (Self::Present(count), Self::Present(more)) => *count += more,
            (Self::Sum(sum), Self::Sum(more)) => sum.merge(more),
            (Self::Squares(sum), Self::Squares(more)) => sum.merge(more),
            (Self::Select(selection, best), Self::Select(_, number)) => improve(best, *number, *selection),
            _ => return Err(incorrect("A series window requires matching measures")),
        }
        Ok(())
    }

    /// Heap bytes beyond the inline term: a sum's exact floating or decimal state.
    fn held(&self) -> usize {
        match self {
            Self::Sum(SumTerm::Linear(sum)) | Self::Squares(sum) => sum.retained_bytes(),
            Self::Sum(SumTerm::Decimal(_)) => size_of::<DecimalSum>(),
            Self::Count(_) | Self::Present(_) | Self::Select(..) => 0,
        }
    }

    /// Heap bytes that pushing `number` allocates.
    fn growth(&self, number: Option<Number>) -> usize {
        match (self, number) {
            (Self::Sum(SumTerm::Linear(_)), Some(Number::Float(_))) | (Self::Squares(_), Some(_)) =>
                bucket_step::first_bytes(self.held(), size_of::<ExactSum>()),
            (Self::Sum(SumTerm::Linear(_)), Some(Number::Decimal { .. })) => bucket_step::first_bytes(self.held(), size_of::<DecimalSum>()),
            _ => 0,
        }
    }
}

#[cfg(feature = "execution")]
/// One measure vector: a pane's, or several consecutive panes' merged.
type State = Vec<Term>;

#[cfg(feature = "execution")]
fn state_bytes(state: &[Term]) -> u64 {
    (size_of_val(state) + state.iter().map(Term::held).sum::<usize>()) as u64
}

#[cfg(feature = "execution")]
fn copied(state: &[Term], memory: &mut impl Admission) -> Result<State> {
    memory.charge(state_bytes(state))?;
    Ok(state.to_vec())
}

#[cfg(feature = "execution")]
/// Merge the `later` part of a window into its `earlier` part.
fn absorb(earlier: &mut [Term], later: &[Term], memory: &mut impl Admission) -> Result<()> {
    let growth = earlier.iter().zip(later).map(|(earlier, later)| bucket_step::first_bytes(earlier.held(), later.held())).sum::<usize>();
    memory.charge(growth as u64)?;
    for (earlier, later) in earlier.iter_mut().zip(later) {
        earlier.merge(later)?;
    }
    Ok(())
}

#[cfg(feature = "execution")]
/// One non-empty window: its start and its measures, in the order they were asked.
#[derive(Clone, Debug, PartialEq)]
pub struct Bucket {
    pub start: i64,
    pub measures: Vec<Value>,
}

#[cfg(feature = "execution")]
struct Pane {
    index: usize,
    state: State,
}

#[cfg(feature = "execution")]
impl Pane {
    fn push_numbers(&mut self, kinds: &mut [Option<bool>], numbers: Vec<Option<Number>>) -> Result<()> {
        for ((term, seen), number) in self.state.iter_mut().zip(kinds).zip(numbers) {
            *seen = bucket_step::observed_kind(*seen, number.map(Number::is_decimal));
            term.push(number)?;
        }
        Ok(())
    }

    /// The bytes charged for the pane and its state.
    fn held_bytes(&self) -> u64 {
        bucket_step::pane_charge(PANE_BYTES, self.state.len(), size_of::<Term>(), self.state.iter().map(Term::held).sum())
    }
}

#[cfg(feature = "execution")]
/// The fold of one range. Push each visible sample once, in strictly ascending instant order.
pub struct BucketFold<'a> {
    panes: Panes,
    measures: &'a [SeriesMeasure],
    /// Per-measure decimal discipline (`Some(true)` = decimal, `Some(false)` = binary int/float).
    seen_decimal: Vec<Option<bool>>,
    /// The non-empty panes, ascending.
    folded: Vec<Pane>,
    latest: Option<i64>,
    samples: u64,
}

#[cfg(feature = "execution")]
impl<'a> BucketFold<'a> {
    pub fn new(panes: Panes, measures: &'a [SeriesMeasure]) -> Self {
        Self { panes, measures, seen_decimal: vec![None; measures.len()], folded: Vec::new(), latest: None, samples: 0 }
    }

    /// Fold the sample at `at` with its `fields`. A sample outside the range, at or before the previous sample, with a
    /// non-numeric measured field, or past the memory the caller admits refuses and changes nothing: no partial window
    /// is ever answered.
    pub fn push(&mut self, at: i64, fields: &BTreeMap<String, Value>, memory: &mut impl Admission) -> Result<()> {
        self.fold(at, |field| Number::of(fields.get(field)), memory)
    }

    /// Fold one sample of a frame, under the rules of [`Self::push`]. A measured field the frame does not carry is a
    /// sample without that field, never a zero.
    pub fn push_sample(&mut self, sample: &Sample<'_>, memory: &mut impl Admission) -> Result<()> {
        self.fold(sample.at(), |field| Ok(sample.number(field).map(Number::Float)), memory)
    }

    fn fold(
        &mut self, at: i64, number: impl Fn(&str) -> Result<Option<Number>>, memory: &mut impl Admission,
    ) -> Result<()> {
        let index = self.panes.pane(at).ok_or_else(|| incorrect("A series sample lies outside its window"))?;
        if !bucket_step::follows(self.latest, at) {
            return Err(incorrect("A series bucket fold takes each instant once, ascending"));
        }
        let numbers = self.measures.iter()
            .map(|measure| measure.field().map_or(Ok(None), &number))
            .collect::<Result<Vec<_>>>()?;
        self.require_unmixed(&numbers)?;
        self.charge_sample(index, &numbers, memory)?;
        let pane = self.folded.last_mut().ok_or_else(|| incorrect("A sample needs a charged pane"))?;
        pane.push_numbers(&mut self.seen_decimal, numbers)?;
        self.latest = Some(at);
        self.samples += 1;
        Ok(())
    }

    /// Refuses a sample that puts decimal and binary numbers in one field.
    fn require_unmixed(&self, numbers: &[Option<Number>]) -> Result<()> {
        for (seen, number) in self.seen_decimal.iter().zip(numbers) {
            if bucket_step::mixes(*seen, number.map(Number::is_decimal)) {
                return Err(incorrect("A series bucket does not mix decimal and binary numbers in one field"));
            }
        }
        Ok(())
    }

    /// Charges what the sample's `numbers` add to pane `index`, and begins that pane if they are its first.
    fn charge_sample(&mut self, index: usize, numbers: &[Option<Number>], memory: &mut impl Admission) -> Result<()> {
        if bucket_step::opens_pane(self.folded.last().map(|pane| pane.index), index) {
            let empty = self.measures.iter().map(Term::empty);
            let growth = empty.clone().zip(numbers).map(|(term, number)| term.growth(*number)).sum::<usize>();
            memory.charge(bucket_step::pane_charge(PANE_BYTES, self.measures.len(), size_of::<Term>(), growth))?;
            self.folded.push(Pane { index, state: empty.collect() });
        } else if let Some(Pane { state, .. }) = self.folded.last() {
            memory.charge(state.iter().zip(numbers).map(|(term, number)| term.growth(*number)).sum::<usize>() as u64)?;
        }
        Ok(())
    }

    /// The samples folded so far: the work the fold did, whatever the number of windows.
    pub fn samples(&self) -> u64 { self.samples }

    /// The bytes charged for the folded panes.
    pub(crate) fn held_bytes(&self) -> u64 { self.folded.iter().map(Pane::held_bytes).sum() }

    /// Drops the fold without an answer, and releases what it charged to `memory`.
    pub fn release(self, memory: &mut impl Admission) { memory.release(self.held_bytes()); }

    /// The non-empty windows, ascending by start. The fold's own state is released; the answer stays charged. A refusal
    /// releases both.
    pub fn finish(self, memory: &mut impl Admission) -> Result<Vec<Bucket>> {
        let mut pending = Pending::adopt(memory, self.held_bytes());
        let answer = if self.panes.span == 1 { self.finish_tumbling(&mut pending) } else { self.finish_rolling(&mut pending) }?;
        pending.retain();
        Ok(answer)
    }

    /// The windows of one pane each.
    fn finish_tumbling(self, memory: &mut impl Admission) -> Result<Vec<Bucket>> {
        let Self { panes, measures, folded, .. } = self;
        let mut answer = Vec::new();
        for Pane { index, state } in folded {
            push_answer(&mut answer, panes.edge(index), state, measures, memory)?;
            memory.release(PANE_BYTES);
        }
        Ok(answer)
    }

    /// The windows of several panes each.
    fn finish_rolling(self, memory: &mut impl Admission) -> Result<Vec<Bucket>> {
        let Self { panes, measures, folded, .. } = self;
        let mut answer = Vec::new();
        let scratch = bucket_step::stacks_charge(folded.len(), PANE_BYTES);
        memory.charge(scratch)?;
        let mut window = Rolling { older: Vec::with_capacity(folded.len()), entered: Vec::with_capacity(folded.len()), newer: None };
        let mut waiting = folded.into_iter().peekable();
        for start in 0..panes.windows() {
            while let Some(pane) = waiting.next_if(|pane| bucket_step::enters(pane.index, start, panes.span)) {
                window.enter(pane, memory)?;
            }
            window.leave(start, memory)?;
            if let Some(state) = window.merged(memory)? {
                push_answer(&mut answer, panes.edge(start), state, measures, memory)?;
            }
        }
        memory.release(scratch + window.held());
        Ok(answer)
    }
}

#[cfg(feature = "execution")]
/// The non-empty panes of one rolling window, as a queue of two stacks. `older` holds, oldest pane last, each pane merged with
/// every later pane of the stack; `newer` is the merge of the panes in `entered`, which came since. A window is the oldest entry
/// merged with `newer`, so each pane is merged a bounded number of times whatever the span, and none is ever taken back out of a
/// sum.
struct Rolling {
    older: Vec<Pane>,
    entered: Vec<Pane>,
    newer: Option<State>,
}

#[cfg(feature = "execution")]
impl Rolling {
    fn enter(&mut self, pane: Pane, memory: &mut impl Admission) -> Result<()> {
        match &mut self.newer {
            Some(newer) => absorb(newer, &pane.state, memory)?,
            None => self.newer = Some(copied(&pane.state, memory)?),
        }
        self.entered.push(pane);
        Ok(())
    }

    /// Drops the panes before the window that starts at `start`.
    fn leave(&mut self, start: usize, memory: &mut impl Admission) -> Result<()> {
        while bucket_step::left_behind(self.older.last().or(self.entered.first()).map(|oldest| oldest.index), start) {
            if self.older.is_empty() { self.turn(memory)?; }
            if let Some(left) = self.older.pop() { memory.release(left.held_bytes()); }
        }
        Ok(())
    }

    /// Moves the panes that entered to the empty stack of the older ones.
    fn turn(&mut self, memory: &mut impl Admission) -> Result<()> {
        for mut pane in self.entered.drain(..).rev() {
            if let Some(next) = self.older.last() { absorb(&mut pane.state, &next.state, memory)?; }
            self.older.push(pane);
        }
        if let Some(merged) = self.newer.take() { memory.release(state_bytes(&merged)); }
        Ok(())
    }

    /// The state of the whole window, or `None` where it holds no sample.
    fn merged(&self, memory: &mut impl Admission) -> Result<Option<State>> {
        match (self.older.last(), &self.newer) {
            (None, None) => Ok(None),
            (Some(older), None) => copied(&older.state, memory).map(Some),
            (None, Some(newer)) => copied(newer, memory).map(Some),
            (Some(older), Some(newer)) => {
                let mut state = copied(&older.state, memory)?;
                absorb(&mut state, newer, memory)?;
                Ok(Some(state))
            },
        }
    }

    /// The bytes still charged for the panes and their states.
    fn held(&self) -> u64 {
        let panes = self.older.iter().chain(&self.entered).map(Pane::held_bytes).sum::<u64>();
        panes + self.newer.as_deref().map_or(0, state_bytes)
    }
}

#[cfg(feature = "execution")]
const PANE_BYTES: u64 = size_of::<Pane>() as u64;

#[cfg(feature = "execution")]
/// Answer one window from its merged state, and release that state.
fn push_answer(
    answer: &mut Vec<Bucket>, start: i64, state: State, measures: &[SeriesMeasure], memory: &mut impl Admission,
) -> Result<()> {
    // An exact sum's text is charged at its bound before it is built, and the excess is returned.
    let texts = measures.iter().filter(|measure| measure.is_exact()).count() * EXACT_TEXT_BYTES;
    memory.charge(bucket_step::answer_charge(size_of::<Bucket>(), state.len(), size_of::<Value>(), texts))?;
    let held = state_bytes(&state);
    let measures: Vec<Value> = state.into_iter().zip(measures).map(|(term, measure)| term.finish(measure)).collect();
    let written = measures.iter().map(|value| if let Value::Utf8(text) = value { text.len() } else { 0 }).sum::<usize>();
    answer.push(Bucket { start, measures });
    memory.release(bucket_step::answer_release(held, texts, written));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000_000;
    const HOUR: i64 = 60 * MINUTE;

    #[derive(Default)]
    struct Ledger { charged: u64, peak: u64, limit: Option<u64>, ceiling: Option<u64> }

    impl Admission for Ledger {
        fn admit(&mut self, bytes: u64) -> Result<()> {
            let next = self.charged + bytes;
            if self.limit.is_some_and(|limit| next > limit) { return Err(rtdb_budget::admission::over_allowance()); }
            self.charged = next;
            self.peak = self.peak.max(next);
            Ok(())
        }
        fn charged(&self) -> u64 { self.charged }
        fn release(&mut self, bytes: u64) {
            assert!(bytes <= self.charged, "released more than was charged");
            self.charged -= bytes;
        }
        fn ceiling(&mut self) -> &mut Option<u64> { &mut self.ceiling }
    }

    fn float(x: f64) -> Value { Value::Float64(F64(x)) }

    /// Control for the extremum order: a NaN no longer ties with every number (which broke transitivity:
    /// 1 = NaN = 2 but 1 < 2), and the zeros stay one value.
    #[test]
    fn number_order_is_total_with_nan_last_and_zeros_equal() {
        let nan = Number::Float(f64::NAN);
        for number in [Number::Integer(1), Number::Float(2.0), Number::Float(f64::INFINITY),
            Number::Decimal { scale: 1, unscaled: 25 }] {
            assert_eq!(number.compare(nan), Ordering::Less);
            assert_eq!(nan.compare(number), Ordering::Greater);
        }
        assert_eq!(nan.compare(Number::Float(-f64::NAN)), Ordering::Equal);
        assert_eq!(Number::Float(-0.0).compare(Number::Float(0.0)), Ordering::Equal);
        assert_eq!(Number::Float(-0.0).compare(Number::Integer(0)), Ordering::Equal);
        assert_eq!(Number::Integer(1).compare(Number::Float(1.5)), Ordering::Less);
    }

    /// Control for the exact mixed order: 2^53 + 1 rounds to the double 2^53, so a comparison through f64 ties them.
    #[test]
    fn an_integer_above_2_53_is_never_rounded_to_a_double() {
        let above = (1_i64 << 53) + 1;
        assert_eq!(above as f64, (1_i64 << 53) as f64);
        assert_eq!(Number::Integer(above).compare(Number::Float((1_i64 << 53) as f64)), Ordering::Greater);
        assert_eq!(Number::Integer(1 << 53).compare(Number::Float((1_i64 << 53) as f64)), Ordering::Equal);
        assert_eq!(Number::Integer(i64::MAX).compare(Number::Float(i64::MAX as f64)), Ordering::Less);
        assert_eq!(Number::Decimal { scale: 0, unscaled: i128::from(above) }.compare(Number::Integer(above)), Ordering::Equal);
    }

    fn sample(x: Value) -> BTreeMap<String, Value> { BTreeMap::from([("c".to_string(), x)]) }

    fn all() -> Vec<SeriesMeasure> {
        let c = || "c".to_string();
        vec![
            SeriesMeasure::Count, SeriesMeasure::Present(c()), SeriesMeasure::Sum(c()), SeriesMeasure::SumSquares(c()),
            SeriesMeasure::Min(c()), SeriesMeasure::Max(c()), SeriesMeasure::First(c()), SeriesMeasure::Last(c()),
        ]
    }

    /// The fold of the samples inside the range. Everything but the answer is released.
    fn fold(panes: &Panes, samples: &[(i64, Value)]) -> Vec<Bucket> {
        let measures = all();
        let mut memory = Ledger::default();
        let mut fold = BucketFold::new(panes.clone(), &measures);
        for (at, value) in samples {
            if panes.pane(*at).is_some() { fold.push(*at, &sample(value.clone()), &mut memory).unwrap(); }
        }
        let answer = fold.finish(&mut memory).unwrap();
        let row = size_of::<Bucket>() + measures.len() * size_of::<Value>();
        assert_eq!(memory.charged, (answer.len() * row) as u64);
        answer
    }

    /// Bit equality: `-0.0`, `0.0` and every rounding are distinguished.
    fn bits(buckets: &[Bucket]) -> Vec<(i64, Vec<(u8, u64)>)> {
        buckets.iter().map(|bucket| (bucket.start, bucket.measures.iter().map(|value| match value {
            Value::Null => (0, 0),
            Value::Int64(n) => (1, *n as u64),
            Value::Float64(F64(x)) => (2, x.to_bits()),
            other => panic!("a number or null, not {other:?}"),
        }).collect())).collect()
    }

    /// Each window folded alone from its own samples, as one pane: the definition a rolling fold must equal.
    fn alone(starts: &[i64], width: i64, samples: &[(i64, Value)]) -> Vec<Bucket> {
        starts.iter().flat_map(|start| fold(&Panes::edges(vec![*start, start + width]).unwrap(), samples)).collect()
    }

    /// Irregular samples whose sums cancel, with null, NaN, signed zeros, gaps and pane edges.
    fn rough() -> Vec<(i64, Value)> {
        let values = [1e16, 1.0, -1e16, 0.1, f64::NAN, -0.0, 0.0, 3.5e-300, 0.2, -7.25];
        (0..200_i64).filter(|i| i % 17 != 3 && !(60..90).contains(i)).map(|i| {
            let at = i * 20_000_000 + (i % 3) * 7;
            (at, if i % 11 == 5 { Value::Null } else { float(values[(i as usize * 7) % values.len()]) })
        }).collect()
    }

    #[test]
    fn an_edge_sample_belongs_to_the_later_bucket_and_gaps_are_absent() {
        let panes = Panes::every(0, 4 * MINUTE, MINUTE, 0).unwrap();
        // Minute 2 is a gap; minute 3 holds a sample without the field.
        let buckets = fold(&panes, &[(MINUTE - 1, float(1.0)), (MINUTE, float(2.0)), (3 * MINUTE, Value::Null)]);
        assert_eq!(buckets.iter().map(|bucket| bucket.start).collect::<Vec<_>>(), vec![0, MINUTE, 3 * MINUTE]);
        assert_eq!(buckets[0].measures[..3], [Value::Int64(1), Value::Int64(1), float(1.0)]);
        assert_eq!(buckets[1].measures[..3], [Value::Int64(1), Value::Int64(1), float(2.0)]);
        // A sample without the field counts, and measures nothing: its sum is null, not zero.
        assert_eq!(buckets[2].measures, vec![Value::Int64(1), Value::Int64(0), Value::Null, Value::Null,
            Value::Null, Value::Null, Value::Null, Value::Null]);
    }

    #[test]
    fn a_bucket_of_zeros_is_not_a_gap() {
        let panes = Panes::every(0, 2 * MINUTE, MINUTE, 0).unwrap();
        let buckets = fold(&panes, &[(5, float(0.0)), (6, float(-0.0))]);
        assert_eq!(buckets.len(), 1);
        assert_eq!(buckets[0].measures[..3], [Value::Int64(2), Value::Int64(2), float(0.0)]);
    }

    #[test]
    fn the_range_is_aligned_bounded_and_half_open() {
        assert!(Panes::every(1, MINUTE, MINUTE, 0).is_err());
        assert!(Panes::every(0, MINUTE, 0, 0).is_err());
        assert!(Panes::every(0, MINUTE, -1, 0).is_err());
        assert!(Panes::every(MINUTE, 0, MINUTE, 0).is_err());
        assert!(Panes::every(0, 8192 * MINUTE, MINUTE, 0).is_ok());
        assert!(Panes::every(0, 8193 * MINUTE, MINUTE, 0).is_err());
        assert!(Panes::every(-i64::MAX, i64::MAX, i64::MAX, 0).is_ok_and(|panes| panes.range() == Some((-i64::MAX, i64::MAX))));
        let panes = Panes::every(0, MINUTE, MINUTE, 0).unwrap();
        assert_eq!((panes.pane(-1), panes.pane(0), panes.pane(MINUTE)), (None, Some(0), None));
        let measures = all();
        let mut memory = Ledger::default();
        let mut fold = BucketFold::new(panes, &measures);
        assert!(fold.push(MINUTE, &sample(float(1.0)), &mut memory).is_err());
        fold.push(5, &sample(float(1.0)), &mut memory).unwrap();
        // The resolution keeps one sample per instant, ascending.
        assert!(fold.push(5, &sample(float(2.0)), &mut memory).is_err());
        assert!(fold.push(4, &sample(float(2.0)), &mut memory).is_err());
        assert!(fold.push(6, &sample(Value::Utf8("hot".into())), &mut memory).is_err());
        assert_eq!(fold.samples(), 1);
    }

    #[test]
    fn an_origin_shifts_every_edge_on_both_sides_of_the_epoch() {
        for origin in [-25 * MINUTE, 15 * MINUTE - 3 * HOUR, 15 * MINUTE + 40 * HOUR] {
            let shift = origin.rem_euclid(HOUR);
            let panes = Panes::every(shift - 2 * HOUR, shift + HOUR, HOUR, origin).unwrap();
            assert_eq!(panes.pane(shift - HOUR - 1), Some(0));
            assert_eq!(panes.pane(shift - HOUR), Some(1));
            assert_eq!(panes.pane(shift - 1), Some(1));
            assert_eq!(panes.pane(shift), Some(2));
            assert!(Panes::every(0, HOUR, HOUR, origin).is_err());
        }
    }

    #[test]
    fn explicit_edges_hold_short_long_and_clipped_panes() {
        // A clipped first bucket, then local days of 23 and 25 hours.
        let edges = vec![-5 * HOUR, 0, 23 * HOUR, 48 * HOUR];
        let panes = Panes::edges(edges.clone()).unwrap();
        let samples: Vec<_> = [-5 * HOUR - 1, -5 * HOUR, -1, 0, 23 * HOUR - 1, 23 * HOUR, 48 * HOUR - 1, 48 * HOUR].map(|at| (at, float(1.0))).into();
        let buckets = fold(&panes, &samples);
        assert_eq!(buckets.iter().map(|bucket| (bucket.start, bucket.measures[0].clone())).collect::<Vec<_>>(),
            vec![(-5 * HOUR, Value::Int64(2)), (0, Value::Int64(2)), (23 * HOUR, Value::Int64(2))]);
        // The last two local days roll as 48 hours, whatever each one lasts.
        let rolled = fold(&Panes::edges(edges).unwrap().rolling(2).unwrap(), &samples);
        assert_eq!(rolled.iter().map(|bucket| (bucket.start, bucket.measures[0].clone())).collect::<Vec<_>>(),
            vec![(-5 * HOUR, Value::Int64(4)), (0, Value::Int64(4))]);
        assert!(Panes::edges(vec![0]).is_err());
        assert!(Panes::edges(vec![0, 0]).is_err());
        assert!(Panes::edges(vec![0, 2, 1]).is_err());
        assert!(Panes::edges((0..8193).collect()).is_ok());
        assert!(Panes::edges((0..8194).collect()).is_err());
    }

    #[test]
    fn nan_is_absent_sums_are_exact_and_ties_keep_the_earliest_sample() {
        let panes = Panes::every(0, MINUTE, MINUTE, 0).unwrap();
        let samples: Vec<_> = [(1, 1e16), (2, f64::NAN), (3, 1.0), (4, -1e16), (5, -0.0), (6, 0.0)].map(|(at, x)| (at, float(x))).into();
        let bucket = &fold(&panes, &samples)[0];
        assert_eq!(bucket.measures[0], Value::Int64(6));
        assert_eq!(bucket.measures[1], Value::Int64(5));
        // A left-to-right double sum would answer 0.0; the exact sum rounded once is 1.0.
        assert_eq!(bucket.measures[2], float(1.0));
        assert_eq!(bucket.measures[4], float(-1e16));
        assert_eq!(bucket.measures[5], float(1e16));
        assert_eq!(bucket.measures[6], float(1e16));
        assert_eq!(bucket.measures[7], float(0.0));
        // `-0.0` and `0.0` tie as an extremum: the earlier sample's stands, also when the tie spans two panes.
        for panes in [panes, Panes::every(0, 2, 1, 0).unwrap().rolling(2).unwrap()] {
            let Value::Float64(F64(min)) = fold(&panes, &[(0, float(-0.0)), (1, float(0.0))])[0].measures[4] else { panic!("a double") };
            assert!(min.is_sign_negative());
        }
    }

    #[test]
    fn an_integer_sum_past_int64_finishes_null_beside_its_present_count() {
        let samples = [(0, Value::Int64(i64::MAX)), (1, Value::Int64(1)), (2, Value::Int64(-1))];
        let rolled = fold(&Panes::every(0, 3, 1, 0).unwrap().rolling(2).unwrap(), &samples);
        assert_eq!(rolled[0].measures[1..3], [Value::Int64(2), Value::Null]);
        // The overflowing sample left: the next window is exact again.
        assert_eq!(rolled[1].measures[1..3], [Value::Int64(2), Value::Int64(0)]);
    }

    #[test]
    fn a_rolling_window_equals_its_own_samples_folded_alone_at_every_span() {
        let samples = rough();
        for span in [1_usize, 2, 3, 7, 64, 67] {
            let panes = Panes::every(0, 67 * MINUTE, MINUTE, 0).unwrap().rolling(span).unwrap();
            assert_eq!(panes.windows(), 68 - span);
            let starts: Vec<i64> = (0..panes.windows() as i64).map(|i| i * MINUTE).collect();
            assert_eq!(bits(&fold(&panes, &samples)), bits(&alone(&starts, span as i64 * MINUTE, &samples)), "span {span}");
        }
    }

    #[test]
    fn a_float_that_cancelled_and_an_infinity_leave_nothing_behind() {
        let samples: Vec<_> = [1e16, 1.0, -1e16, 1.0, f64::INFINITY, 2.0, f64::NEG_INFINITY, 3.0, 4.0]
            .into_iter().enumerate().map(|(at, x)| (at as i64, float(x))).collect();
        let rolled = fold(&Panes::every(0, 9, 1, 0).unwrap().rolling(3).unwrap(), &samples);
        let sums: Vec<_> = rolled.iter().map(|bucket| {
            let Value::Float64(F64(sum)) = bucket.measures[2] else { panic!("a double") };
            sum
        }).collect();
        assert_eq!(sums[..2], [1.0, 2.0 - 1e16]);
        assert_eq!(sums[2..4], [f64::INFINITY, f64::INFINITY]);
        assert!(sums[4].is_nan());
        assert_eq!(sums[5], f64::NEG_INFINITY);
        assert_eq!(sums[6], f64::NEG_INFINITY);
        // Window 7 would need pane 9: the range does not hold it, so it is not answered.
        assert_eq!(sums.len(), 7);
        let after = fold(&Panes::every(4, 9, 1, 0).unwrap().rolling(2).unwrap(), &samples);
        assert_eq!(after[3].measures[2], float(7.0));
    }

    #[test]
    fn a_split_at_any_edge_that_reads_the_other_panes_again_answers_the_whole() {
        let samples = rough();
        let span = 5_i64;
        let read = |from: i64, to: i64| fold(&Panes::every(from * MINUTE, to * MINUTE, MINUTE, 0).unwrap().rolling(span as usize).unwrap(), &samples);
        let whole = bits(&read(0, 67));
        for cut in 1..=62 {
            // The first read answers the windows starting before `cut`, the second those from it.
            let mut parts = bits(&read(0, cut + span - 1));
            parts.extend(bits(&read(cut, 67)));
            assert_eq!(parts, whole, "cut {cut}");
        }
    }

    #[test]
    fn a_late_correction_changes_exactly_the_windows_that_hold_its_instant() {
        let samples = rough();
        let panes = Panes::every(0, 67 * MINUTE, MINUTE, 0).unwrap().rolling(4).unwrap();
        let before = fold(&panes, &samples);
        let mut corrected = samples.clone();
        let at = corrected[40].0;
        corrected[40].1 = float(1e9);
        let after = fold(&panes, &corrected);
        let changed: Vec<i64> = before.iter().zip(&after).filter(|(a, b)| bits(std::slice::from_ref(*a)) != bits(std::slice::from_ref(*b)))
            .map(|(a, _)| a.start).collect();
        let pane = at - at.rem_euclid(MINUTE);
        assert_eq!(changed, (0..4).rev().map(|back| pane - back * MINUTE).filter(|start| *start >= 0).collect::<Vec<_>>());
        // Retracting it is the fold without it.
        let retracted: Vec<_> = samples.iter().filter(|(instant, _)| *instant != at).cloned().collect();
        assert_eq!(bits(&fold(&panes, &retracted)), bits(&alone(&(0..64).map(|i| i * MINUTE).collect::<Vec<_>>(), 4 * MINUTE, &retracted)));
    }

    fn exact(measures: &[SeriesMeasure], panes: &Panes, samples: &[(i64, Value)]) -> Vec<Bucket> {
        let mut memory = Ledger::default();
        let mut fold = BucketFold::new(panes.clone(), measures);
        for (at, value) in samples {
            if panes.pane(*at).is_some() { fold.push(*at, &sample(value.clone()), &mut memory).unwrap(); }
        }
        let answer = fold.finish(&mut memory).unwrap();
        let texts = answer.iter().flat_map(|bucket| &bucket.measures)
            .map(|value| if let Value::Utf8(text) = value { text.len() } else { 0 }).sum::<usize>();
        assert_eq!(memory.charged, (answer.len() * (size_of::<Bucket>() + measures.len() * size_of::<Value>()) + texts) as u64);
        answer
    }

    #[test]
    fn exact_sums_compose_where_rounded_sums_do_not() {
        let measures = [SeriesMeasure::ExactSum("c".into()), SeriesMeasure::ExactSumSquares("c".into()), SeriesMeasure::Sum("c".into())];
        let panes = || Panes::every(0, 4, 1, 0).unwrap();
        let samples = [(0, float(1e16)), (1, float(1.0)), (2, float(-1e16)), (3, Value::Null)];
        let apart = exact(&measures, &panes(), &samples);
        let whole = exact(&measures, &panes().rolling(4).unwrap(), &samples);
        assert_eq!(whole[0].measures[0], Value::Utf8("1@0".into()));
        assert_eq!(whole[0].measures[2], float(1.0));
        // 1e16 is 5^16 * 2^16: the parts name the same exact integers the whole adds.
        assert_eq!(apart[0].measures[0], Value::Utf8("2386f26fc1@16".into()));
        assert_eq!(apart[2].measures[0], Value::Utf8("-2386f26fc1@16".into()));
        // A sample without the field measures nothing, which is not the sum zero.
        assert_eq!(apart[3].measures, vec![Value::Null, Value::Null, Value::Null]);
    }

    #[test]
    fn an_exact_sum_past_every_number_range_still_answers() {
        let measures = [SeriesMeasure::ExactSum("c".into()), SeriesMeasure::ExactSumSquares("c".into())];
        let panes = Panes::every(0, 2, 2, 0).unwrap();
        assert_eq!(exact(&measures, &panes, &[(0, Value::Int64(i64::MAX)), (1, Value::Int64(i64::MAX))])[0].measures[0],
            Value::Utf8("7fffffffffffffff@1".into()));
        let past = exact(&measures, &panes, &[(0, float(2f64.powi(1023))), (1, float(2f64.powi(1023)))]);
        assert_eq!(past[0].measures, vec![Value::Utf8("1@1024".into()), Value::Utf8("inf".into())]);
    }

    #[test]
    fn every_measured_field_keeps_its_own_count() {
        let field = |name: &str| name.to_string();
        let measures = [SeriesMeasure::Count, SeriesMeasure::Present(field("a")), SeriesMeasure::Sum(field("a")),
            SeriesMeasure::Present(field("b")), SeriesMeasure::Sum(field("b"))];
        let both = |a: Value, b: Value| BTreeMap::from([(field("a"), a), (field("b"), b)]);
        let mut memory = Ledger::default();
        let mut fold = BucketFold::new(Panes::every(0, 3, 1, 0).unwrap().rolling(2).unwrap(), &measures);
        fold.push(0, &both(float(1.0), Value::Null), &mut memory).unwrap();
        fold.push(1, &both(float(f64::NAN), float(5.0)), &mut memory).unwrap();
        fold.push(2, &both(Value::Null, float(7.0)), &mut memory).unwrap();
        let answer = fold.finish(&mut memory).unwrap();
        assert_eq!(answer[0].measures, vec![Value::Int64(2), Value::Int64(1), float(1.0), Value::Int64(1), float(5.0)]);
        assert_eq!(answer[1].measures, vec![Value::Int64(2), Value::Int64(0), Value::Null, Value::Int64(2), float(12.0)]);
    }

    #[test]
    fn a_window_spans_at_least_one_pane_and_at_most_its_range() {
        let panes = || Panes::every(0, 3 * MINUTE, MINUTE, 0).unwrap();
        assert!(panes().rolling(0).is_err());
        assert!(panes().rolling(4).is_err());
        assert_eq!(panes().rolling(3).unwrap().windows(), 1);
        let empty = Panes::every(0, 0, MINUTE, 0).unwrap();
        assert_eq!((empty.windows(), empty.range()), (0, None));
        assert!(fold(&empty, &rough()).is_empty());
        assert!(fold(&panes().rolling(2).unwrap(), &[]).is_empty());
    }

    #[test]
    fn state_past_the_admission_refuses_before_it_changes_the_fold() {
        let measures = all();
        let mut memory = Ledger::default();
        let mut fold = BucketFold::new(Panes::every(0, 3, 1, 0).unwrap().rolling(2).unwrap(), &measures);
        fold.push(0, &sample(Value::Int64(1)), &mut memory).unwrap();
        let first = memory.charged;
        memory.limit = Some(first);
        assert!(fold.push(1, &sample(Value::Int64(2)), &mut memory).is_err());
        assert_eq!((memory.charged, fold.samples()), (first, 1));
        // The refused instant is not recorded as folded: it is admitted once there is room.
        memory.limit = None;
        fold.push(1, &sample(Value::Int64(2)), &mut memory).unwrap();
        memory.limit = Some(memory.charged);
        assert!(fold.finish(&mut memory).is_err());
        assert_eq!(memory.charged, 0);
    }

    /// (Unrun.)
    #[test]
    fn a_fold_dropped_after_a_refused_sample_releases_all_its_panes_and_nothing_of_the_account() {
        let measures = all();
        let mut memory = Ledger { charged: 17, ..Default::default() };
        let mut fold = BucketFold::new(Panes::every(0, 4, 1, 0).unwrap(), &measures);
        for at in 0..3 { fold.push(at, &sample(float(0.5)), &mut memory).unwrap(); }
        assert!(memory.charged > 17);
        assert!(fold.push(2, &sample(float(0.5)), &mut memory).is_err());
        fold.release(&mut memory);
        assert_eq!(memory.charged, 17);
    }

    /// (Unrun.)
    #[test]
    fn a_refused_answer_returns_the_state_of_the_fold_and_nothing_of_the_account() {
        let measures = [SeriesMeasure::Sum("c".into()), SeriesMeasure::ExactSum("c".into())];
        for span in [1, 2, 3] {
            let mut refused = false;
            for room in (0..).step_by(8) {
                let mut memory = Ledger { charged: 17, ..Default::default() };
                let mut fold = BucketFold::new(Panes::every(0, 4, 1, 0).unwrap().rolling(span).unwrap(), &measures);
                for at in 0..4 { fold.push(at, &sample(float(0.5)), &mut memory).unwrap(); }
                assert_eq!(memory.charged, 17 + fold.held_bytes());
                memory.limit = Some(memory.charged + room);
                if fold.finish(&mut memory).is_ok() { break; }
                assert_eq!(memory.charged, 17, "span {span}, room {room}");
                refused = true;
            }
            assert!(refused, "span {span}");
        }
    }

    #[test]
    fn int64_limits_and_2_pow_53_neighbors_preserve_exact_extrema_and_sums() {
        let lo = -(1_i64 << 53) - 1;
        let hi = (1_i64 << 53) + 1;
        let hi2 = (1_i64 << 53) + 2;
        let samples = [
            (0, Value::Int64(hi)),
            (1, Value::Int64(i64::MIN)),
            (2, Value::Int64(lo)),
            (3, Value::Int64(i64::MAX)),
            (4, Value::Int64(hi2)),
        ];
        let panes = Panes::every(0, 5, 5, 0).unwrap();
        let bucket = &fold(&panes, &samples)[0];
        // Sum: (2^53 + 1) + (-2^63) + (-2^53 - 1) + (2^63 - 1) + (2^53 + 2) = 2^53 + 1.
        assert_eq!(bucket.measures[2], Value::Int64(hi));
        assert_eq!(bucket.measures[4], Value::Int64(i64::MIN));
        assert_eq!(bucket.measures[5], Value::Int64(i64::MAX));
        assert_eq!(bucket.measures[6], Value::Int64(hi));
        assert_eq!(bucket.measures[7], Value::Int64(hi2));
    }

    #[test]
    fn decimals_fold_across_scales_with_exact_extrema_sums_and_overflow() {
        let dec = |unscaled, scale| Value::Decimal { scale, unscaled };
        let measures = [
            SeriesMeasure::Count, SeriesMeasure::Present("c".into()), SeriesMeasure::Sum("c".into()),
            SeriesMeasure::ExactSum("c".into()), SeriesMeasure::Min("c".into()), SeriesMeasure::Max("c".into()),
            SeriesMeasure::First("c".into()), SeriesMeasure::Last("c".into()),
        ];
        let panes = Panes::every(0, 4, 1, 0).unwrap().rolling(4).unwrap();
        let samples = [
            (0, dec(15, 1)),    // 1.5
            (1, dec(150, 2)),   // 1.50 (ties 1.5: earlier stands)
            (2, dec(5, 3)),     // 0.005
            (3, dec(-5, 3)),    // -0.005
        ];
        let bucket = &exact(&measures, &panes, &samples)[0];
        assert_eq!(bucket.measures[0], Value::Int64(4));
        assert_eq!(bucket.measures[1], Value::Int64(4));
        assert_eq!(bucket.measures[2], dec(3, 0));
        assert_eq!(bucket.measures[3], Value::Utf8("d:3".into()));
        assert_eq!(bucket.measures[4], dec(-5, 3));
        assert_eq!(bucket.measures[5], dec(15, 1));
        assert_eq!(bucket.measures[6], dec(15, 1));
        assert_eq!(bucket.measures[7], dec(-5, 3));

        // 38-digit overflow finishes Sum as Null beside Present = 2, while ExactSum stays exact and cancels on merge.
        let max38 = 10_i128.pow(38) - 1;
        let overflow_panes = Panes::every(0, 3, 1, 0).unwrap().rolling(2).unwrap();
        let over = exact(&measures, &overflow_panes, &[(0, dec(max38, 0)), (1, dec(max38, 0)), (2, dec(-max38, 0))]);
        assert_eq!(over[0].measures[1], Value::Int64(2));
        assert_eq!(over[0].measures[2], Value::Null);
        assert!(matches!(&over[0].measures[3], Value::Utf8(text) if text.starts_with("d:")));
        // Second rolling window [1, 3) holds max38 + (-max38) = 0.
        assert_eq!(over[1].measures[2], dec(0, 0));
        assert_eq!(over[1].measures[3], Value::Utf8("d:0".into()));

        // Mixing decimal and binary numbers in one field refuses without mutating fold state.
        let mut memory = Ledger::default();
        let mut mixed = BucketFold::new(Panes::every(0, 2, 2, 0).unwrap(), &measures);
        mixed.push(0, &sample(dec(10, 1)), &mut memory).unwrap();
        assert!(mixed.push(1, &sample(Value::Int64(1)), &mut memory).is_err());
        assert_eq!(mixed.samples(), 1);
    }
}
