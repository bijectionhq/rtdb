//! Native reductions of a single resolved series. The predicate is the input
//! window, including the full support of a resampling grid.
#[cfg(feature = "execution")]
use std::{collections::BTreeMap, mem::{size_of, size_of_val}};
use serde::{Deserialize, Serialize};
#[cfg(feature = "execution")]
use rtdb_storage_encoding::budget::{Budget, ByteBudget};
use rtdb_value::error::{Anomaly, Result};
#[cfg(feature = "execution")]
use rtdb_value::error::{IncorrectKind, Kind, LimitKind};
use crate::{series_buckets::{Panes, SeriesMeasure}, series_resample::{Instants, Method, Resampler}};

fn invalid_predicate(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PREDICATE, message)
}

/// One reduced series output row: its timestamp key and computed measure cells.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SeriesGroup {
    pub key: Vec<Value>,
    pub measures: Vec<Value>,
}
use rtdb_schema::model::Value;
#[cfg(feature = "execution")]
use rtdb_schema::model::F64;
#[cfg(feature = "execution")]
use rtdb_budget::admission::Admission;
#[cfg(feature = "execution")]
use crate::{
    pending::Pending, series_buckets::{Bucket, BucketFold}, series_frames::{FrameWalk, Sample}, series_resample::{Basis, Reading},
};

mod numeric;
#[cfg_attr(not(feature = "execution"), allow(dead_code, reason = "Only a fold charges its rows."))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_query_w40_step;
use series_query_w40_step::{Cell, Wants};
pub use numeric::{
    encode_fields, encode_fields_with_attachment, fields_attachment, replace_fields_attachment,
    encode_frame, encode_frame_with_attachment, frame_attachment, replace_frame_attachment,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Input { Fields, Frames }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Operator {
    Buckets { edges: Vec<i64>, span: u32, measures: Vec<SeriesMeasure> },
    Resample { instants: Vec<i64>, field: String, method: Method, max_gap: i64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Reduction {
    pub input: Input,
    pub operator: Operator,
    /// Frames only. Inclusive lookback in microseconds before support, unbounded if absent.
    pub max_frame_span: Option<i64>,
    /// Positive inclusive limit on visible input records, including a selected predecessor.
    pub max_records: Option<u64>,
    /// Positive inclusive limit on samples before clipping frames to support or the next start.
    pub max_samples: Option<u64>,
    /// Positive inclusive limit on stored value bytes, including headers and attachments.
    pub max_bytes: Option<u64>,
}

/// The most measures that one fold takes.
const MAX_MEASURES: usize = 256;

fn panes(edges: &[i64], span: u32) -> Result<Panes> {
    Panes::edges(edges.to_vec())?.rolling(span as usize)
}

impl Reduction {
    pub fn prior_lo(&self, from: i64) -> i64 {
        self.max_frame_span.map_or(i64::MIN, |span| from.saturating_sub(span))
    }

    pub fn support(&self) -> Result<(i64, i64)> {
        if !series_query_w40_step::takes_span(self.max_frame_span, self.input == Input::Frames) {
            return Err(invalid_predicate("Only frame reductions take a nonnegative frame span"));
        }
        if !series_query_w40_step::positive_limits(self.max_records, self.max_samples, self.max_bytes) {
            return Err(invalid_predicate("Series record, sample and byte limits must be positive"));
        }
        self.operator_support()
    }

    fn operator_support(&self) -> Result<(i64, i64)> {
        match &self.operator {
            Operator::Buckets { edges, span, measures } => {
                if !series_query_w40_step::is_measured(measures.len(), MAX_MEASURES) {
                    return Err(invalid_predicate("A series fold takes one to 256 measures"));
                }
                panes(edges, *span)?.range().ok_or_else(|| invalid_predicate("Empty series range"))
            }
            Operator::Resample { instants, method, max_gap, .. } => {
                Ok(Resampler::new(&Instants::listed(instants.clone())?, *method, *max_gap)?.support())
            }
        }
    }

    pub fn check_selection(
        &self, complete_ascending_ids: Option<usize>, closed_partitions: Option<usize>, overlap: Option<(i64, Option<i64>)>,
    ) -> Result<(i64, i64)> {
        let Some(ids_len) = complete_ascending_ids
            else { return Err(invalid_predicate("A series fold takes one complete ascending range")); };
        let support = self.support()?;
        if !series_query_w40_step::selects_support(ids_len, closed_partitions, overlap, support) {
            return Err(invalid_predicate("Select one place and series over the operator's complete support"));
        }
        Ok(support)
    }

    pub fn admits_groups<'a>(&self, groups: impl ExactSizeIterator<Item = (&'a [Value], &'a [Value])>) -> bool {
        let asked = match &self.operator {
            Operator::Resample { instants, .. } => Some(instants.len()),
            Operator::Buckets { .. } => None,
        };
        if !series_query_w40_step::group_count(self.support().is_ok(), asked, groups.len()) { return false; }
        let mut last = None;
        groups.enumerate().all(|(index, (key, measures))| self.admits_group(&mut last, index, key, measures))
    }

    fn admits_group(&self, last: &mut Option<i64>, index: usize, key: &[Value], measures: &[Value]) -> bool {
        let [Value::Timestamp(at)] = key else { return false };
        series_query_w40_step::follows(last.replace(*at), *at) && self.admits_cells(index, *at, measures)
    }

    /// Whether the group number `index`, which is at `at`, can hold these measures.
    fn admits_cells(&self, index: usize, at: i64, cells: &[Value]) -> bool {
        match &self.operator {
            Operator::Buckets { edges, span, measures } => {
                series_query_w40_step::pane_shape(
                    edges.binary_search(&at), *span as usize, edges.len(), cells.len(), measures.len(),
                ) && measures.iter().zip(cells).all(|(measure, cell)| series_query_w40_step::fits(wants(measure), held(cell)))
            }
            Operator::Resample { instants, method, max_gap, .. } =>
                series_query_w40_step::grid_cell(instants.get(index).copied(), at) && admits_reading(at, *method, *max_gap, cells),
        }
    }

    #[cfg(feature = "execution")]
    fn fold_bytes(&self) -> u64 {
        match &self.operator {
            Operator::Buckets { edges, measures, .. } =>
                (size_of_val(edges.as_slice()) + measures.len() * (size_of::<Option<bool>>() + size_of::<Option<crate::series_buckets::Number>>())) as u64,
            Operator::Resample { instants, .. } => size_of_val(instants.as_slice()) as u64,
        }
    }

    /// A refusal leaves nothing charged. End the accumulator with [`Accumulator::finish`] or [`Accumulator::release`].
    #[cfg(feature = "execution")]
    pub fn begin<'a>(
        &'a self, grid: &'a mut Option<Instants>, support: (i64, i64), memory: &mut impl Admission,
    ) -> Result<Accumulator<'a>> {
        let frames = (self.input == Input::Frames).then(|| FrameWalk::new(support.0, support.1));
        let mut pending = Pending::new(memory);
        pending.charge(self.fold_bytes())?;
        let fold = match &self.operator {
            Operator::Buckets { edges, span, measures } =>
                Fold::Buckets(BucketFold::new(panes(edges, *span)?, measures)),
            Operator::Resample { instants, field, method, max_gap } => {
                let instants = grid.insert(Instants::listed(instants.clone())?);
                Fold::Resample(Resampler::new(instants, *method, *max_gap)?, field, Vec::new())
            }
        };
        Ok(Accumulator {
            records: self.max_records.map(Budget::new),
            bytes: self.max_bytes.map(ByteBudget::new),
            samples: self.max_samples.map(Budget::new),
            frames, fold, held: pending.retain(),
        })
    }
}

fn held(value: &Value) -> Cell {
    match value {
        Value::Null => Cell::Null,
        Value::Int64(number) => Cell::Int(*number),
        Value::Timestamp(at) => Cell::At(*at),
        other => held_kind(other),
    }
}

fn held_kind(value: &Value) -> Cell {
    match value {
        Value::Float64(_) => Cell::Float,
        Value::Decimal { .. } => Cell::Decimal,
        Value::Utf8(_) => Cell::Text,
        _ => Cell::Other,
    }
}

fn wants(measure: &SeriesMeasure) -> Wants {
    match measure {
        SeriesMeasure::Count => Wants::Positive,
        SeriesMeasure::Present(_) => Wants::Natural,
        SeriesMeasure::ExactSum(_) | SeriesMeasure::ExactSumSquares(_) => Wants::Exact,
        _ => Wants::Number,
    }
}

fn admits_reading(at: i64, method: Method, gap: i64, cells: &[Value]) -> bool {
    let [value, Value::Int64(basis), before, after] = cells else { return false };
    series_query_w40_step::is_reading(method, at, gap as u64, held(value), *basis, held(before), held(after))
}

#[cfg(feature = "execution")]
struct Records;
#[cfg(feature = "execution")]
struct Samples;

#[cfg(feature = "execution")]
pub struct Accumulator<'a> {
    records: Option<Budget<Records>>,
    bytes: Option<ByteBudget>,
    samples: Option<Budget<Samples>>,
    frames: Option<FrameWalk>,
    fold: Fold<'a>,
    held: u64,
}

#[cfg(feature = "execution")]
fn spend<U>(budget: &mut Option<Budget<U>>, amount: u64, kind: LimitKind, detail: &str) -> Result<()> {
    if let Some(budget) = budget && !budget.spend(amount) {
        return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(kind)).code(), detail)
            .with_context("limit", budget.limit().into()));
    }
    Ok(())
}

#[cfg(feature = "execution")]
impl Accumulator<'_> {
    /// Check the full stored extent before hashing or fetching the value.
    pub fn visit(&mut self, length: u64) -> Result<()> {
        spend(&mut self.records, 1, LimitKind::RowCount, "Series record limit exceeded")?;
        spend(&mut self.bytes, length, LimitKind::SeriesBytes, "Series byte limit exceeded")
    }

    /// After a refusal the accumulator still holds its charges, which [`Self::release`] returns.
    pub fn push(&mut self, at: i64, bytes: &[u8], memory: &mut impl Admission) -> Result<()> {
        let mut samples = |n| spend(&mut self.samples, n, LimitKind::RowCount, "Series sample limit exceeded");
        if let Some(walk) = &mut self.frames {
            let (frame, held) = numeric::frame(at, bytes, memory)?;
            memory.release(held);
            samples(frame.samples() as u64)?;
            walk.push(frame, memory, |sample, memory| self.fold.sample(sample, memory))
        } else {
            samples(1)?;
            let (fields, held) = numeric::fields(bytes, memory)?;
            let result = self.fold.fields(at, &fields, memory);
            memory.release(held);
            result
        }
    }

    /// The bytes charged for the setup, the fold and the buffered frame.
    fn held_bytes(&self) -> u64 {
        self.held + self.fold.held_bytes() + self.frames.as_ref().map_or(0, FrameWalk::held_bytes)
    }

    /// Drops the reduction without an answer, and releases what it charged to `memory`. A caller that gives up after a refused
    /// [`Self::push`] calls it, unless its own guard returns the bytes.
    pub fn release(self, memory: &mut impl Admission) { memory.release(self.held_bytes()); }

    /// The groups, which stay charged. All else that the accumulator holds is released, and a refusal releases the groups too.
    pub fn finish(mut self, memory: &mut impl Admission) -> Result<Vec<SeriesGroup>> {
        let mut pending = Pending::adopt(memory, self.held_bytes());
        if let Some(walk) = self.frames {
            walk.finish(&mut pending, |sample, memory| self.fold.sample(sample, memory))?;
        }
        let groups = self.fold.finish(&mut pending)?;
        pending.release(self.held);
        pending.retain();
        Ok(groups)
    }
}

#[cfg(feature = "execution")]
enum Fold<'a> {
    Buckets(BucketFold<'a>),
    Resample(Resampler<'a>, &'a str, Vec<SeriesGroup>),
}

/// What one reading is charged.
#[cfg(feature = "execution")]
const READING_BYTES: u64 = (size_of::<SeriesGroup>() + 5 * size_of::<Value>()) as u64;

/// What one answered bucket is charged as a group.
#[cfg(feature = "execution")]
const GROUP_BYTES: u64 = (size_of::<SeriesGroup>() + size_of::<Value>()) as u64;

#[cfg(feature = "execution")]
fn reading(row: Reading, out: &mut Vec<SeriesGroup>, memory: &mut impl Admission) -> Result<()> {
    let basis = crate::series_axis::basis_code(row.basis);
    memory.charge(READING_BYTES)?;
    out.push(SeriesGroup {
        key: vec![Value::Timestamp(row.at)],
        measures: vec![row.value, Value::Int64(basis), row.before.map_or(Value::Null, Value::Timestamp),
            row.after.map_or(Value::Null, Value::Timestamp)],
    });
    Ok(())
}

#[cfg(feature = "execution")]
impl Fold<'_> {
    /// The bytes charged for the panes or the readings so far.
    fn held_bytes(&self) -> u64 {
        match self {
            Self::Buckets(fold) => fold.held_bytes(),
            Self::Resample(_, _, out) => series_query_w40_step::rows_bytes(out.len(), READING_BYTES),
        }
    }

    fn fields(&mut self, at: i64, fields: &BTreeMap<String, Value>, memory: &mut impl Admission) -> Result<()> {
        match self {
            Self::Buckets(fold) => fold.push(at, fields, memory),
            Self::Resample(fold, field, out) => fold.push::<Anomaly>(at, fields.get(*field), |row| reading(row, out, memory)),
        }
    }

    fn sample(&mut self, sample: &Sample<'_>, memory: &mut impl Admission) -> Result<()> {
        match self {
            Self::Buckets(fold) => fold.push_sample(sample, memory),
            Self::Resample(fold, field, out) => {
                let number = sample.number(field).map(|x| Value::Float64(F64(x)));
                fold.push::<Anomaly>(sample.at(), number.as_ref(), |row| reading(row, out, memory))
            }
        }
    }

    fn finish(self, memory: &mut impl Admission) -> Result<Vec<SeriesGroup>> {
        match self {
            Self::Buckets(fold) => {
                let buckets = fold.finish(memory)?;
                let count = buckets.len();
                memory.charge(series_query_w40_step::rows_bytes(count, GROUP_BYTES))?;
                let out = buckets.into_iter().map(|bucket| SeriesGroup {
                    key: vec![Value::Timestamp(bucket.start)], measures: bucket.measures,
                }).collect();
                memory.release(series_query_w40_step::rows_bytes(count, size_of::<Bucket>() as u64));
                Ok(out)
            }
            Self::Resample(fold, _, mut out) => {
                fold.finish(|row| reading(row, &mut out, memory))?;
                Ok(out)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::workspace::Workspace;

    /// (Unrun.)
    #[test]
    fn a_refused_reduction_returns_all_that_it_charged() {
        let plan = |operator| Reduction {
            input: Input::Fields, max_frame_span: None, max_records: None, max_samples: None, max_bytes: None, operator,
        };
        let buckets = |span| plan(Operator::Buckets { edges: vec![0, 2, 4], span, measures: vec![SeriesMeasure::Sum("x".into())] });
        let resample = |max_gap| plan(Operator::Resample {
            instants: vec![0, 1, 2, 9], field: "x".into(), method: Method::Previous, max_gap,
        });
        for broken in [buckets(3), resample(0)] {
            let mut memory = Workspace::default();
            memory.charge(17).unwrap();
            assert!(broken.begin(&mut None, (0, 4), &mut memory).is_err());
            assert_eq!(memory.charged(), 17);
        }
        let value = encode_fields(&[("x".into(), Value::Float64(F64(0.5)))].into()).unwrap();
        for plan in [buckets(1), buckets(2), resample(3)] {
            let mut memory = Workspace::default();
            memory.charge(17).unwrap();
            let mut grid = None;
            let mut fold = plan.begin(&mut grid, plan.support().unwrap(), &mut memory).unwrap();
            for at in 0..3 { fold.push(at, &value, &mut memory).unwrap(); }
            *memory.ceiling() = Some(memory.charged());
            assert!(fold.finish(&mut memory).is_err());
            assert_eq!(memory.charged(), 17);
        }
    }

    /// (Unrun.)
    #[test]
    fn a_dropped_reduction_releases_all_that_it_charged_and_nothing_of_the_account() {
        let fields = encode_fields(&[("x".into(), Value::Float64(F64(0.5)))].into()).unwrap();
        let frame = encode_frame(0, 1, crate::series_frames::Spacing::Step(1), [("x".into(), vec![0.5])].into()).unwrap();
        for (input, value) in [(Input::Fields, &fields), (Input::Frames, &frame)] {
            for operator in [
                Operator::Buckets { edges: vec![0, 2, 4], span: 2, measures: vec![SeriesMeasure::Sum("x".into())] },
                Operator::Resample { instants: vec![0, 1, 2, 9], field: "x".into(), method: Method::Previous, max_gap: 3 },
            ] {
                let plan = Reduction { input, operator, max_frame_span: None, max_records: None, max_samples: None, max_bytes: None };
                for (pushed, refused) in [(0, false), (3, false), (3, true)] {
                    let mut memory = Workspace::default();
                    memory.charge(17).unwrap();
                    let mut grid = None;
                    let mut fold = plan.begin(&mut grid, plan.support().unwrap(), &mut memory).unwrap();
                    let begun = memory.charged();
                    assert!(begun > 17);
                    for at in 0..pushed { fold.push(at, value, &mut memory).unwrap(); }
                    assert_eq!(memory.charged() > begun, pushed > 0);
                    if refused { assert!(fold.push(0, value, &mut memory).is_err()); }
                    fold.release(&mut memory);
                    assert_eq!(memory.charged(), 17);
                }
            }
        }
    }

    #[test]
    fn bucket_state_is_bounded_by_panes_and_not_by_input_rows() {
        let plan = Reduction {
            input: Input::Fields, max_frame_span: None, max_records: None, max_samples: None, max_bytes: None,
            operator: Operator::Buckets {
                edges: vec![-1, 200_000], span: 1, measures: vec![SeriesMeasure::Count, SeriesMeasure::Sum("x".into())],
            },
        };
        let value = encode_fields(&[("x".into(), Value::Int64(2))].into()).unwrap();
        let run = |memory: &mut Workspace| {
            let mut grid = None;
            let mut fold = plan.begin(&mut grid, plan.support()?, memory)?;
            for at in 0..131_072 { fold.push(at, &value, memory)?; }
            fold.finish(memory)
        };
        assert!(run(&mut Workspace::new(1)).is_err());
        let groups = run(&mut Workspace::new(64 << 10)).unwrap();
        assert!(plan.admits_groups(groups.iter().map(|g| (g.key.as_slice(), g.measures.as_slice()))));
        assert_eq!(groups[0].measures, [Value::Int64(131_072), Value::Int64(262_144)]);
    }
}
