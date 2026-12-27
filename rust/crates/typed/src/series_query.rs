//! Native reductions of a single resolved series. The predicate is the input
//! window, including the full support of a resampling grid.
use std::{collections::BTreeMap, mem::{size_of, size_of_val}};
use serde::{Deserialize, Serialize};
use rtdb_value::budget::{Budget, ByteBudget};
use rtdb_value::error::{Anomaly, IncorrectKind, Kind, LimitKind, Result};
use crate::{
    filter::ValidSelect, model::{F64, Value}, query::{Group, Query, SeriesDirection, Shape}, read::invalid_predicate,
    series_buckets::{Bucket, BucketFold, Panes, SeriesMeasure}, series_frames::{FrameWalk, Sample},
    series_resample::{Basis, Instants, Method, Reading, Resampler},
};
use rtdb_budget::admission::Admission;

mod numeric;
pub use numeric::{
    encode_fields, encode_fields_with_attachment, fields_attachment, replace_fields_attachment,
    encode_frame, encode_frame_with_attachment, frame_attachment, replace_frame_attachment,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Input { Fields, Frames }

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Operator {
    Buckets { edges: Vec<i64>, span: u32, measures: Vec<SeriesMeasure> },
    Resample { instants: Vec<i64>, field: String, method: Method, max_gap: i64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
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

fn panes(edges: &[i64], span: u32) -> Result<Panes> {
    Panes::edges(edges.to_vec())?.rolling(span as usize)
}

impl Reduction {
    pub(crate) fn prior_lo(&self, from: i64) -> i64 {
        self.max_frame_span.map_or(i64::MIN, |span| from.saturating_sub(span))
    }

    pub fn support(&self) -> Result<(i64, i64)> {
        if self.max_frame_span.is_some_and(|span| self.input != Input::Frames || span < 0) {
            return Err(invalid_predicate("Only frame reductions take a nonnegative frame span"));
        }
        if [self.max_records, self.max_samples, self.max_bytes].contains(&Some(0)) {
            return Err(invalid_predicate("Series record, sample and byte limits must be positive"));
        }
        match &self.operator {
            Operator::Buckets { edges, span, measures } => {
                if measures.is_empty() || measures.len() > 256 {
                    return Err(invalid_predicate("A series fold takes one to 256 measures"));
                }
                panes(edges, *span)?.range().ok_or_else(|| invalid_predicate("Empty series range"))
            }
            Operator::Resample { instants, method, max_gap, .. } => {
                Ok(Resampler::new(&Instants::listed(instants.clone())?, *method, *max_gap)?.support())
            }
        }
    }

    pub(crate) fn check(&self, query: &Query) -> Result<(i64, i64)> {
        let Shape::InstantSeries { ids, prefix: None, direction: SeriesDirection::Ascending, limit: 0, after: None, .. } = &query.shape
            else { return Err(invalid_predicate("A series fold takes one complete ascending range")); };
        let support = self.support()?;
        if ids.len() != 1 || !query.predicate.closed_places().is_some_and(|places| places.len() == 1)
            || !matches!(query.predicate.valid, ValidSelect::Overlaps(window) if (window.from, window.to) == (support.0, Some(support.1)))
        {
            return Err(invalid_predicate("Select one place and series over the operator's complete support"));
        }
        Ok(support)
    }

    pub fn admits(&self, groups: &[Group]) -> bool {
        let mut previous = None;
        if self.support().is_err() { return false; }
        if let Operator::Resample { instants, .. } = &self.operator && instants.len() != groups.len() { return false; }
        groups.iter().enumerate().all(|(index, group)| {
            let [Value::Timestamp(at)] = group.key.as_slice() else { return false };
            if previous.replace(*at).is_some_and(|last| last >= *at) { return false; }
            match &self.operator {
                Operator::Buckets { edges, span, measures } => {
                    edges.binary_search(at).is_ok_and(|i| i + (*span as usize) < edges.len())
                        && group.measures.len() == measures.len()
                        && measures.iter().zip(&group.measures).all(|(measure, cell)| match measure {
                            SeriesMeasure::Count => matches!(cell, Value::Int64(n) if *n > 0),
                            SeriesMeasure::Present(_) => matches!(cell, Value::Int64(n) if *n >= 0),
                            SeriesMeasure::ExactSum(_) | SeriesMeasure::ExactSumSquares(_) =>
                                matches!(cell, Value::Null | Value::Utf8(_)),
                            _ => numeric_cell(cell),
                        })
                }
                Operator::Resample { instants, method, max_gap, .. } => instants.get(index) == Some(at)
                    && admits_reading(*at, *method, *max_gap, &group.measures),
            }
        })
    }

    pub(crate) fn begin<'a>(
        &'a self, grid: &'a mut Option<Instants>, support: (i64, i64), memory: &mut impl Admission,
    ) -> Result<Accumulator<'a>> {
        let frames = (self.input == Input::Frames).then(|| FrameWalk::new(support.0, support.1));
        let held = match &self.operator {
            Operator::Buckets { edges, measures, .. } =>
                (size_of_val(edges.as_slice()) + measures.len() * (size_of::<Option<bool>>() + size_of::<Option<crate::series_buckets::Number>>())) as u64,
            Operator::Resample { instants, .. } => size_of_val(instants.as_slice()) as u64,
        };
        memory.charge(held)?;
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
            frames, fold, held,
        })
    }
}

fn numeric_cell(value: &Value) -> bool {
    matches!(value, Value::Null | Value::Int64(_) | Value::Float64(_) | Value::Decimal { .. })
}

fn admits_reading(at: i64, method: Method, gap: i64, cells: &[Value]) -> bool {
    let [value, Value::Int64(basis), before, after] = cells else { return false };
    if !numeric_cell(value) { return false; }
    match (*basis, before, after) {
        (0, Value::Null, Value::Null) => matches!(value, Value::Null),
        (1, Value::Timestamp(a), Value::Timestamp(b)) => *a == at && *b == at,
        (2, Value::Timestamp(a), Value::Null) =>
            method == Method::Previous && *a < at && at.abs_diff(*a) < gap as u64,
        (3, Value::Null, Value::Timestamp(b)) =>
            method == Method::Next && at < *b && at.abs_diff(*b) < gap as u64,
        (4, Value::Timestamp(a), Value::Timestamp(b)) => method == Method::Linear
            && *a < at && at < *b && a.abs_diff(*b) <= gap as u64
            && matches!(value, Value::Null | Value::Float64(_)),
        _ => false,
    }
}

struct Records;
struct Samples;

pub(crate) struct Accumulator<'a> {
    records: Option<Budget<Records>>,
    bytes: Option<ByteBudget>,
    samples: Option<Budget<Samples>>,
    frames: Option<FrameWalk>,
    fold: Fold<'a>,
    held: u64,
}

fn spend<U>(budget: &mut Option<Budget<U>>, amount: u64, kind: LimitKind, detail: &str) -> Result<()> {
    if let Some(budget) = budget && !budget.spend(amount) {
        return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::LimitExceeded(kind)).code(), detail)
            .with_context("limit", budget.limit().into()));
    }
    Ok(())
}

impl Accumulator<'_> {
    /// Check the full stored extent before hashing or fetching the value.
    pub(crate) fn visit(&mut self, length: u64) -> Result<()> {
        spend(&mut self.records, 1, LimitKind::RowCount, "Series record limit exceeded")?;
        spend(&mut self.bytes, length, LimitKind::SeriesBytes, "Series byte limit exceeded")
    }

    pub(crate) fn push(&mut self, at: i64, bytes: &[u8], memory: &mut impl Admission) -> Result<()> {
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

    pub(crate) fn finish(mut self, memory: &mut impl Admission) -> Result<Vec<Group>> {
        if let Some(walk) = self.frames {
            walk.finish(memory, |sample, memory| self.fold.sample(sample, memory))?;
        }
        let groups = self.fold.finish(memory)?;
        memory.release(self.held);
        Ok(groups)
    }
}

enum Fold<'a> {
    Buckets(BucketFold<'a>),
    Resample(Resampler<'a>, &'a str, Vec<Group>),
}

fn reading(row: Reading, out: &mut Vec<Group>, memory: &mut impl Admission) -> Result<()> {
    let basis = match row.basis {
        Basis::Missing => 0, Basis::Observed => 1, Basis::Previous => 2, Basis::Next => 3, Basis::Linear => 4,
    };
    memory.charge((size_of::<Group>() + 5 * size_of::<Value>()) as u64)?;
    out.push(Group {
        key: vec![Value::Timestamp(row.at)],
        measures: vec![row.value, Value::Int64(basis), row.before.map_or(Value::Null, Value::Timestamp),
            row.after.map_or(Value::Null, Value::Timestamp)],
    });
    Ok(())
}

impl Fold<'_> {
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

    fn finish(self, memory: &mut impl Admission) -> Result<Vec<Group>> {
        match self {
            Self::Buckets(fold) => {
                let buckets = fold.finish(memory)?;
                let count = buckets.len();
                memory.charge((count * (size_of::<Group>() + size_of::<Value>())) as u64)?;
                let out = buckets.into_iter().map(|bucket| Group {
                    key: vec![Value::Timestamp(bucket.start)], measures: bucket.measures,
                }).collect();
                memory.release((count * size_of::<Bucket>()) as u64);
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
    use crate::workspace::Workspace;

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
        assert!(plan.admits(&groups));
        assert_eq!(groups[0].measures, [Value::Int64(131_072), Value::Int64(262_144)]);
    }
}
