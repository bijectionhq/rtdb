//! Native reductions of a single resolved series. The predicate is the input
//! window, including the full support of a resampling grid.
use std::{collections::BTreeMap, mem::{size_of, size_of_val}};
use serde::{Deserialize, Serialize};
use rtdb_value::error::{Anomaly, Result};
use crate::{
    filter::ValidSelect,
    model::{F64, Value},
    query::{Group, Query, SeriesDirection, Shape},
    read::{Admission, invalid_predicate},
    series_buckets::{Bucket, BucketFold, Panes, SeriesMeasure},
    series_frames::{FrameWalk, Sample},
    series_resample::{Basis, Instants, Method, Reading, Resampler},
};

mod numeric;
pub use numeric::{encode_fields, encode_frame};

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
}

fn panes(edges: &[i64], span: u32) -> Result<Panes> {
    Panes::edges(edges.to_vec())?.rolling(span as usize)
}

impl Reduction {
    pub fn support(&self) -> Result<(i64, i64)> {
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
                }
                Operator::Resample { instants, .. } => instants.get(index) == Some(at)
                    && matches!(group.measures.as_slice(), [
                        Value::Null | Value::Int64(_) | Value::Float64(_) | Value::Decimal { .. },
                        Value::Int64(0..=4), Value::Null | Value::Timestamp(_), Value::Null | Value::Timestamp(_)
                    ]),
            }
        })
    }

    pub(crate) fn run<A: Admission>(
        &self, support: (i64, i64), memory: &mut A,
        scan: impl FnOnce(&mut A, &mut dyn FnMut(i64, &[u8], &mut A) -> Result<()>) -> Result<()>,
    ) -> Result<Vec<Group>> {
        let mut frames = (self.input == Input::Frames).then(|| FrameWalk::new(support.0, support.1));
        let grid;
        let mut fold = match &self.operator {
            Operator::Buckets { edges, span, measures } => {
                memory.charge((size_of_val(edges.as_slice()) + measures.len() * size_of::<Option<bool>>()) as u64)?;
                Fold::Buckets(BucketFold::new(panes(edges, *span)?, measures))
            }
            Operator::Resample { instants, field, method, max_gap } => {
                memory.charge(size_of_val(instants.as_slice()) as u64)?;
                grid = Instants::listed(instants.clone())?;
                Fold::Resample(Resampler::new(&grid, *method, *max_gap)?, field, Vec::new())
            }
        };
        scan(memory, &mut |at, bytes, memory| {
            if let Some(walk) = &mut frames {
                let (frame, held) = numeric::frame(at, bytes, memory)?;
                memory.release(held);
                walk.push(frame, memory, |sample, memory| fold.sample(sample, memory))
            } else {
                let (fields, held) = numeric::fields(bytes, memory)?;
                let result = fold.fields(at, &fields, memory);
                memory.release(held);
                result
            }
        })?;
        if let Some(walk) = frames {
            walk.finish(memory, |sample, memory| fold.sample(sample, memory))?;
        }
        let groups = fold.finish(memory)?;
        match &self.operator {
            Operator::Buckets { edges, measures, .. } =>
                memory.release((size_of_val(edges.as_slice()) + measures.len() * size_of::<Option<bool>>()) as u64),
            Operator::Resample { instants, .. } => memory.release(size_of_val(instants.as_slice()) as u64),
        }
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
        let plan = Reduction { input: Input::Fields, operator: Operator::Buckets {
            edges: vec![-1, 200_000], span: 1, measures: vec![SeriesMeasure::Count, SeriesMeasure::Sum("x".into())],
        }};
        let value = encode_fields(&[("x".into(), Value::Int64(2))].into()).unwrap();
        let run = |memory: &mut Workspace| plan.run(plan.support()?, memory, |memory, push| {
            for at in 0..131_072 { push(at, &value, memory)?; }
            Ok(())
        });
        assert!(run(&mut Workspace::new(1)).is_err());
        let groups = run(&mut Workspace::new(64 << 10)).unwrap();
        assert!(plan.admits(&groups));
        assert_eq!(groups[0].measures, [Value::Int64(131_072), Value::Int64(262_144)]);
    }
}
