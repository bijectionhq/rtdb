use super::{invalid, proto::query::{self as wire, series_measure::Measure, series_reduction::Operator as Op}, Status};
use rtdb_series::{
    series_buckets::SeriesMeasure as M,
    series_query::{Input, Operator, Reduction},
    series_resample::Method,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_step;
use series_step::{self as step, Reading, Source};

fn measure(value: &M) -> wire::SeriesMeasure {
    wire::SeriesMeasure { measure: picked(value).or_else(|| summed(value)) }
}

/// A measure that counts readings or picks one of them.
fn picked(value: &M) -> Option<Measure> {
    match value {
        M::Count => Some(Measure::Count(true)),
        M::Present(s) => Some(Measure::Present(s.clone())),
        M::Min(s) => Some(Measure::Min(s.clone())),
        M::Max(s) => Some(Measure::Max(s.clone())),
        M::First(s) => Some(Measure::First(s.clone())),
        M::Last(s) => Some(Measure::Last(s.clone())),
        M::Sum(_) | M::SumSquares(_) | M::ExactSum(_) | M::ExactSumSquares(_) => None,
    }
}

fn summed(value: &M) -> Option<Measure> {
    match value {
        M::Sum(s) => Some(Measure::Sum(s.clone())),
        M::SumSquares(s) => Some(Measure::SumSquares(s.clone())),
        M::ExactSum(s) => Some(Measure::ExactSum(s.clone())),
        M::ExactSumSquares(s) => Some(Measure::ExactSumSquares(s.clone())),
        M::Count | M::Present(_) | M::Min(_) | M::Max(_) | M::First(_) | M::Last(_) => None,
    }
}

/// Every measure is read by one of the two parts. Both leave out a count that says false.
fn decoded(value: &wire::SeriesMeasure) -> Result<M, Status> {
    let told = value.measure.as_ref().ok_or_else(|| invalid("missing series measure"))?;
    picked_from(told).or_else(|| summed_from(told)).ok_or_else(|| invalid("invalid series count"))
}

fn picked_from(told: &Measure) -> Option<M> {
    match told {
        Measure::Count(true) => Some(M::Count),
        Measure::Present(s) => Some(M::Present(s.clone())),
        Measure::Min(s) => Some(M::Min(s.clone())),
        Measure::Max(s) => Some(M::Max(s.clone())),
        Measure::First(s) => Some(M::First(s.clone())),
        Measure::Last(s) => Some(M::Last(s.clone())),
        Measure::Count(false) | Measure::Sum(_) | Measure::SumSquares(_) | Measure::ExactSum(_) | Measure::ExactSumSquares(_) => None,
    }
}

fn summed_from(told: &Measure) -> Option<M> {
    match told {
        Measure::Sum(s) => Some(M::Sum(s.clone())),
        Measure::SumSquares(s) => Some(M::SumSquares(s.clone())),
        Measure::ExactSum(s) => Some(M::ExactSum(s.clone())),
        Measure::ExactSumSquares(s) => Some(M::ExactSumSquares(s.clone())),
        Measure::Count(_) | Measure::Present(_) | Measure::Min(_) | Measure::Max(_) | Measure::First(_) | Measure::Last(_) => None,
    }
}

fn source(input: Input) -> Source {
    match input { Input::Fields => Source::Fields, Input::Frames => Source::Frames }
}

fn input(number: i32) -> Result<Input, Status> {
    match step::source_of(number) {
        Some(Source::Fields) => Ok(Input::Fields),
        Some(Source::Frames) => Ok(Input::Frames),
        None => Err(invalid("unknown series input")),
    }
}

fn reading(method: &Method) -> Reading {
    match method { Method::Previous => Reading::Previous, Method::Next => Reading::Next, Method::Linear => Reading::Linear }
}

fn method(number: i32) -> Result<Method, Status> {
    match step::reading_of(number) {
        Some(Reading::Previous) => Ok(Method::Previous),
        Some(Reading::Next) => Ok(Method::Next),
        Some(Reading::Linear) => Ok(Method::Linear),
        None => Err(invalid("unknown reading method")),
    }
}

pub(super) fn encode(plan: &Reduction) -> wire::SeriesReduction {
    let operator = match &plan.operator {
        Operator::Buckets { edges, span, measures } => Op::Buckets(wire::Buckets {
            edges: edges.clone(), span: *span, measures: measures.iter().map(measure).collect(),
        }),
        Operator::Resample { instants, field, method, max_gap } => Op::Resample(wire::Resample {
            instants: instants.clone(), field: field.clone(), max_gap: *max_gap, method: step::reading_number(reading(method)),
        }),
    };
    wire::SeriesReduction {
        input: step::source_number(source(plan.input)),
        operator: Some(operator),
        max_frame_span: plan.max_frame_span,
        max_records: plan.max_records,
        max_samples: plan.max_samples,
        max_bytes: plan.max_bytes,
    }
}

pub(super) fn decode(plan: &wire::SeriesReduction) -> Result<Reduction, Status> {
    let input = input(plan.input)?;
    let operator = match plan.operator.as_ref().ok_or_else(|| invalid("missing series operator"))? {
        Op::Buckets(b) => Operator::Buckets {
            edges: b.edges.clone(), span: b.span, measures: b.measures.iter().map(decoded).collect::<Result<_, _>>()?,
        },
        Op::Resample(r) => Operator::Resample {
            instants: r.instants.clone(), field: r.field.clone(), max_gap: r.max_gap, method: method(r.method)?,
        },
    };
    let plan = Reduction {
        input, operator,
        max_frame_span: plan.max_frame_span,
        max_records: plan.max_records,
        max_samples: plan.max_samples,
        max_bytes: plan.max_bytes,
    };
    plan.support().map_err(|_| invalid("invalid series reduction"))?;
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;

    #[test]
    fn reductions_round_trip_signed_edges_and_refuse_unknown_inputs() {
        for operator in [
            Operator::Buckets { edges: vec![-8, -1, 0], span: 2, measures: vec![M::Count, M::ExactSum("x".into())] },
            Operator::Resample { instants: vec![-7, 1], field: "x".into(), method: Method::Linear, max_gap: 10 },
        ] {
            for input in [Input::Fields, Input::Frames] {
                let plan = Reduction {
                    input, operator: operator.clone(),
                    max_frame_span: (input == Input::Frames).then_some(0),
                    max_records: Some(13), max_samples: Some(42), max_bytes: Some(u64::MAX),
                };
                let mut wire = wire::SeriesReduction::decode(encode(&plan).encode_to_vec().as_slice()).unwrap();
                assert_eq!(decode(&wire).unwrap(), plan);
                for unknown in [0, 3, 4] {
                    wire.input = unknown;
                    assert!(decode(&wire).is_err());
                }
            }
        }
    }

    #[test]
    fn absent_bounds_round_trip_and_invalid_bounds_refuse() {
        let plan = Reduction {
            input: Input::Frames,
            operator: Operator::Buckets { edges: vec![0, 1], span: 1, measures: vec![M::Count] },
            max_frame_span: None, max_records: None, max_samples: None, max_bytes: None,
        };
        let mut wire = wire::SeriesReduction::decode(encode(&plan).encode_to_vec().as_slice()).unwrap();
        assert_eq!(decode(&wire).unwrap(), plan);
        wire.max_frame_span = Some(-1);
        assert!(decode(&wire).is_err());
        wire.max_frame_span = Some(i64::MAX);
        assert_eq!(decode(&wire).unwrap().max_frame_span, Some(i64::MAX));
        wire.input = 1;
        assert!(decode(&wire).is_err());
        wire.max_frame_span = None;
        wire.max_records = Some(0);
        assert!(decode(&wire).is_err());
        wire.max_records = None;
        wire.max_samples = Some(0);
        assert!(decode(&wire).is_err());
        wire.max_samples = None;
        wire.max_bytes = Some(0);
        assert!(decode(&wire).is_err());
    }
}
