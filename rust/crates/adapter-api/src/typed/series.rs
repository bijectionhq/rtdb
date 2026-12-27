use super::{invalid, proto::query::{self as wire, series_measure::Measure, series_reduction::Operator as Op}, Status};
use rtdb_typed::{series_buckets::SeriesMeasure as M, series_query::{Input, Operator, Reduction}, series_resample::Method};

fn measure(value: &M) -> wire::SeriesMeasure {
    let measure = match value {
        M::Count => Measure::Count(true),
        M::Present(s) => Measure::Present(s.clone()),
        M::Sum(s) => Measure::Sum(s.clone()),
        M::SumSquares(s) => Measure::SumSquares(s.clone()),
        M::ExactSum(s) => Measure::ExactSum(s.clone()),
        M::ExactSumSquares(s) => Measure::ExactSumSquares(s.clone()),
        M::Min(s) => Measure::Min(s.clone()),
        M::Max(s) => Measure::Max(s.clone()),
        M::First(s) => Measure::First(s.clone()),
        M::Last(s) => Measure::Last(s.clone()),
    };
    wire::SeriesMeasure { measure: Some(measure) }
}

fn decoded(value: &wire::SeriesMeasure) -> Result<M, Status> {
    Ok(match value.measure.as_ref().ok_or_else(|| invalid("missing series measure"))? {
        Measure::Count(true) => M::Count,
        Measure::Count(false) => return Err(invalid("invalid series count")),
        Measure::Present(s) => M::Present(s.clone()),
        Measure::Sum(s) => M::Sum(s.clone()),
        Measure::SumSquares(s) => M::SumSquares(s.clone()),
        Measure::ExactSum(s) => M::ExactSum(s.clone()),
        Measure::ExactSumSquares(s) => M::ExactSumSquares(s.clone()),
        Measure::Min(s) => M::Min(s.clone()),
        Measure::Max(s) => M::Max(s.clone()),
        Measure::First(s) => M::First(s.clone()),
        Measure::Last(s) => M::Last(s.clone()),
    })
}

pub(super) fn encode(plan: &Reduction) -> wire::SeriesReduction {
    let operator = match &plan.operator {
        Operator::Buckets { edges, span, measures } => Op::Buckets(wire::Buckets {
            edges: edges.clone(), span: *span, measures: measures.iter().map(measure).collect(),
        }),
        Operator::Resample { instants, field, method, max_gap } => Op::Resample(wire::Resample {
            instants: instants.clone(), field: field.clone(), max_gap: *max_gap,
            method: match method { Method::Previous => 1, Method::Next => 2, Method::Linear => 3 },
        }),
    };
    wire::SeriesReduction {
        input: match plan.input { Input::Fields => 1, Input::Frames => 2 },
        operator: Some(operator),
        max_frame_span: plan.max_frame_span,
        max_records: plan.max_records,
        max_samples: plan.max_samples,
        max_bytes: plan.max_bytes,
    }
}

pub(super) fn decode(plan: &wire::SeriesReduction) -> Result<Reduction, Status> {
    let input = match plan.input {
        1 => Input::Fields, 2 => Input::Frames, _ => return Err(invalid("unknown series input")),
    };
    let operator = match plan.operator.as_ref().ok_or_else(|| invalid("missing series operator"))? {
        Op::Buckets(b) => Operator::Buckets {
            edges: b.edges.clone(), span: b.span, measures: b.measures.iter().map(decoded).collect::<Result<_, _>>()?,
        },
        Op::Resample(r) => Operator::Resample {
            instants: r.instants.clone(), field: r.field.clone(), max_gap: r.max_gap,
            method: match r.method {
                1 => Method::Previous, 2 => Method::Next, 3 => Method::Linear,
                _ => return Err(invalid("unknown reading method")),
            },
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
