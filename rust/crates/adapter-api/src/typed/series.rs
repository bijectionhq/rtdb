use super::{invalid, proto::query::{self as wire, series_measure::Measure, series_reduction::Operator as Op}, Status};
use rtdb_typed::{series_buckets::SeriesMeasure as M, series_query::{Input, Operator, Reduction, RowFrame, RowSpacing}, series_resample::Method};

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
    use wire::row_frame::Spacing;
    let (input, row_frame) = match &plan.input {
        Input::Fields => (1, None),
        Input::Frames => (2, None),
        Input::RowFields => (3, None),
        Input::RowFrames(layout) => (4, Some(wire::RowFrame {
            samples: layout.samples.clone(),
            spacing: Some(match &layout.spacing {
                RowSpacing::Step(step) => Spacing::StepMicros(*step),
                RowSpacing::Offsets(field) => Spacing::Offsets(field.clone()),
            }),
            span_micros: Some(layout.span_micros),
        })),
    };
    wire::SeriesReduction {
        input, row_frame,
        operator: Some(operator),
    }
}

pub(super) fn decode(plan: &wire::SeriesReduction) -> Result<Reduction, Status> {
    use wire::row_frame::Spacing;
    let input = match (plan.input, plan.row_frame.as_ref()) {
        (1, None) => Input::Fields,
        (2, None) => Input::Frames,
        (3, None) => Input::RowFields,
        (4, Some(layout)) => Input::RowFrames(RowFrame {
            samples: layout.samples.clone(),
            spacing: match layout.spacing.as_ref().ok_or_else(|| invalid("missing frame spacing"))? {
                Spacing::StepMicros(step) => RowSpacing::Step(*step),
                Spacing::Offsets(field) => RowSpacing::Offsets(field.clone()),
            },
            span_micros: layout.span_micros.ok_or_else(|| invalid("missing frame span"))?,
        }),
        _ => return Err(invalid("invalid series input or layout")),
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
    let plan = Reduction { input, operator };
    plan.support().map_err(|_| invalid("invalid series window"))?;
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
            for input in [Input::Fields, Input::Frames, Input::RowFields,
                Input::RowFrames(RowFrame { samples: "n".into(), spacing: RowSpacing::Offsets("times".into()), span_micros: 10 }),
                Input::RowFrames(RowFrame { samples: "n".into(), spacing: RowSpacing::Step(1), span_micros: 10 }),
            ] {
                let plan = Reduction { input, operator: operator.clone() };
                let mut wire = wire::SeriesReduction::decode(encode(&plan).encode_to_vec().as_slice()).unwrap();
                assert_eq!(decode(&wire).unwrap(), plan);
                wire.input = if wire.row_frame.is_some() { 3 } else { 4 };
                assert!(decode(&wire).is_err());
                wire.input = 0;
                assert!(decode(&wire).is_err());
            }
        }
    }
}
