//! Aggregate identity is independent of the expression that supplies the percentile fraction.

use rtdb_lang::AggregateId as I;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PercentileKind { Continuous, Discrete }

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum AggregateOp<Fraction> {
    Count, CountStar, Sum, Average, Min, Max, ArrayAgg, VecAgg, Every, Any,
    VariancePopulation, VarianceSample, StddevPopulation, StddevSample,
    /// Sorts the nonnull column in `AggregateExpr.argument`; DISTINCT and `AggregateExpr.order_by` must be absent.
    /// Continuous output is nullable F64; discrete output retains the nullable input type.
    Percentile { kind: PercentileKind, fraction: Fraction, descending: bool },
    /// The SUM of SQL. It refuses a finite floating total outside the range of its type, where `Sum` gives an infinity.
    SqlSum,
    StExtent, StCollect, StUnion, StMakeLine,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Both sums use the same catalog typing, irrespective of how they handle overflow.
pub open spec fn catalog<F>(op: AggregateOp<F>) -> I {
    match op {
        AggregateOp::Count => I::Count,
        AggregateOp::CountStar => I::CountStar,
        AggregateOp::Sum | AggregateOp::SqlSum => I::Sum,
        AggregateOp::Average => I::Avg,
        AggregateOp::Min => I::Min,
        AggregateOp::Max => I::Max,
        AggregateOp::Every => I::BoolAnd,
        AggregateOp::Any => I::BoolOr,
        AggregateOp::ArrayAgg => I::ArrayAgg,
        AggregateOp::VecAgg => I::VecAgg,
        AggregateOp::StExtent => I::StExtent,
        AggregateOp::StCollect => I::StCollect,
        AggregateOp::StUnion => I::StUnion,
        AggregateOp::StMakeLine => I::StMakeLine,
        AggregateOp::VariancePopulation => I::VarPop,
        AggregateOp::VarianceSample => I::VarSamp,
        AggregateOp::StddevPopulation => I::StddevPop,
        AggregateOp::StddevSample => I::StddevSamp,
        AggregateOp::Percentile { kind: PercentileKind::Continuous, .. } => I::PercentileCont,
        AggregateOp::Percentile { kind: PercentileKind::Discrete, .. } => I::PercentileDisc,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F> AggregateOp<F> {
    /// Returns the catalog identity whose AggregateDef owns this aggregate's typing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == catalog(*self)))]
    pub fn id(&self) -> I {
        match self {
            Self::Count => I::Count,
            Self::CountStar => I::CountStar,
            Self::Sum | Self::SqlSum => I::Sum,
            Self::Average => I::Avg,
            Self::Min => I::Min,
            Self::Max => I::Max,
            Self::ArrayAgg => I::ArrayAgg,
            Self::VecAgg => I::VecAgg,
            Self::StExtent => I::StExtent,
            Self::StCollect => I::StCollect,
            Self::StUnion => I::StUnion,
            Self::StMakeLine => I::StMakeLine,
            Self::Every => I::BoolAnd,
            Self::Any => I::BoolOr,
            Self::VariancePopulation => I::VarPop,
            Self::VarianceSample => I::VarSamp,
            Self::StddevPopulation => I::StddevPop,
            Self::StddevSample => I::StddevSamp,
            Self::Percentile { kind: PercentileKind::Continuous, .. } => I::PercentileCont,
            Self::Percentile { kind: PercentileKind::Discrete, .. } => I::PercentileDisc,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> (catalog(*self) is Count || catalog(*self) is Sum || catalog(*self) is Avg
            || catalog(*self) is Min || catalog(*self) is Max || catalog(*self) is ArrayAgg
            || catalog(*self) is StExtent || catalog(*self) is StCollect || catalog(*self) is StUnion || catalog(*self) is StMakeLine),
    ))]
    pub(crate) fn supports_distinct(&self) -> bool {
        matches!(self, Self::Count | Self::Sum | Self::SqlSum | Self::Average | Self::Min | Self::Max
            | Self::ArrayAgg | Self::StExtent | Self::StCollect | Self::StUnion | Self::StMakeLine)
    }

    /// Whether the aggregate can have an `ORDER BY`.
    /// An extent and a union answer alike in every order. The members of a collection and of a line keep the order of
    /// their inputs, unless `DISTINCT` drops some. Other rules speak of an aggregate that is not spatial.
    #[cfg_attr(verus_keep_ghost, verus_spec(ok => ensures
        ok <==> (order_by_empty
            || !(catalog(*self) is StExtent || catalog(*self) is StUnion
                || catalog(*self) is StCollect || catalog(*self) is StMakeLine)
            || (!distinct && (catalog(*self) is StCollect || catalog(*self) is StMakeLine))),
    ))]
    pub(crate) fn takes_order(&self, distinct: bool, order_by_empty: bool) -> bool {
        order_by_empty || match self {
            Self::StExtent | Self::StUnion => false,
            Self::StCollect | Self::StMakeLine => !distinct,
            _ => true,
        }
    }

    /// The factory symbol in a plan description agrees with the catalog identity.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match catalog(*self) {
            I::Count => out@ == "count"@,
            I::CountStar => out@ == "row-count"@,
            I::Sum => out@ == "sum"@,
            I::Avg => out@ == "avg"@,
            I::Min => out@ == "min"@,
            I::Max => out@ == "max"@,
            I::ArrayAgg => out@ == "array-agg"@,
            I::VecAgg => out@ == "vec_agg"@,
            I::StExtent => out@ == "st_extent"@,
            I::StCollect => out@ == "st_collect"@,
            I::StUnion => out@ == "st_union"@,
            I::StMakeLine => out@ == "st_makeline"@,
            I::BoolAnd => out@ == "every"@,
            I::BoolOr => out@ == "bool_or"@,
            I::VarPop => out@ == "var_pop"@,
            I::VarSamp => out@ == "var_samp"@,
            I::StddevPop => out@ == "stddev_pop"@,
            I::StddevSamp => out@ == "stddev_samp"@,
            I::PercentileCont => out@ == "percentile_cont"@,
            I::PercentileDisc => out@ == "percentile_disc"@,
            I::StringAgg | I::Extension(_) => false,
        },
    ))]
    pub fn name(&self) -> &str {
        match self {
            Self::Count => "count",
            Self::CountStar => "row-count",
            Self::Sum | Self::SqlSum => "sum",
            Self::Average => "avg",
            Self::Min => "min",
            Self::Max => "max",
            Self::ArrayAgg => "array-agg",
            Self::VecAgg => "vec_agg",
            Self::StExtent => "st_extent",
            Self::StCollect => "st_collect",
            Self::StUnion => "st_union",
            Self::StMakeLine => "st_makeline",
            Self::Every => "every",
            Self::Any => "bool_or",
            Self::VariancePopulation => "var_pop",
            Self::VarianceSample => "var_samp",
            Self::StddevPopulation => "stddev_pop",
            Self::StddevSample => "stddev_samp",
            Self::Percentile { kind: PercentileKind::Continuous, .. } => "percentile_cont",
            Self::Percentile { kind: PercentileKind::Discrete, .. } => "percentile_disc",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn aggregate_identity_and_distinct_depend_on_the_operation() {
    use AggregateOp as A;
    for (op, id, name, distinct) in [
        (A::CountStar, I::CountStar, "row-count", false),
        (A::Count, I::Count, "count", true),
        (A::SqlSum, I::Sum, "sum", true),
        (A::Sum, I::Sum, "sum", true),
        (A::ArrayAgg, I::ArrayAgg, "array-agg", true),
        (A::StExtent, I::StExtent, "st_extent", true),
        (A::StCollect, I::StCollect, "st_collect", true),
        (A::StUnion, I::StUnion, "st_union", true),
        (A::StMakeLine, I::StMakeLine, "st_makeline", true),
        (A::VecAgg, I::VecAgg, "vec_agg", false),
        (A::VarianceSample, I::VarSamp, "var_samp", false),
        (A::StddevPopulation, I::StddevPop, "stddev_pop", false),
        (A::Percentile { kind: PercentileKind::Continuous, fraction: 1, descending: false }, I::PercentileCont, "percentile_cont", false),
        (A::Percentile { kind: PercentileKind::Discrete, fraction: 2, descending: true }, I::PercentileDisc, "percentile_disc", false),
    ] {
        assert_eq!((op.id(), op.name(), op.supports_distinct()), (id, name, distinct));
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_collection_without_distinct_keeps_the_order_of_its_inputs() {
    use AggregateOp as A;
    for (op, plain, distinct) in [
        (A::<u8>::StExtent, false, false),
        (A::StUnion, false, false),
        (A::StCollect, true, false),
        (A::StMakeLine, true, false),
        (A::ArrayAgg, true, true),
    ] {
        assert_eq!((op.takes_order(false, false), op.takes_order(true, false)), (plain, distinct));
        assert!(op.takes_order(true, true));
    }
}
