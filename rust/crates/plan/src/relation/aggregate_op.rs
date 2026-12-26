//! Aggregate identity is independent of the expression that supplies the percentile fraction.

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum PercentileKind { Continuous, Discrete }

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum AggregateOp<Fraction> {
    Count, CountStar, Sum, Average, Min, Max, ArrayAgg, VecAgg, Every, Any,
    VariancePopulation, VarianceSample, StddevPopulation, StddevSample,
    /// Sorts the nonnull column in `AggregateExpr.argument`; DISTINCT and `AggregateExpr.order_by` must be absent.
    /// Continuous output is nullable F64; discrete output retains the nullable input type.
    Percentile { kind: PercentileKind, fraction: Fraction, descending: bool },
    /// The SUM of SQL. It refuses a finite floating total outside the range of its type, where `Sum` gives an infinity.
    SqlSum,
}
