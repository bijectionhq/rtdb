//! Catalog lookup returns one identity together with its callable kind.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::scalar_id::{ExtensionFnId, ScalarId};

/// Closed identity for every aggregate function (aliases resolve to these canonical ids).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum AggregateId {
    Count,
    CountStar,
    Sum,
    Avg,
    Min,
    Max,
    BoolAnd,
    BoolOr,
    ArrayAgg,
    StringAgg,
    VarPop,
    VarSamp,
    StddevPop,
    StddevSamp,
    PercentileCont,
    PercentileDisc,
    VecAgg,
    StExtent,
    StCollect,
    StUnion,
    StMakeLine,
    Extension(ExtensionFnId),
}

/// Closed identity for every window-only function (a window node holds `WindowId` or `AggregateId`).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum WindowId {
    RowNumber,
    Rank,
    DenseRank,
    PercentRank,
    CumeDist,
    Ntile,
    Lag,
    Lead,
    FirstValue,
    LastValue,
    NthValue,
    Extension(ExtensionFnId),
}

/// Closed identity for every table-valued function (`range`/`generate_series` are table functions, M8).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum TableFnId {
    Range,
    GenerateSeries,
    Unnest,
    Extension(ExtensionFnId),
}

/// Surface-free resolution result from [`crate::FunctionCatalog::resolve`].
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Resolved {
    Scalar(ScalarId),
    Aggregate(AggregateId),
    Window(WindowId),
    Table(TableFnId),
}

/// Signatures of the built-in windows. The value forms return their first argument made nullable.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WindowSignature {
    NullaryInteger,
    NullaryFraction,
    IntegerToInteger,
    OffsetValue,
    SingleValue,
    IndexedValue,
}

use self::{WindowId as W, WindowSignature as S};

/// Every built-in has one catalog spelling and one signature. Extensions register separately.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() == 11,
    out@[0].0 is RowNumber && out@[0].1@ == "row_number"@ && out@[0].2 is NullaryInteger,
    out@[1].0 is Rank && out@[1].1@ == "rank"@ && out@[1].2 is NullaryInteger,
    out@[2].0 is DenseRank && out@[2].1@ == "dense_rank"@ && out@[2].2 is NullaryInteger,
    out@[3].0 is PercentRank && out@[3].1@ == "percent_rank"@ && out@[3].2 is NullaryFraction,
    out@[4].0 is CumeDist && out@[4].1@ == "cume_dist"@ && out@[4].2 is NullaryFraction,
    out@[5].0 is Ntile && out@[5].1@ == "ntile"@ && out@[5].2 is IntegerToInteger,
    out@[6].0 is Lag && out@[6].1@ == "lag"@ && out@[6].2 is OffsetValue,
    out@[7].0 is Lead && out@[7].1@ == "lead"@ && out@[7].2 is OffsetValue,
    out@[8].0 is FirstValue && out@[8].1@ == "first_value"@ && out@[8].2 is SingleValue,
    out@[9].0 is LastValue && out@[9].1@ == "last_value"@ && out@[9].2 is SingleValue,
    out@[10].0 is NthValue && out@[10].1@ == "nth_value"@ && out@[10].2 is IndexedValue,
))]
pub(crate) fn window_signatures() -> [(WindowId, &'static str, WindowSignature); 11] {
    [
        (W::RowNumber, "row_number", S::NullaryInteger),
        (W::Rank, "rank", S::NullaryInteger),
        (W::DenseRank, "dense_rank", S::NullaryInteger),
        (W::PercentRank, "percent_rank", S::NullaryFraction),
        (W::CumeDist, "cume_dist", S::NullaryFraction),
        (W::Ntile, "ntile", S::IntegerToInteger),
        (W::Lag, "lag", S::OffsetValue),
        (W::Lead, "lead", S::OffsetValue),
        (W::FirstValue, "first_value", S::SingleValue),
        (W::LastValue, "last_value", S::SingleValue),
        (W::NthValue, "nth_value", S::IndexedValue),
    ]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (signature is NullaryInteger || signature is IntegerToInteger) ==> out == integer,
    (signature is NullaryFraction) ==> out == fraction,
    (signature is OffsetValue || signature is SingleValue || signature is IndexedValue) ==> out == value,
))]
pub(crate) fn window_result<T>(signature: WindowSignature, integer: T, fraction: T, value: T) -> T {
    match signature {
        WindowSignature::NullaryInteger | WindowSignature::IntegerToInteger => integer,
        WindowSignature::NullaryFraction => fraction,
        WindowSignature::OffsetValue | WindowSignature::SingleValue | WindowSignature::IndexedValue => value,
    }
}
