//! Total projection choices shared by declaration checks and index construction.

use rtdb_schema::model::{ColumnType, OnExpire};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TotalOrder {
    Folded(bool),
    Kept,
    Ordinary,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Folded <==> expire is Fold,
        out matches TotalOrder::Folded(retain) ==> retain == keeps_erased,
        out is Kept <==> (expire is Drop && keeps_erased),
        out is Ordinary <==> (expire is Drop && !keeps_erased),
))]
pub(super) fn total_order(expire: OnExpire, keeps_erased: bool) -> TotalOrder {
    match expire {
        OnExpire::Fold => TotalOrder::Folded(keeps_erased),
        OnExpire::Drop if keeps_erased => TotalOrder::Kept,
        OnExpire::Drop => TotalOrder::Ordinary,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SumType {
    Int64,
    Decimal { precision: u8, scale: u8 },
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (ty is Int64 || ty is Decimal),
        out == Some(SumType::Int64) <==> ty is Int64,
        out matches Some(SumType::Decimal { precision, scale }) ==>
            *ty == (ColumnType::Decimal { precision, scale }),
))]
pub(super) fn sum_type(ty: &ColumnType) -> Option<SumType> {
    match ty {
        ColumnType::Int64 => Some(SumType::Int64),
        ColumnType::Decimal { precision, scale } => Some(SumType::Decimal { precision: *precision, scale: *scale }),
        ColumnType::Bool | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary
        | ColumnType::Timestamp | ColumnType::Id | ColumnType::Vector { .. } | ColumnType::Point
        | ColumnType::List(_) | ColumnType::Struct(_) | ColumnType::Geometry => None,
    }
}

#[test]
fn total_projection_preserves_retention_and_decimal_shape() {
    assert_eq!(total_order(OnExpire::Fold, true), TotalOrder::Folded(true));
    assert_eq!(total_order(OnExpire::Fold, false), TotalOrder::Folded(false));
    assert_eq!(total_order(OnExpire::Drop, true), TotalOrder::Kept);
    assert_eq!(total_order(OnExpire::Drop, false), TotalOrder::Ordinary);
    assert_eq!(sum_type(&ColumnType::Int64), Some(SumType::Int64));
    assert_eq!(sum_type(&ColumnType::Float64), None);
    assert_eq!(sum_type(&ColumnType::Decimal { precision: 12, scale: 3 }), Some(SumType::Decimal { precision: 12, scale: 3 }));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> kind is Ordered,
        out.1 <==> kind is Spatial,
))]
pub(super) fn recipe_inputs(kind: &rtdb_schema::model::IndexKind) -> (bool, bool) {
    use rtdb_schema::model::IndexKind;
    match kind {
        IndexKind::Ordered { .. } => (true, false),
        IndexKind::Spatial { .. } => (false, true),
        IndexKind::Total { .. } | IndexKind::Text { .. } | IndexKind::Vector { .. } => (false, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> ty is Vector,
        out matches Some(dims) ==> *ty == (ColumnType::Vector { dims }),
))]
pub(super) fn dimensions(ty: &ColumnType) -> Option<u16> {
    match ty {
        ColumnType::Vector { dims } => Some(*dims),
        ColumnType::Bool | ColumnType::Float64 | ColumnType::Utf8 | ColumnType::Binary
        | ColumnType::Timestamp | ColumnType::Id | ColumnType::Decimal { .. } | ColumnType::Point
        | ColumnType::List(_) | ColumnType::Struct(_) | ColumnType::Geometry | ColumnType::Int64 => None,
    }
}
