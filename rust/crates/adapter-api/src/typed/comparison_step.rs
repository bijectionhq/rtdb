//! The six comparison operators shared by filter encoding and decoding.

use rtdb_typed_model::filter::Compare;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn comparison_code(op: Compare, tag: i32) -> bool {
    ||| op is Eq && tag == 0
    ||| op is Ne && tag == 1
    ||| op is Lt && tag == 2
    ||| op is Le && tag == 3
    ||| op is Gt && tag == 4
    ||| op is Ge && tag == 5
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures comparison_code(op, out)))]
pub(super) fn tag(op: Compare) -> i32 {
    match op {
        Compare::Eq => 0,
        Compare::Ne => 1,
        Compare::Lt => 2,
        Compare::Le => 3,
        Compare::Gt => 4,
        Compare::Ge => 5,
    }
}

/// Zero is equality. Only an absent field is missing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (0 <= tag && tag <= 5),
    out matches Some(op) ==> comparison_code(op, tag),
))]
pub(super) fn operator(tag: i32) -> Option<Compare> {
    match tag {
        0 => Some(Compare::Eq),
        1 => Some(Compare::Ne),
        2 => Some(Compare::Lt),
        3 => Some(Compare::Le),
        4 => Some(Compare::Gt),
        5 => Some(Compare::Ge),
        _ => None,
    }
}
