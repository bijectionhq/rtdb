//! Framing, drop-order tags and subject binding of a database end statement.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 16))]
pub(super) fn statement_items() -> u64 {
    16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 16))]
pub(super) fn is_statement(count: u64) -> bool {
    count == statement_items()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == 2))]
pub(super) fn shared_cut_items() -> u64 {
    2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 2))]
pub(super) fn is_shared_cut(count: u64) -> bool {
    count == shared_cut_items()
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OrderItem {
    ByNobody,
    ReadDigest,
}

/// After the null check, false states no order. True has no meaning and a non-boolean must carry a digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> marker == Some(true),
        out == Some(OrderItem::ByNobody) <==> marker == Some(false),
        out == Some(OrderItem::ReadDigest) <==> marker is None,
))]
pub(super) fn order_item(marker: Option<bool>) -> Option<OrderItem> {
    match marker {
        Some(false) => Some(OrderItem::ByNobody),
        Some(true) => None,
        None => Some(OrderItem::ReadDigest),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (database && birth)))]
pub(super) fn names_birth(database: bool, birth: bool) -> bool {
    database && birth
}
