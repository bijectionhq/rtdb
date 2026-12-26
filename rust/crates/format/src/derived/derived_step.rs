//! When a derived record covers a view, when two index declarations define one index, and which bytes are a build id.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a record of the format `held` covers a reader of the format `read`, whose view may be the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held == read && same_view),
))]
pub(super) fn covers(held: u32, read: u32, same_view: bool) -> bool {
    held == read && same_view
}

/// Whether two declarations stand at one address: a table and a name on it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && name),
))]
pub(super) fn same_address(table: bool, name: bool) -> bool {
    table && name
}

/// Whether two declarations divide the rows alike.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns && partitions),
))]
pub(super) fn same_columns(columns: bool, partitions: bool) -> bool {
    columns && partitions
}

/// Whether two declarations at `address` define one index. The generation that declared them does not matter.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (address && kind && columns && spec),
))]
pub(super) fn same_definition(address: bool, kind: bool, columns: bool, spec: bool) -> bool {
    address && kind && columns && spec
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == 16,
))]
pub(super) fn is_build_length(length: usize) -> bool {
    length == 16
}

/// The build id that these bytes are, byte for byte.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() == 16,
        out matches Some(id) ==> (forall|j: int| 0 <= j < 16 ==> #[trigger] id@[j] == bytes@[j]),
))]
pub(super) fn build_bytes(bytes: &[u8]) -> Option<[u8; 16]> {
    if !is_build_length(bytes.len()) { return None; }
    let mut id = [0u8; 16];
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 16,
            next <= 16,
            forall|j: int| 0 <= j < next ==> #[trigger] id@[j] == bytes@[j],
        decreases 16 - next,
    ))]
    while next < 16 {
        id[next] = bytes[next];
        next += 1;
    }
    Some(id)
}
