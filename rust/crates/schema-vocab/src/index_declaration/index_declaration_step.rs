//! When two index declarations define one index.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
