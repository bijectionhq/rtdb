//! What a snapshot of the open databases weighs, and what a lookup in the catalog says of a placement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a container beside its rows.
pub(super) open spec fn container() -> int { 256 }

/// The bytes of a snapshot of `count` rows: twice each row, since a container that grew holds up to twice its rows.
pub(super) open spec fn weighs(count: int, row: int) -> int { count * (row * 2) + container() }

}

/// The bytes that a snapshot reserves for one row of `row` bytes. None where no address holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == row * 2,
        out is None ==> row * 2 > usize::MAX,
))]
pub(super) fn row_room(row: usize) -> Option<usize> {
    row.checked_mul(2)
}

/// The bytes of a container with rows of `rows` bytes. None where no address holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(bytes) ==> bytes == rows + container(),
        out is None ==> rows + container() > usize::MAX,
))]
pub(super) fn with_container(rows: usize) -> Option<usize> {
    rows.checked_add(256)
}

/// The bytes that a snapshot of `count` rows of `row` bytes reserves. None where they are more than any address holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out matches Some(bytes) ==> bytes == weighs(count as int, row as int),
))]
pub(super) fn snapshot_room(count: usize, row: usize) -> Option<usize> {
    match row_room(row) {
        Some(each) => match count.checked_mul(each) {
            Some(rows) => with_container(rows),
            None => None,
        },
        None => None,
    }
}

/// Whether a lookup found what was asked for. `same` says of an entry whether it is that one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same == Some(true),
))]
pub(super) fn finds(same: Option<bool>) -> bool {
    match same {
        Some(same) => same,
        None => false,
    }
}

/// Whether an attachment ends the reopen that is under way of its name. `continues` says of such a reopen whether the
/// attachment goes on with its placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> continues == Some(false),
))]
pub(super) fn supersedes(continues: Option<bool>) -> bool {
    match continues {
        Some(continues) => !continues,
        None => false,
    }
}
