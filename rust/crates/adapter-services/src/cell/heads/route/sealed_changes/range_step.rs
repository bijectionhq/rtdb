//! Which range of changes a sealed database reads, and what its cuts say on the wire.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time that a cut states. The empty cut has none.
pub open spec fn stated(position: u64, time: i64) -> Option<i64> { if position > 0 { Some(time) } else { None } }

/// The time that a stated one stands for.
pub open spec fn told(time: Option<i64>) -> i64 { if time is Some { time->Some_0 } else { i64::MIN } }

}

/// The last position that a read asks for: the one that it names, or else the `last` that there can be.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures through matches Some(through) ==> out == through, through is None ==> out == last,
))]
pub(super) fn target(through: Option<u64>, last: u64) -> u64 {
    match through {
        Some(through) => through,
        None => last,
    }
}

/// Whether a cursor asks for changes that the archive has dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> after < floor))]
pub(super) fn is_below_floor(after: u64, floor: u64) -> bool {
    after < floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stated(position, time)))]
pub(super) fn cut_time(position: u64, time: i64) -> Option<i64> {
    if position > 0 { Some(time) } else { None }
}

/// The time of a cut that the wire tells. A cut that states none lies before every instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(time)))]
pub(super) fn told_time(time: Option<i64>) -> i64 {
    match time {
        Some(time) => time,
        None => i64::MIN,
    }
}

/// Whether a sealed read may ask for the changes of one owner: it names no writer, and all its interests are in the owner's table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> no_writer && one_table))]
pub(super) fn reads_owner(no_writer: bool, one_table: bool) -> bool {
    no_writer && one_table
}

/// Whether the live seat is that of the owner that the certificate is about.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seat == owner && same_database))]
pub(super) fn is_certified_seat(seat: u32, owner: u32, same_database: bool) -> bool {
    seat == owner && same_database
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if all { None } else { Some(cells) },
))]
pub(crate) fn owner_cells<T>(all: bool, cells: T) -> Option<T> {
    if all { None } else { Some(cells) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if live { local } else { home },
))]
pub(crate) fn owner_catalog<T>(live: bool, local: T, home: T) -> T {
    if live { local } else { home }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if empty { None } else { Some(selections) },
))]
pub(crate) fn registry_selections<T>(empty: bool, selections: T) -> Option<T> {
    if empty { None } else { Some(selections) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn owner_and_registry_reads_preserve_their_scope() {
    assert_eq!(owner_cells(true, 8), None);
    assert_eq!(owner_cells(false, 8), Some(8));
    assert_eq!(owner_catalog(true, 1, 2), 1);
    assert_eq!(owner_catalog(false, 1, 2), 2);
    assert_eq!(registry_selections(false, 3), Some(3));
    assert_eq!(registry_selections(true, 3), None);
}
