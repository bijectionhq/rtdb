//! Bounded footprint union and the precision of one batch of standing reads.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Merge<T> { Keep, Database, Take(T), Union(T, T) }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Batch<T> { Table, Rows(T) }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn joined<T>(held: Option<(T, usize)>, read: Option<(T, usize)>) -> Merge<T> {
    match held {
        None => Merge::Keep,
        Some((old, n)) => match read {
            None => Merge::Database,
            Some((new, m)) => if m == 0 { Merge::Keep }
                else if n == 0 { Merge::Take(new) }
                else { Merge::Union(old, new) },
        },
    }
}

pub(crate) open spec fn precision<T>(rows: T, count: usize, limit: usize) -> Option<Batch<T>> {
    if count == 0 { None }
    else if count > limit { Some(Batch::Table) }
    else { Some(Batch::Rows(rows)) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count == 0,
))]
pub(crate) fn empty(count: usize) -> bool {
    count == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held == 0 { Merge::Take(new) } else { Merge::Union(old, new) },
))]
pub(crate) fn combine<T>(old: T, new: T, held: usize) -> Merge<T> {
    if empty(held) { Merge::Take(new) } else { Merge::Union(old, new) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(Some(old), Some(new)),
))]
pub(crate) fn bounded<T>(old: (T, usize), new: (T, usize)) -> Merge<T> {
    if empty(new.1) { Merge::Keep } else { combine(old.0, new.0, old.1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(Some(old), read),
))]
pub(crate) fn extend<T>(old: (T, usize), read: Option<(T, usize)>) -> Merge<T> {
    match read { Some(new) => bounded(old, new), None => Merge::Database }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(held, read),
))]
pub(crate) fn merge<T>(held: Option<(T, usize)>, read: Option<(T, usize)>) -> Merge<T> {
    match held { Some(old) => extend(old, read), None => Merge::Keep }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > limit,
))]
pub(crate) fn exceeds_limit(count: usize, limit: usize) -> bool {
    limit < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count > limit { Batch::Table } else { Batch::Rows(rows) },
))]
pub(crate) fn batch<T>(rows: T, count: usize, limit: usize) -> Batch<T> {
    if exceeds_limit(count, limit) { Batch::Table } else { Batch::Rows(rows) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == precision(rows, count, limit),
))]
pub(crate) fn iid_read<T>(rows: T, count: usize, limit: usize) -> Option<Batch<T>> {
    if empty(count) { None } else { Some(batch(rows, count, limit)) }
}
