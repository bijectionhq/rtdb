//! Receipt traversal and operator advice for unreadable lifecycle records.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn present(index: int, count: int) -> bool {
    0 <= index < count
}

pub open spec fn unsupported(name: bool, kind: bool) -> bool {
    name && kind
}

pub open spec fn guidance<T>(format: bool, read: (T, T), remove: (T, T)) -> (T, T) {
    if format { (read.0, remove.0) } else { (read.1, remove.1) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if present(index as int, count as int) { Some(index) } else { None },
))]
pub(crate) fn receipt_at(index: usize, count: usize) -> Option<usize> {
    if index < count { Some(index) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count == 0 { None } else { Some(0usize) },
))]
pub(crate) fn first(count: usize) -> Option<usize> {
    receipt_at(0, count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> index + 1 < count,
        out matches Some(next) ==> next == index + 1,
))]
pub(crate) fn following(index: usize, count: usize) -> Option<usize> {
    if index < count { receipt_at(index + 1, count) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> actual@ == expected@,
))]
pub(crate) fn same_name(actual: &str, expected: &str) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unsupported(actual@ == expected@, kind_matches),
))]
pub(crate) fn unknown_format(actual: &str, expected: &str, kind_matches: bool) -> bool {
    same_name(actual, expected) && kind_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if format { choices.0 } else { choices.1 },
))]
pub(crate) fn recovery<T>(format: bool, choices: (T, T)) -> T {
    if format { choices.0 } else { choices.1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if format { conditions.0 } else { conditions.1 },
))]
pub(crate) fn removal<T>(format: bool, conditions: (T, T)) -> T {
    if format { conditions.0 } else { conditions.1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == guidance(format, read, remove),
))]
pub(crate) fn advice<T>(format: bool, read: (T, T), remove: (T, T)) -> (T, T) {
    (recovery(format, read), removal(format, remove))
}
