//! Arrow traversal visits values, validity, then children. Byte counts saturate.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Visit {
    Value(usize),
    Validity,
    Child(usize),
    Done,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn child_start(children: usize) -> Visit {
    if children == 0 { Visit::Done } else { Visit::Child(0) }
}

pub(crate) open spec fn tail(validity: bool, children: usize) -> Visit {
    if validity { Visit::Validity } else { child_start(children) }
}

pub open spec fn charged(held: u64, bytes: u64) -> int {
    if held + bytes > u64::MAX { u64::MAX as int } else { held + bytes }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == child_start(children),
))]
pub(crate) fn first_child(children: usize) -> Visit {
    if children > 0 { Visit::Child(0) } else { Visit::Done }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tail(validity, children),
))]
pub(crate) fn after_values(validity: bool, children: usize) -> Visit {
    if validity { Visit::Validity } else { first_child(children) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if values == 0 { tail(validity, children) } else { Visit::Value(0) },
))]
pub(crate) fn start(values: usize, validity: bool, children: usize) -> Visit {
    if values > 0 { Visit::Value(0) } else { after_values(validity, children) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(next) => next == index + 1 && next < count,
        None => index + 1 >= count,
    },
))]
pub(crate) fn successor(index: usize, count: usize) -> Option<usize> {
    if index < count && index + 1 < count { Some(index + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (index + 1 < values ==> out == Visit::Value((index + 1) as usize)),
        (index + 1 >= values ==> out == tail(validity, children)),
))]
pub(crate) fn after_value(index: usize, values: usize, validity: bool, children: usize) -> Visit {
    match successor(index, values) {
        Some(next) => Visit::Value(next),
        None => after_values(validity, children),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (index + 1 < children ==> out == Visit::Child((index + 1) as usize)),
        (index + 1 >= children ==> out == Visit::Done),
))]
pub(crate) fn after_child(index: usize, children: usize) -> Visit {
    match successor(index, children) {
        Some(next) => Visit::Child(next),
        None => Visit::Done,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == length as int,
))]
pub(crate) fn buffer_bytes(length: usize) -> u64 {
    length as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == charged(held, length as u64),
))]
pub(crate) fn decoded(held: u64, length: usize) -> u64 {
    let bytes = buffer_bytes(length);
    if bytes > u64::MAX - held { u64::MAX } else { held + bytes }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn validity_precedes_children_even_without_value_buffers() {
    assert!(matches!(start(0, true, 1), Visit::Validity));
    assert!(matches!(after_value(1, 2, false, 1), Visit::Child(0)));
    assert!(matches!(after_child(0, 1), Visit::Done));
    assert_eq!(successor(usize::MAX, usize::MAX), None);
    assert_eq!(decoded(u64::MAX - 1, 2), u64::MAX);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        at matches Visit::Value(i) ==> out == if i + 1 < values {
            Visit::Value((i + 1) as usize)
        } else { tail(validity, children) },
        at is Validity ==> out == child_start(children),
        at matches Visit::Child(i) ==> out == if i + 1 < children {
            Visit::Child((i + 1) as usize)
        } else { Visit::Done },
        at is Done ==> out is Done,
))]
pub(crate) fn next_visit(at: Visit, values: usize, validity: bool, children: usize) -> Visit {
    match at {
        Visit::Value(index) => after_value(index, values, validity, children),
        Visit::Validity => first_child(children),
        Visit::Child(index) => after_child(index, children),
        Visit::Done => Visit::Done,
    }
}

#[cfg(test)]
#[test]
fn last_value_leads_to_validity_then_child() {
    assert!(matches!(next_visit(Visit::Value(1), 2, true, 1), Visit::Validity));
    assert!(matches!(next_visit(Visit::Validity, 2, true, 1), Visit::Child(0)));
    assert!(matches!(next_visit(Visit::Child(0), 2, true, 1), Visit::Done));
}
