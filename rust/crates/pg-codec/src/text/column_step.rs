//! PostgreSQL column layouts, dense union offsets and list validity.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Scalar {
    Small,
    Integer,
    Big,
    Real,
    Double,
    Time,
    Duration,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ArrayKind {
    Integer,
    Big,
    Text,
    Real,
    Double,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Layout {
    Boolean,
    Scalar(Scalar),
    Array(ArrayKind),
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn column(oid: u32) -> Layout {
    if oid == 16 { Layout::Boolean } else
    if oid == 21 { Layout::Scalar(Scalar::Small) } else
    if oid == 23 { Layout::Scalar(Scalar::Integer) } else
    if oid == 20 { Layout::Scalar(Scalar::Big) } else
    if oid == 700 { Layout::Scalar(Scalar::Real) } else
    if oid == 701 { Layout::Scalar(Scalar::Double) } else
    if oid == 1083 { Layout::Scalar(Scalar::Time) } else
    if oid == 11112 { Layout::Scalar(Scalar::Duration) } else
    if oid == 1007 { Layout::Array(ArrayKind::Integer) } else
    if oid == 1016 { Layout::Array(ArrayKind::Big) } else
    if oid == 1009 { Layout::Array(ArrayKind::Text) } else
    if oid == 1021 { Layout::Array(ArrayKind::Real) } else
    if oid == 1022 { Layout::Array(ArrayKind::Double) } else
    { Layout::Other }
}

pub(crate) open spec fn plain_text(oid: u32, known: bool) -> bool {
    !known || oid == 25 || oid == 1042 || oid == 1043
}

pub(crate) open spec fn erase_type(keep: bool, nulls: usize, len: usize) -> bool {
    nulls == len && !keep
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == column(oid),
))]
pub(super) fn layout(oid: u32) -> Layout {
    match oid {
        16 => Layout::Boolean,
        21 => Layout::Scalar(Scalar::Small),
        23 => Layout::Scalar(Scalar::Integer),
        20 => Layout::Scalar(Scalar::Big),
        700 => Layout::Scalar(Scalar::Real),
        701 => Layout::Scalar(Scalar::Double),
        1083 => Layout::Scalar(Scalar::Time),
        11112 => Layout::Scalar(Scalar::Duration),
        1007 => Layout::Array(ArrayKind::Integer),
        1016 => Layout::Array(ArrayKind::Big),
        1009 => Layout::Array(ArrayKind::Text),
        1021 => Layout::Array(ArrayKind::Real),
        1022 => Layout::Array(ArrayKind::Double),
        _ => Layout::Other,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> plain_text(oid, known),
))]
pub(super) fn use_text(oid: u32, known: bool) -> bool {
    !known || matches!(oid, 25 | 1042 | 1043)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dimension || nested),
))]
pub(super) fn text_array(dimension: bool, nested: bool) -> bool {
    dimension || nested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.1 == (existing is None),
        out.0 == match existing { Some(i) => i, None => count },
))]
pub(super) fn leg_slot(existing: Option<usize>, count: usize) -> (usize, bool) {
    match existing {
        Some(i) => (i, false),
        None => (count, true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lists == 0,
))]
pub(super) fn text_only(lists: usize) -> bool {
    lists == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> erase_type(keep, nulls, len),
))]
pub(super) fn null_child(keep: bool, nulls: usize, len: usize) -> bool {
    !keep && nulls == len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> nulls > 0,
))]
pub(super) fn child_nullable(nulls: usize) -> bool {
    nulls != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (exists|i: int| 0 <= i < present@.len() && !(#[trigger] present@[i])),
))]
pub(super) fn needs_validity(present: &[bool]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= present@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] present@[j],
        decreases present@.len() - i,
    ))]
    while i < present.len() {
        if !present[i] { return true; }
        i += 1;
    }
    false
}
