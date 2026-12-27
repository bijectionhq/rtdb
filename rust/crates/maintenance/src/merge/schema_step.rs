//! Recency layout, spill-safe field types and input union selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum FieldKind {
    Supported,
    Fixed(i32),
    Unsupported,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded<T>(recent: bool, width: T) -> Option<T> {
    if recent { Some(width) } else { None }
}

pub open spec fn contributes(put: bool, fields: Option<usize>) -> bool {
    put && fields != Some(0usize)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> partition is Some,
))]
pub(crate) fn partitioned<P>(partition: Option<P>) -> bool {
    partition.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 <==> partition is Some,
        out.1 == encoded(out.0, width),
))]
pub(crate) fn recency_layout<P, W>(partition: Option<P>, width: W) -> (bool, Option<W>) {
    let recent = partitioned(partition);
    (recent, if recent { Some(width) } else { None })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> width >= 1,
))]
pub(crate) fn valid_width(width: i32) -> bool {
    width > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match field {
        FieldKind::Supported => true,
        FieldKind::Fixed(width) => width > 0,
        FieldKind::Unsupported => false,
    },
))]
pub(crate) fn retainable(field: FieldKind) -> bool {
    match field {
        FieldKind::Supported => true,
        FieldKind::Fixed(width) => valid_width(width),
        FieldKind::Unsupported => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fields != Some(false),
))]
pub(crate) fn retains_put(fields: Option<bool>) -> bool {
    match fields { Some(safe) => safe, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fields == Some(0usize),
))]
pub(crate) fn empty_struct(fields: Option<usize>) -> bool {
    match fields { Some(count) => count == 0, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> contributes(put, fields),
))]
pub(crate) fn include_leg(put: bool, fields: Option<usize>) -> bool {
    put && !empty_struct(fields)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0,
))]
pub(crate) fn needs_join(count: usize) -> bool {
    count != 0
}

/// Pad only columns promised by the merged schema that the copied events did not supply.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (required && !present),
))]
pub(crate) fn pad_column(required: bool, present: bool) -> bool {
    required && !present
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn padding_only_fills_a_missing_required_column() {
    assert!(pad_column(true, false));
    assert!(!pad_column(false, false));
    assert!(!pad_column(true, true));
    assert!(!pad_column(false, true));
}
