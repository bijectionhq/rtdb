//! Typed column reads, nullable physical cells and decimal coefficients.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bare<T>(extension: bool, cell: T) -> Option<T> {
    if extension { None } else { Some(cell) }
}

pub open spec fn present<T>(null: bool, cell: T) -> Option<T> {
    if !null { Some(cell) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bare(extension, cell),
))]
pub(crate) fn plain<T>(extension: bool, cell: T) -> Option<T> {
    if !extension { Some(cell) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == present(null, cell),
))]
pub(crate) fn non_null<T>(null: bool, cell: T) -> Option<T> {
    if null { None } else { Some(cell) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0),
))]
pub(crate) fn visible_label(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if undefined { None } else { Some(units) },
))]
pub(crate) fn units_column<T>(undefined: bool, units: T) -> Option<T> {
    if undefined { None } else { Some(units) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match stored { Some(value) => value, None => Ok(null) },
))]
pub(crate) fn column_or_null<T, E>(stored: Option<Result<T, E>>, null: T) -> Result<T, E> {
    match stored { Some(result) => result, None => Ok(null) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bits == 128),
))]
pub(crate) fn decimal_width(bits: u16) -> bool {
    bits == 128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|i: int| 0 <= i < 16 ==> #[trigger] out@[i] == bytes@[16 + i],
))]
#[allow(clippy::indexing_slicing, reason = "The coefficient occupies the last sixteen bytes.")]
pub(crate) fn coefficient(bytes: &[u8; 32]) -> [u8; 16] {
    let mut low = [0u8; 16];
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] low@[j] == bytes@[16 + j],
        decreases 16 - i,
    ))]
    while i < 16 {
        low[i] = bytes[16 + i];
        i += 1;
    }
    low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (list || fixed),
))]
pub(crate) fn vector_layout(list: bool, fixed: bool) -> bool {
    list || fixed
}
