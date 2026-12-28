//! Frame admission, padding, directory positions and allocation growth.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordered(cursor: usize, end: usize) -> bool { cursor <= end }
pub open spec fn within(index: usize, count: usize) -> bool { index < count }
pub open spec fn sealed(written: usize, count: usize) -> bool { written == count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (offset == 0),
))]
pub(crate) fn aligned_base(offset: usize) -> bool {
    offset == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (header <= size <= u32::MAX),
))]
pub(crate) fn frame_size(size: usize, header: usize) -> bool {
    header <= size && size <= u32::MAX as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (version == 1),
))]
pub(crate) fn supported(version: usize) -> bool {
    version == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (start == cursor),
))]
pub(crate) fn starts_at(start: usize, cursor: usize) -> bool {
    start == cursor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordered(cursor, end)),
))]
pub(crate) fn field_end(cursor: usize, end: usize) -> bool {
    cursor <= end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (forall|i: int| 0 <= i < bytes@.len() ==> #[trigger] bytes@[i] == 0),
))]
pub(crate) fn zero_padding(bytes: &[u8]) -> bool {
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= bytes@.len(),
            forall|i: int| 0 <= i < next ==> #[trigger] bytes@[i] == 0,
        decreases bytes@.len() - next,
    ))]
    while next < bytes.len() {
        if bytes[next] != 0 {
            return false;
        }
        next += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cursor == size),
))]
pub(crate) fn consumed(cursor: usize, size: usize) -> bool {
    cursor == size
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (within(index, count)),
))]
pub(crate) fn has_entry(index: usize, count: usize) -> bool {
    index < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sealed(written, count)),
))]
pub(crate) fn complete(written: usize, count: usize) -> bool {
    written == count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> header + index * stride <= usize::MAX,
        out matches Some(at) ==> at == header + index * stride,
))]
pub(crate) fn entry_at(index: usize, header: usize, stride: usize) -> Option<usize> {
    header.checked_add(index.checked_mul(stride)?)
}

/// Exclusive byte bounds relative to the frame, independent of the allocation's alignment slack.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> header + index * stride + stride <= usize::MAX,
        out matches Some(span) ==> span.0 == header + index * stride && span.1 == span.0 + stride,
))]
pub(crate) fn entry_span(index: usize, header: usize, stride: usize) -> Option<(usize, usize)> {
    let at = entry_at(index, header, stride)?;
    Some((at, at.checked_add(stride)?))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires length <= capacity,
    ensures out is Some <==> needed > capacity,
        out matches Some(extra) ==> length + extra == needed,
))]
pub(crate) fn growth(needed: usize, capacity: usize, length: usize) -> Option<usize> {
    if needed > capacity { Some(needed - length) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> cursor + length <= usize::MAX,
        out matches Some(end) ==> end == cursor + length,
))]
pub(crate) fn field_limit(cursor: usize, length: usize) -> Option<usize> {
    cursor.checked_add(length)
}
