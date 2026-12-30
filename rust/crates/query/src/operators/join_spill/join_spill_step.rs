//! What a spilled join input charges, when its blocks and frames close, and which of its columns are written as they are.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The only index is read after the length was compared.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `count` slots of `size` bytes and `beside` bytes that do not grow with them.
pub(super) open spec fn charge(count: usize, size: usize, beside: usize) -> int {
    count * size + beside
}

/// The scratch of one dealt batch: a list for each part and the places of each row.
pub(super) open spec fn dealt(parts: usize, list: usize, rows: usize, row: usize) -> int {
    parts * list + rows * row
}

/// The frame of a record is this one byte.
pub(super) open spec fn names_record(marker: Seq<u8>) -> bool {
    marker.len() == 1 && marker[0] == 3
}

}

/// The bytes of `count` slots of `size` bytes and of what stands beside them, or `None` where no `usize` says them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == charge(count, size, beside),
    out is None <==> charge(count, size, beside) > usize::MAX,
))]
pub(super) fn charge_bytes(count: usize, size: usize, beside: usize) -> Option<usize> {
    match count.checked_mul(size) {
        Some(bytes) => bytes.checked_add(beside),
        None => None,
    }
}

/// The charge of the two forms of a schema that take `logical` bytes in one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == 16 * logical + 4096,
    out is None <==> 16 * logical + 4096 > usize::MAX,
))]
pub(super) fn schema_bytes(logical: usize) -> Option<usize> {
    charge_bytes(logical, 16, 4096)
}

/// The charge of what describes a record of `columns` columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == 192 * columns + 512,
    out is None <==> 192 * columns + 512 > usize::MAX,
))]
pub(super) fn record_bytes(columns: usize) -> Option<usize> {
    charge_bytes(columns, 192, 512)
}

/// The charge to deal `rows` rows to `parts` parts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bytes) ==> bytes == dealt(parts, list, rows, row),
    out is None <==> dealt(parts, list, rows, row) > usize::MAX,
))]
pub(super) fn deal_bytes(parts: usize, list: usize, rows: usize, row: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(parts * list >= 0) by (nonlinear_arith) requires parts >= 0, list >= 0;
        assert(rows * row >= 0) by (nonlinear_arith) requires rows >= 0, row >= 0;
    }
    match rows.checked_mul(row) {
        Some(places) => charge_bytes(parts, list, places),
        None => None,
    }
}

/// The rows of the open block after `more` rows, and whether the block closes. A block closes with the rows that take it over
/// `threshold`, and the next one begins empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires more >= 0,
    ensures
        out matches Some(block) ==> block.1 == (open + more > threshold)
            && block.0 == if open + more > threshold { 0int } else { open + more },
        out is None <==> open + more > i64::MAX,
))]
pub(super) fn block_after(open: i64, more: i64, threshold: i64) -> Option<(i64, bool)> {
    if open > i64::MAX - more {
        return None;
    }
    let rows = open + more;
    if rows > threshold { Some((0, true)) } else { Some((rows, false)) }
}

/// Whether the last block, which no other rows closed, counts as one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> rows == 0))]
pub(super) fn open_block(rows: i64) -> bool {
    rows != 0
}

/// The blocks after one more closed, if one did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !closes ==> out == Some(blocks),
    closes && blocks < usize::MAX ==> out == Some((blocks + 1) as usize),
    closes && blocks == usize::MAX ==> out is None,
))]
pub(super) fn blocks_with(blocks: usize, closes: bool) -> Option<usize> {
    if !closes {
        Some(blocks)
    } else if blocks < usize::MAX {
        Some(blocks + 1)
    } else {
        None
    }
}

/// Whether `more` beside what is `held` is over `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held + more > most))]
pub(super) fn passes(held: usize, more: usize, most: usize) -> bool {
    held > most || more > most - held
}

/// Whether the queued records are written before another joins them: some are queued, and the frame would be too long or too
/// large with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> queued > 0 && (too_long || too_large),
    queued > 0 && (too_long || too_large) ==> out,
))]
pub(super) fn writes_first(queued: usize, too_long: bool, too_large: bool) -> bool {
    queued > 0 && (too_long || too_large)
}

/// Whether the queued rows fill a frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> most <= rows))]
pub(super) fn frame_full(rows: usize, most: usize) -> bool {
    rows >= most
}

/// Whether a column has a null only where the spilled form admits one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!nullable && nulls > 0)))]
pub(super) fn nulls_fit(nullable: bool, nulls: usize) -> bool {
    nullable || nulls == 0
}

/// Whether a column is written as it is: its storage, its metadata and its type are those of the spilled form.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (storage && metadata && logical)))]
pub(super) fn same_layout(storage: bool, metadata: bool, logical: bool) -> bool {
    storage && metadata && logical
}

/// Whether a frame holds an Arrow record. Any other frame holds columns.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_record(marker@)))]
pub(super) fn holds_record(marker: &[u8]) -> bool {
    marker.len() == 1 && marker[0] == 3
}

/// The spilled bytes with those of one more file. A count that no `u64` says stays at the greatest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    total + bytes <= u64::MAX ==> out == total + bytes,
    total + bytes > u64::MAX ==> out == u64::MAX,
))]
pub(super) fn spilled_total(total: u64, bytes: u64) -> u64 {
    if bytes <= u64::MAX - total { total + bytes } else { u64::MAX }
}
