//! Which rows of a page count towards the least size of its record.
//!
//! `verification/verus/w27_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The puts of a page of `rows` documents of which `absent` are null, or none where every one is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(puts) => puts > 0 && puts + absent == rows,
        None => rows <= absent,
    },
))]
pub(super) fn put_rows(rows: usize, absent: usize) -> Option<usize> {
    if absent < rows { Some(rows - absent) } else { None }
}

/// Whether a record states the text of a row: it states no text of a null document, and no null text.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> document && text,
))]
pub(super) fn states_text(document: bool, text: bool) -> bool {
    document && text
}

/// The least bytes of a record from their exact sum. A sum that no `usize` holds is more than any record takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        sum matches Some(bytes) ==> out == bytes,
        sum is None ==> out == usize::MAX,
))]
pub(super) fn least(sum: Option<usize>) -> usize {
    match sum {
        Some(bytes) => bytes,
        None => usize::MAX,
    }
}
