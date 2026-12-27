//! Which rows of a batch a page of a native query sends.
//!
//! `verification/verus/native_page_cut` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a page takes of one batch.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct PageCut {
    /// The rows at the front that earlier pages sent.
    pub(super) discard: u64,
    /// The rows after them that this page sends.
    pub(super) take: u64,
    /// Rows still to pass over and room still available after this batch.
    pub(super) skip: u64,
    pub(super) remaining: u64,
    /// Whether the last of the rows that earlier pages sent is in this batch, so that they can be compared.
    pub(super) arrives: bool,
    /// Whether the batch holds a row after those, which ends the page with a continuation.
    pub(super) more: bool,
}

/// Cuts a batch of `rows` for a page that has `skip` rows still to pass over and room for `remaining`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.discard == if rows <= skip { rows } else { skip },
        out.take == if rows - out.discard <= remaining { rows - out.discard } else { remaining as int },
        out.skip + out.discard == skip,
        out.remaining + out.take == remaining,
        out.more ==> out.skip == 0 && out.remaining == 0,
        out.arrives == (0 < skip && skip <= rows),
        out.more == (out.discard + out.take < rows),
))]
pub(super) fn page_cut(rows: u64, skip: u64, remaining: u64) -> PageCut {
    let discard = if rows <= skip { rows } else { skip };
    let left = rows - discard;
    let take = if left <= remaining { left } else { remaining };
    PageCut { discard, take, skip: skip - discard, remaining: remaining - take, arrives: 0 < skip && skip <= rows, more: take < left }
}

#[cfg(test)]
#[test]
fn a_page_ends_with_a_continuation_only_before_another_row() {
    assert_eq!(page_cut(10, 3, 4), PageCut { discard: 3, take: 4, skip: 0, remaining: 0, arrives: true, more: true });
    assert_eq!(page_cut(10, 3, 7), PageCut { discard: 3, take: 7, skip: 0, remaining: 0, arrives: true, more: false });
    assert_eq!(page_cut(10, 12, 4), PageCut { discard: 10, take: 0, skip: 2, remaining: 4, arrives: false, more: false });
    assert_eq!(page_cut(10, 10, 4), PageCut { discard: 10, take: 0, skip: 0, remaining: 4, arrives: true, more: false });
    assert_eq!(page_cut(1, 0, 0), PageCut { discard: 0, take: 0, skip: 0, remaining: 0, arrives: false, more: true });
}
