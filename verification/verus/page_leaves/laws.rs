// What a reader that reaches the pages through their leaves relies on: each page has one leaf.

use crate::{page_leaves::PageLeaves, prefix};
use vstd::prelude::*;

verus! {

pub open spec fn has_leaf(leaves: Seq<usize>, n: int, page: int) -> bool {
    exists|k: int| 0 <= k < n && #[trigger] leaves[k] == page
}

/// Each leaf is given by the page that it names.
pub open spec fn one_leaf_each(leaves: Seq<usize>, pages: int) -> bool {
    &&& forall|k: int| 0 <= k < leaves.len() ==> #[trigger] leaves[k] < pages
    &&& forall|k: int, l: int| 0 <= k < l < leaves.len() ==> #[trigger] leaves[k] != #[trigger] leaves[l]
    &&& forall|page: int| 0 <= page < pages ==> has_leaf(leaves, leaves.len() as int, page)
}

/// The rule, over the leaves in the order that a file lists them.
fn accepts(pages: usize, leaves: &Vec<usize>) -> (out: bool)
    ensures out ==> one_leaf_each(leaves@, pages as int),
{
    let mut named = PageLeaves::of(pages);
    let mut at = 0;
    while at < leaves.len()
        invariant
            at <= leaves.len(), named@.len() == pages,
            forall|k: int| 0 <= k < at ==> #[trigger] leaves@[k] < pages,
            forall|k: int, l: int| 0 <= k < l < at ==> #[trigger] leaves@[k] != #[trigger] leaves@[l],
            forall|page: int| 0 <= page < pages ==> #[trigger] named@[page] == has_leaf(leaves@, at as int, page),
        decreases leaves.len() - at,
    {
        let ghost before = named@;
        let leaf = leaves[at];
        if !named.take(leaf) { return false; }
        proof {
            assert(!has_leaf(leaves@, at as int, leaf as int));
            assert forall|page: int| 0 <= page < pages implies #[trigger] named@[page] == has_leaf(leaves@, at + 1, page) by {
                assert(before[page] == has_leaf(leaves@, at as int, page));
                if has_leaf(leaves@, at + 1, page) {
                    let k = choose|k: int| 0 <= k < at + 1 && #[trigger] leaves@[k] == page;
                    if k < at { assert(has_leaf(leaves@, at as int, page)); }
                }
                if has_leaf(leaves@, at as int, page) {
                    let k = choose|k: int| 0 <= k < at && #[trigger] leaves@[k] == page;
                    assert(0 <= k < at + 1 && leaves@[k] == page);
                }
                if page == leaf { assert(leaves@[at as int] == page); }
            }
        }
        at += 1;
    }
    match named.missing() {
        Some(_) => false,
        None => {
            proof {
                assert forall|page: int| 0 <= page < pages implies has_leaf(leaves@, leaves@.len() as int, page) by {
                    assert(named@[page]);
                }
            }
            true
        }
    }
}

/// The writer pads what it wrote, the header first, and `rest` bytes follow. A reader takes the prefix, and the first block
/// begins right behind it.
fn a_padded_prefix_is_read(written: usize, rest: u32, rows: u32)
    requires written >= 20, rest > 0,
{
    if let Some(length) = prefix::padded(written) {
        let read = prefix::fits(length, length as u64 + rest as u64);
        assert(read);
        let end = prefix::block_end(length as u64, rows);
        assert(end matches Some(end) && end == length + 16 * rows);
    }
}

}
