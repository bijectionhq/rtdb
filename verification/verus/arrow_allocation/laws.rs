// What is reserved covers what decoding allocates, however it holds the bytes.

use crate::allocation::{block_total, copies, copy_metadata, copy_summed, rounded, summed, CopyCost, BLOCK_ALIGNMENT};
use crate::allocation::{copy_descriptors, copy_retained};
use crate::message_frame::least_multiple;
use crate::validity::{decoded_exact, flags, in_inventory, null_rows, observe, omitted, patch_end, patch_offset, probe_limit};
use vstd::prelude::*;

verus! {

/// A dictionary and a record share the descriptor charge, and neither payload replaces the other.
fn copy_page_retains_both_messages(
    slots: usize, stride: usize, grant: usize, word: usize,
    dictionary_header: usize, dictionary_body: usize, record_header: usize, record_body: usize,
) {
    let page = match copy_descriptors(slots, stride, grant, word) {
        Some(base) => match copy_retained(base, dictionary_header, dictionary_body) {
            Some(held) => copy_retained(held, record_header, record_body),
            None => None,
        },
        None => None,
    };
    let ghost total = slots * stride + grant + 2 * word
        + dictionary_header + dictionary_body + record_header + record_body;
    assert(page is Some <==> total <= usize::MAX);
    assert(page matches Some(bytes) ==> bytes == total);
}

/// Counting in either order gives the same refusal or the same need for a bitmap.
fn count_order_does_not_hide_a_bad_node(first: i64, second: i64) {
    let a = match observe(false, first) {
        Some(seen) => observe(seen, second),
        None => None,
    };
    let b = match observe(false, second) {
        Some(seen) => observe(seen, first),
        None => None,
    };
    assert(a == b);
    assert(a is None <==> first < -1 || second < -1);
    assert(a == Some(false) <==> first >= 0 && second >= 0);
}

/// A full node in the metadata leaves exactly its second word for the patch.
fn a_node_holds_its_count(node: usize, base: usize, size: usize)
    requires base <= node, node - base + 16 <= size,
{
    match patch_offset(node, base) {
        Some(at) => {
            assert(at == node - base + 8 && at + 8 <= size);
            match patch_end(at, size) {
                Ok(end) => {
                    assert(end == node - base + 16 && end <= size);
                    let last = in_inventory(end - 1, size);
                    let next = in_inventory(end, size);
                    assert(last && (next <==> node - base + 16 < size));
                },
                Err(_) => assert(false),
            }
        },
        None => assert(false),
    }
}

/// Stopping after one excess byte never turns a long bitmap into an exact one.
fn probing_preserves_exactness(expected: usize, actual: usize)
    requires expected < u64::MAX,
{
    let empty = omitted(expected);
    let exact = decoded_exact(expected, actual);
    match probe_limit(expected as u64) {
        Some(limit) => {
            let seen = if actual as u64 >= limit { limit as usize } else { actual };
            let accepted = decoded_exact(expected, seen);
            assert(accepted == exact);
            assert(empty && accepted ==> actual == 0);
        },
        None => assert(false),
    }
}

/// Charging a footer once as permanent metadata gives exactly the initial decoder reservation.
fn footer_is_paid_once(length: usize, base: usize)
{
    let reserved = copy_metadata(length, base);
    let initial = CopyCost::of(base);
    match copy_metadata(length, 0) {
        None => assert(reserved is None),
        Some(bytes) => {
            let charged = initial.with(bytes, false);
            proof {
                let empty = Seq::<(int, bool)>::empty();
                assert(initial.sums() == copy_summed(base as int, empty));
                let footer = empty.push((bytes as int, false));
                assert(footer.drop_last() =~= empty);
                reveal_with_fuel(copy_summed, 2);
                assert(copy_summed(base as int, footer) == (base + bytes, 0int));
            }
            match charged {
                None => assert(reserved is None),
                Some(cost) => {
                    let total = cost.total();
                    assert(total == reserved);
                },
            }
        },
    }
}

proof fn a_copy_is_no_shorter(length: int)
    requires 0 <= length,
    ensures length <= rounded(length) < length + 64, rounded(length) % 64 == 0,
{
    least_multiple(length, BLOCK_ALIGNMENT as int);
}

pub open spec fn stated(buffers: Seq<(int, int)>) -> bool {
    forall|i: int| 0 <= i < buffers.len() ==> 0 <= (#[trigger] buffers[i]).1
}

proof fn copies_are_no_debt(buffers: Seq<(int, int)>, misplaced: bool)
    requires stated(buffers),
    ensures 0 <= copies(buffers, misplaced),
    decreases buffers.len(),
{
    reveal(copies);
    if buffers.len() > 0 {
        let before = buffers.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies 0 <= (#[trigger] before[i]).1 by { assert(before[i] == buffers[i]); }
        copies_are_no_debt(before, misplaced);
        assert(0 <= buffers[buffers.len() - 1].1);
        a_copy_is_no_shorter(buffers.last().1);
    }
}

/// A block that the reader copies is held with the bytes in front of its metadata, and its misplaced buffers once more.
/// All of it is reserved, and so is the copy that unknown null counts are written into.
proof fn a_copied_block_is_reserved(lead: int, metadata: int, body: int, buffers: Seq<(int, int)>, unknown: bool)
    requires 0 <= lead < 64, 0 <= metadata, 0 <= body, stated(buffers),
    ensures ({
        let block = rounded(lead + metadata + body);
        block + copies(buffers, true) + (if unknown { rounded(metadata + body) } else { 0 })
            <= block_total(8192 + 16 * metadata, body, buffers, unknown)
    }),
{
    a_copy_is_no_shorter(lead + metadata + body);
    a_copy_is_no_shorter(metadata + body);
    a_copy_is_no_shorter(body);
    copies_are_no_debt(buffers, true);
}

/// A block that is lent may need a copy of each of its buffers.
proof fn a_lent_block_is_reserved(described: int, body: int, buffers: Seq<(int, int)>, unknown: bool)
    requires 0 <= body, stated(buffers),
    ensures described + copies(buffers, false) <= block_total(described, body, buffers, unknown),
{
    a_copy_is_no_shorter(body);
}

pub open spec fn costs(frames: Seq<(int, int, bool, bool)>) -> bool {
    forall|i: int| 0 <= i < frames.len() ==> 0 <= (#[trigger] frames[i]).0 && 0 <= frames[i].1
}

proof fn sums_are_no_debt(frames: Seq<(int, int, bool, bool)>)
    requires costs(frames),
    ensures 0 <= summed(frames).storage,
    decreases frames.len(),
{
    reveal(summed);
    if frames.len() > 0 {
        let before = frames.drop_last();
        assert forall|i: int| 0 <= i < before.len() implies 0 <= (#[trigger] before[i]).0 && 0 <= before[i].1 by {
            assert(before[i] == frames[i]);
        }
        sums_are_no_debt(before);
        assert(0 <= frames[frames.len() - 1].0);
    }
}

/// Each message of a stream is paid from the reserved storage, and its scratch fits beside it.
proof fn every_message_is_paid(frames: Seq<(int, int, bool, bool)>, at: int)
    requires 0 <= at < frames.len(), costs(frames),
    ensures frames[at].0 <= summed(frames).storage, frames[at].1 <= summed(frames).scratch,
    decreases frames.len(),
{
    reveal(summed);
    let before = frames.drop_last();
    assert forall|i: int| 0 <= i < before.len() implies 0 <= (#[trigger] before[i]).0 && 0 <= before[i].1 by {
        assert(before[i] == frames[i]);
    }
    assert(0 <= frames[frames.len() - 1].0);
    sums_are_no_debt(before);
    if at < before.len() {
        every_message_is_paid(before, at);
        assert(before[at] == frames[at]);
    }
}

/// A row counts as null by its own bit. What stands behind the last row changes no count.
fn bits_behind_the_rows_say_nothing(one: &[u8], other: &[u8], rows: usize)
    requires
        rows <= 8 * one@.len(), rows <= 8 * other@.len(),
        forall|at: int| 0 <= at < rows ==> flags(one@, rows as int)[at] == flags(other@, rows as int)[at],
{
    let (first, second) = (null_rows(one, rows), null_rows(other, rows));
    assert(flags(one@, rows as int) =~= flags(other@, rows as int));
    assert(first is Some && first == second);
}

}
