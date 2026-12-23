// One set has one sequence of chunks, so equal sets have equal encodings. A merge decides each identifier by itself.

use crate::chunks::{
    Chunk, Chunks, Merge, a_prefix_is_canonical, bits_at, canonical, chunk_bits, clear_between, covers_word, end_word,
    first_word, holds, in_order,
};
use vstd::prelude::*;

verus! {

/// The word in front of a last fill is not full, so the fill starts where the run of full words does.
proof fn a_fill_is_whole(chunks: Seq<Chunk>)
    requires canonical(chunks), chunks.len() > 0, chunks.last() is Fill,
    ensures bits_at(chunks, first_word(chunks.last()) - 1) != u64::MAX,
{
    let word = first_word(chunks.last()) - 1;
    let rest = chunks.drop_last();
    a_prefix_is_canonical(chunks);
    assert(bits_at(chunks, word) == bits_at(rest, word));
    if rest.len() > 0 {
        let before = rest.last();
        assert(before == chunks[chunks.len() - 2]);
        assert(in_order(chunks[chunks.len() - 2], chunks[chunks.len() - 1]));
        if end_word(before) <= word { clear_between(rest, rest.len() as int, word); }
    }
}

/// Canonical chunks that hold the same identifiers are the same chunks.
pub proof fn equal_sets_have_equal_chunks(left: Seq<Chunk>, right: Seq<Chunk>)
    requires canonical(left), canonical(right), forall|word: int| #[trigger] bits_at(left, word) == bits_at(right, word),
    ensures left == right,
    decreases left.len(),
{
    if left.len() == 0 || right.len() == 0 {
        if left.len() > 0 {
            assert(left.last() == left[left.len() - 1]);
            let word = end_word(left.last()) - 1;
            assert(bits_at(left, word) == bits_at(right, word));
        }
        if right.len() > 0 {
            assert(right.last() == right[right.len() - 1]);
            let word = end_word(right.last()) - 1;
            assert(bits_at(left, word) == bits_at(right, word));
        }
        assert(left =~= right);
    } else {
        let a = left.last();
        let b = right.last();
        assert(a == left[left.len() - 1] && b == right[right.len() - 1]);
        let word = if end_word(a) >= end_word(b) { end_word(a) - 1 } else { end_word(b) - 1 };
        assert(bits_at(left, word) == bits_at(right, word));
        if end_word(a) < end_word(b) { clear_between(left, left.len() as int, word); }
        if end_word(b) < end_word(a) { clear_between(right, right.len() as int, word); }
        assert(end_word(a) == end_word(b));
        assert(chunk_bits(a) == chunk_bits(b));
        if a is Fill {
            a_fill_is_whole(left);
            a_fill_is_whole(right);
            if first_word(a) < first_word(b) {
                assert(covers_word(a, first_word(b) - 1));
                assert(bits_at(left, first_word(b) - 1) == bits_at(right, first_word(b) - 1));
            }
            if first_word(b) < first_word(a) {
                assert(covers_word(b, first_word(a) - 1));
                assert(bits_at(left, first_word(a) - 1) == bits_at(right, first_word(a) - 1));
            }
        }
        assert(a == b);
        let first = left.drop_last();
        let second = right.drop_last();
        a_prefix_is_canonical(left);
        a_prefix_is_canonical(right);
        if first.len() > 0 { assert(in_order(left[left.len() - 2], left[left.len() - 1])); }
        if second.len() > 0 { assert(in_order(right[right.len() - 2], right[right.len() - 1])); }
        assert forall|word: int| #[trigger] bits_at(first, word) == bits_at(second, word) by {
            if word < first_word(a) {
                assert(bits_at(left, word) == bits_at(right, word));
            } else {
                clear_between(first, first.len() as int, word);
                clear_between(second, second.len() as int, word);
            }
        }
        equal_sets_have_equal_chunks(first, second);
        assert(left =~= first.push(a));
        assert(right =~= second.push(b));
    }
}

/// The three merges, identifier by identifier.
fn a_merge_decides_each_identifier(a: &Chunks, b: &Chunks, id: u64)
    requires a.well(), b.well(),
{
    let either = a.merged(b, Merge::Either);
    let without = a.merged(b, Merge::Without);
    let both = a.merged(b, Merge::Both);
    proof {
        let x = bits_at(a.seq(), (id / 64) as int);
        let y = bits_at(b.seq(), (id / 64) as int);
        let p = id % 64;
        assert(((x | y) >> p) & 1u64 == 1u64 <==> ((x >> p) & 1u64 == 1u64 || (y >> p) & 1u64 == 1u64)) by (bit_vector)
            requires p < 64u64;
        assert(((x & !y) >> p) & 1u64 == 1u64 <==> ((x >> p) & 1u64 == 1u64 && (y >> p) & 1u64 != 1u64)) by (bit_vector)
            requires p < 64u64;
        assert(((x & y) >> p) & 1u64 == 1u64 <==> ((x >> p) & 1u64 == 1u64 && (y >> p) & 1u64 == 1u64)) by (bit_vector)
            requires p < 64u64;
    }
    assert(holds(either.seq(), id) == (holds(a.seq(), id) || holds(b.seq(), id)));
    assert(holds(without.seq(), id) == (holds(a.seq(), id) && !holds(b.seq(), id)));
    assert(holds(both.seq(), id) == (holds(a.seq(), id) && holds(b.seq(), id)));
}

}
