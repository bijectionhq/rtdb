// One set has one sequence of chunks, so equal sets have equal encodings. A merge decides each identifier by itself.

use crate::chunks::{
    Chunk, Chunks, Merge, a_prefix_is_canonical, bits_at, canonical, chunk_bits, clear_between, covers_word, end_word,
    first_word, holds, in_order,
};
use crate::field::taken;
use crate::varint::{canonical as canonical_number, parse};
use crate::wire::{chunk_in, chunks_in, set_in, single};
use vstd::{bytes::*, prelude::*};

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

/// A word with one identifier names one bit, and is no word that a literal may hold.
proof fn a_bit_names_one_word(p: u64, q: u64)
    requires p < 64, q < 64,
    ensures single(1u64 << p), 1u64 << p == 1u64 << q ==> p == q,
{
    assert(1u64 << p != 0u64 && (1u64 << p) & sub(1u64 << p, 1u64) == 0u64) by (bit_vector) requires p < 64u64;
    assert(1u64 << p == 1u64 << q ==> p == q) by (bit_vector) requires p < 64u64, q < 64u64;
}

proof fn eight_bytes_split(input: Seq<u8>)
    ensures taken(input, 8) matches Some((bits, rest)) ==>
        input == spec_u64_to_le_bytes(spec_u64_from_le_bytes(bits)) + rest,
{
    lemma_auto_spec_u64_to_from_le_bytes();
    if input.len() >= 8 {
        assert(input.take(8).len() == 8);
        assert(input.take(8) + input.skip(8) =~= input);
    }
}

/// Two inputs that give the same chunk and leave the same bytes are the same input.
proof fn a_chunk_has_one_form(a: Seq<u8>, b: Seq<u8>, end: int)
    requires chunk_in(a, end) is Some, chunk_in(a, end) == chunk_in(b, end), 0 <= end,
    ensures a == b,
{
    let (gap_a, header_in_a) = parse(a, u64::MAX)->Ok_0;
    let (gap_b, header_in_b) = parse(b, u64::MAX)->Ok_0;
    let (header_a, rest_a) = parse(header_in_a, u64::MAX)->Ok_0;
    let (header_b, rest_b) = parse(header_in_b, u64::MAX)->Ok_0;
    canonical_number(a, u64::MAX);
    canonical_number(b, u64::MAX);
    canonical_number(header_in_a, u64::MAX);
    canonical_number(header_in_b, u64::MAX);
    eight_bytes_split(rest_a);
    eight_bytes_split(rest_b);
    if header_a % 4 == 0 { a_bit_names_one_word(header_a / 4, if header_b % 4 == 0 { header_b / 4 } else { 0 }); }
    if header_b % 4 == 0 { a_bit_names_one_word(header_b / 4, if header_a % 4 == 0 { header_a / 4 } else { 0 }); }
    assert(gap_a == gap_b);
    assert(header_a == header_b);
    assert(rest_a == rest_b);
}

/// A read adds its count of chunks behind those that it held.
proof fn a_read_adds_its_count(input: Seq<u8>, count: nat, held: Seq<Chunk>)
    ensures chunks_in(input, count, held) matches Some((chunks, _)) ==>
        chunks.len() == held.len() + count && chunks.take(held.len() as int) == held,
    decreases count,
{
    reveal(chunks_in);
    if count == 0 {
        assert(held.take(held.len() as int) =~= held);
    } else if let Some((chunk, rest)) = chunk_in(input, crate::chunks::end_of(held)) {
        let more = held.push(chunk);
        a_read_adds_its_count(rest, (count - 1) as nat, more);
        if let Some((chunks, _)) = chunks_in(input, count, held) {
            assert(chunks.take(more.len() as int) == more);
            assert(chunks.take(held.len() as int) =~= more.take(held.len() as int));
            assert(more.take(held.len() as int) =~= held);
        }
    }
}

proof fn chunks_have_one_form(a: Seq<u8>, b: Seq<u8>, count: nat, held: Seq<Chunk>)
    requires canonical(held), chunks_in(a, count, held) is Some, chunks_in(a, count, held) == chunks_in(b, count, held),
    ensures a == b, canonical(chunks_in(a, count, held)->Some_0.0),
    decreases count,
{
    reveal(chunks_in);
    if count > 0 {
        let end = crate::chunks::end_of(held);
        let (chunk_a, rest_a) = chunk_in(a, end)->0;
        let (chunk_b, rest_b) = chunk_in(b, end)->0;
        let at = held.len() as int;
        a_read_adds_its_count(rest_a, (count - 1) as nat, held.push(chunk_a));
        a_read_adds_its_count(rest_b, (count - 1) as nat, held.push(chunk_b));
        let chunks = chunks_in(a, count, held)->Some_0.0;
        assert(chunks.take(at + 1)[at] == chunk_a && chunks.take(at + 1)[at] == chunk_b);
        let more = held.push(chunk_a);
        assert(canonical(more)) by {
            assert forall|i: int| 0 <= i < more.len() implies crate::chunks::chunk_ok(#[trigger] more[i]) by {
                if i < at { assert(more[i] == held[i]); }
            }
            assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < more.len() implies
                in_order(#[trigger] more[i], #[trigger] more[j]) by {
                if j < at { assert(more[i] == held[i] && more[j] == held[j]); } else { assert(more[i] == held.last()); }
            }
        }
        chunks_have_one_form(rest_a, rest_b, (count - 1) as nat, more);
        if at > 0 { assert(crate::chunks::chunk_ok(held[at - 1])); }
        a_chunk_has_one_form(a, b, end);
    }
}

/// Two inputs that are read as sets of the same identifiers and leave the same bytes are the same input: a set has one
/// encoding.
pub proof fn a_set_has_one_encoding(a: Seq<u8>, b: Seq<u8>)
    requires
        set_in(a) is Some, set_in(b) is Some, set_in(a)->Some_0.1 == set_in(b)->Some_0.1,
        forall|word: int| #[trigger] bits_at(set_in(a)->Some_0.0, word) == bits_at(set_in(b)->Some_0.0, word),
    ensures a == b,
{
    let (count_a, chunks_a) = parse(a, u64::MAX)->Ok_0;
    let (count_b, chunks_b) = parse(b, u64::MAX)->Ok_0;
    let none = Seq::<Chunk>::empty();
    canonical_number(a, u64::MAX);
    canonical_number(b, u64::MAX);
    chunks_have_one_form(chunks_a, chunks_a, count_a as nat, none);
    chunks_have_one_form(chunks_b, chunks_b, count_b as nat, none);
    equal_sets_have_equal_chunks(set_in(a)->Some_0.0, set_in(b)->Some_0.0);
    a_read_adds_its_count(chunks_a, count_a as nat, none);
    a_read_adds_its_count(chunks_b, count_b as nat, none);
    chunks_have_one_form(chunks_a, chunks_b, count_a as nat, none);
}

}
