//! Recover every requested piece from just its interior boundaries.
//! The record index and the opening table share this argument.

use crate::{big_endian, cuts::Cuts};
use vstd::prelude::*;

verus! {
pub(super) open spec fn partition(c: Cuts, ends: Seq<u32>) -> bool {
    &&& 0 < c.count
    &&& ends.len() == c.count + 1
    &&& ends[0] == 0
    &&& ends[c.count as int] == c.total
    &&& forall|i: int| 0 <= i < c.count ==> #[trigger] ends[i] < ends[i + 1]
}

proof fn distance(c: Cuts, ends: Seq<u32>, i: int, j: int)
    requires partition(c, ends), 0 <= i <= j <= c.count,
    ensures ends[i] + (j - i) <= ends[j],
    decreases j - i,
{
    if i < j {
        distance(c, ends, i, j - 1);
        assert(ends[j - 1] < ends[j]);
    }
}

pub(super) open spec fn stored(c: Cuts, ends: Seq<u32>, words: Seq<[u8; 4]>) -> bool {
    &&& words.len() + 1 == c.count
    &&& forall|j: int| 0 <= j < words.len() ==>
        (#[trigger] words[j])@ == big_endian::word32(ends[j + 1])
}

proof fn boundary(c: Cuts, ends: Seq<u32>, i: int)
    requires partition(c, ends), 0 <= i <= c.count,
    ensures c.possible(i, ends[i] as int), c.count <= c.total,
{
    distance(c, ends, 0, i);
    distance(c, ends, i, c.count as int);
}

proof fn exact_word(c: Cuts, ends: Seq<u32>, words: Seq<[u8; 4]>, a: int, b: int, i: int)
    requires
        partition(c, ends), stored(c, ends, words),
        0 <= a <= b <= words.len(), 0 <= i <= c.count,
        0 < i < c.count ==> a <= i - 1 < b,
    ensures c.position(words.subrange(a, b), a, i) == Some(ends[i]),
{
    boundary(c, ends, i);
    if 0 < i < c.count {
        assert(words.subrange(a, b)[i - 1 - a] == words[i - 1]);
        big_endian::read_back32(ends[i]);
    }
}

proof fn exact_slice(
    c: Cuts, ends: Seq<u32>, words: Seq<[u8; 4]>, from: int, to: int, a: int, b: int, i: int,
)
    requires
        partition(c, ends), stored(c, ends, words),
        0 <= from <= i <= to < c.count, 0 <= a <= b <= words.len(),
        forall|j: int| #[trigger] c.required(from, to, j) == (a <= j - 1 < b),
    ensures c.piece(words.subrange(a, b), a, i) == Some((ends[i], ends[i + 1])),
{
    assert(0 < i ==> c.required(from, to, i));
    assert(i + 1 < c.count ==> c.required(from, to, i + 1));
    exact_word(c, ends, words, a, b, i);
    exact_word(c, ends, words, a, b, i + 1);
    assert(ends[i] + 1 <= ends[i + 1]);
}

pub(super) proof fn searchable(c: Cuts, ends: Seq<u32>, words: Seq<[u8; 4]>)
    requires partition(c, ends), stored(c, ends, words),
    ensures c.feasible(words),
{
    boundary(c, ends, 0);
    assert forall|j: int| 0 <= j < words.len() implies
        c.possible(j + 1, big_endian::value32(#[trigger] words[j]@) as int) by {
        boundary(c, ends, j + 1);
        big_endian::read_back32(ends[j + 1]);
    }
}

pub(super) proof fn unique_owner(
    c: Cuts, ends: Seq<u32>, words: Seq<[u8; 4]>, i: int, a: u32, b: u32, target: u32, j: int,
)
    requires
        partition(c, ends), stored(c, ends, words),
        c.piece(words, 0, i) == Some((a, b)), a <= target < b,
        0 <= j < c.count,
    ensures
        0 <= i < c.count, a == ends[i], b == ends[i + 1],
        (ends[j] <= target < ends[j + 1]) == (i == j),
{
    assert(0 <= i < c.count);
    exact_word(c, ends, words, 0, words.len() as int, i);
    exact_word(c, ends, words, 0, words.len() as int, i + 1);
    assert(words.subrange(0, words.len() as int) =~= words);
    assert(a == ends[i] && b == ends[i + 1]);
    if j < i { distance(c, ends, j + 1, i); }
    if i < j { distance(c, ends, i + 1, j); }
}

// For unrestricted positive-length partitions, omitting any one
// interior mark loses information as soon as there is one spare unit.
// Put all spare units immediately before or immediately after that mark.
spec fn extra(c: Cuts, piece: int) -> Seq<u32> {
    Seq::new(c.count as nat + 1, |i: int|
        (if i <= piece { i } else { i + c.total - c.count }) as u32)
}

proof fn single_extra(c: Cuts, piece: int)
    requires 0 <= piece < c.count <= c.total,
    ensures partition(c, extra(c, piece)),
{
    let e = extra(c, piece);
    assert(e[0] == 0 && e[c.count as int] == c.total);
    assert forall|i: int| 0 <= i < c.count implies #[trigger] e[i] < e[i + 1] by {}
}

proof fn necessary(c: Cuts, i: int)
    requires 0 < i < c.count < c.total,
    ensures ({
        let left = extra(c, i - 1);
        let right = extra(c, i);
        &&& partition(c, left) && partition(c, right)
        &&& left[i - 1] <= i < left[i]
        &&& right[i] <= i < right[i + 1]
        &&& forall|j: int| 0 <= j <= c.count && i != j ==> #[trigger] left[j] == right[j]
    }),
{
    single_extra(c, i - 1);
    single_extra(c, i);
    let left = extra(c, i - 1);
    let right = extra(c, i);
    assert(left[i - 1] <= i < left[i]);
    assert(right[i] <= i < right[i + 1]);
    assert forall|j: int| 0 <= j <= c.count && i != j implies #[trigger] left[j] == right[j] by {}
}
}
