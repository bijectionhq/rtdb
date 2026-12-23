//! The truth of a predicate over the rows of a page, 64 rows to a word.
//!
//! [`TruthRows`] stands for one `Option<bool>` for each row ([`TruthRows::rows`]). Every operation here says what it does
//! to that sequence in the words of `rtdb_value::truth`, which the row path uses too, so a predicate that is decided over
//! words and one that is decided row by row have the same meaning. The words are private, and a row that is unknown has no
//! value to read: what a null row's cell holds decides nothing.
//!
//! [`packed`] asks a question about each of up to 64 rows, [`decided_words`] walks a page by such words, and [`placed`] lays
//! the rows of parts one after the other. `verification/verus/truth_rows` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_value::truth::{self, Definite, Order, Relation};

#[cfg(verus_keep_ghost)]
use rtdb_value::key_order::reversed;
#[cfg(verus_keep_ghost)]
use rtdb_value::truth::{conjunction, disjunction, holds, lane, membership, negation, passes};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// SQL truth of `len` rows. Without known words every row is known.
pub struct TruthRows {
    value: Vec<u64>,
    known: Option<Vec<u64>>,
    len: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What a test answers about each row.
pub type RowModel = spec_fn(usize) -> bool;

pub open spec fn held(word: u64, row: int) -> bool { (word >> (row as u64)) & 1u64 == 1u64 }

/// Bit `at` of packed words.
pub open spec fn bit(words: Seq<u64>, at: int) -> bool { held(words[at / 64], at % 64) }

/// How many words hold `len` bits.
pub open spec fn needed(len: int) -> int { (len + 63) / 64 }

/// Bits past the last row are clear.
pub open spec fn trimmed(words: Seq<u64>, len: int) -> bool {
    &&& words.len() == needed(len)
    &&& forall|at: int| len <= at < 64 * words.len() ==> !#[trigger] bit(words, at)
}

/// Bit `at` of a presence bitmap. Without one every row is present.
pub open spec fn present(words: Option<Vec<u64>>, at: int) -> bool {
    match words {
        Some(words) => bit(words@, at),
        None => true,
    }
}

pub open spec fn covers(words: Option<Vec<u64>>, len: int) -> bool {
    match words {
        Some(words) => words@.len() == needed(len),
        None => true,
    }
}

pub open spec fn known_at(known: Option<Vec<u64>>, word: int) -> u64 {
    match known {
        Some(known) => known@[word],
        None => !0u64,
    }
}

pub open spec fn joined_truth(conjunctive: bool, left: Option<bool>, right: Option<bool>) -> Option<bool> {
    if conjunctive { conjunction(left, right) } else { disjunction(left, right) }
}

/// `false` orders before `true`.
pub open spec fn bool_order(left: bool, right: bool) -> Order {
    if left == right { Order::Equal } else if right { Order::Less } else { Order::Greater }
}

impl TruthRows {
    pub closed spec fn well(self) -> bool {
        self.value@.len() == needed(self.len as int) && covers(self.known, self.len as int)
    }

    /// The truth of each row.
    pub closed spec fn rows(self) -> Seq<Option<bool>> {
        Seq::new(self.len as nat, |at: int| lane(self.value@[at / 64], known_at(self.known, at / 64), (at % 64) as u64))
    }

    pub closed spec fn definite(self) -> bool { self.known is None }
}

impl Admits {
    pub closed spec fn takes(self, order: Order) -> bool {
        match order {
            Order::Less => self.less,
            Order::Equal => self.equal,
            Order::Greater => self.greater,
        }
    }
}

spec fn negates(before: u64, known: u64, after: u64) -> bool {
    forall|row: u64| row < 64 ==> #[trigger] lane(after, known, row) == negation(lane(before, known, row))
}

spec fn tests(before: u64, known: u64, test: Definite, after: u64) -> bool {
    forall|row: u64| row < 64 ==> ((after >> row) & 1u64 == 1u64) == passes(test, #[trigger] lane(before, known, row))
}

spec fn joins(conjunctive: bool, value: u64, known: u64, other: u64, other_known: u64, out: u64, out_known: u64) -> bool {
    forall|row: u64| row < 64 ==> #[trigger] lane(out, out_known, row)
        == joined_truth(conjunctive, lane(value, known, row), lane(other, other_known, row))
}

spec fn belongs(absent: bool, matched: u64, there: u64, value: u64, known: u64) -> bool {
    forall|row: u64| row < 64 ==> #[trigger] lane(value, known, row)
        == membership(absent, (there >> row) & 1u64 == 1u64, (matched >> row) & 1u64 == 1u64)
}

proof fn every_row_is_known(row: u64)
    requires row < 64,
    ensures (!0u64 >> row) & 1u64 == 1u64, (0u64 >> row) & 1u64 != 1u64,
{
    assert((!0u64 >> row) & 1u64 == 1u64 && (0u64 >> row) & 1u64 != 1u64) by (bit_vector)
        requires row < 64u64;
}

proof fn marked(word: u64, i: u64, j: u64)
    requires i < 64, j < 64,
    ensures ((word | (1u64 << i)) >> j) & 1u64 == 1u64 <==> (i == j || (word >> j) & 1u64 == 1u64),
{
    assert(((word | (1u64 << i)) >> j) & 1u64 == 1u64 <==> (i == j || (word >> j) & 1u64 == 1u64)) by (bit_vector)
        requires i < 64u64, j < 64u64;
}

proof fn kept_below(word: u64, kept: u64, dropped: u64, j: u64)
    requires 0 < kept < 64, kept + dropped == 64, j < 64,
    ensures ((word & (0xffff_ffff_ffff_ffffu64 >> dropped)) >> j) & 1u64 == 1u64
        <==> (j < kept && (word >> j) & 1u64 == 1u64),
{
    assert(add(kept, dropped) == 64u64);
    assert(((word & (0xffff_ffff_ffff_ffffu64 >> dropped)) >> j) & 1u64 == 1u64
        <==> (j < kept && (word >> j) & 1u64 == 1u64)) by (bit_vector)
        requires 0u64 < kept, kept < 64u64, dropped < 64u64, add(kept, dropped) == 64u64, j < 64u64;
}

/// A word moved up by `by` keeps what stood, and its bit `j - by` arrives at `j`.
proof fn moved_up(under: u64, word: u64, by: u64, j: u64)
    requires by < 64, j < 64,
    ensures ((under | (word << by)) >> j) & 1u64 == 1u64
        <==> ((under >> j) & 1u64 == 1u64 || (by <= j && (word >> ((j - by) as u64)) & 1u64 == 1u64)),
{
    assert(((under | (word << by)) >> j) & 1u64 == 1u64
        <==> ((under >> j) & 1u64 == 1u64 || (by <= j && (word >> sub(j, by)) & 1u64 == 1u64))) by (bit_vector)
        requires by < 64u64, j < 64u64;
}

/// The bits that a move up by `by` pushed out arrive at the bottom of the next word.
proof fn moved_over(under: u64, word: u64, by: u64, rest: u64, j: u64)
    requires 0 < by < 64, by + rest == 64, j < 64,
    ensures ((under | (word >> rest)) >> j) & 1u64 == 1u64
        <==> ((under >> j) & 1u64 == 1u64 || (j < by && (word >> ((j + rest) as u64)) & 1u64 == 1u64)),
{
    assert(add(by, rest) == 64u64);
    assert(((under | (word >> rest)) >> j) & 1u64 == 1u64
        <==> ((under >> j) & 1u64 == 1u64 || (j < by && (word >> add(j, rest)) & 1u64 == 1u64))) by (bit_vector)
        requires 0u64 < by, by < 64u64, rest < 64u64, add(by, rest) == 64u64, j < 64u64;
}

}

/// How many words hold `len` rows.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == needed(len as int)))]
pub fn words_for(len: usize) -> usize {
    if len % 64 == 0 { len / 64 } else { len / 64 + 1 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@.len() == count, forall|w: int| 0 <= w < count ==> #[trigger] out@[w] == word,
))]
fn filled(word: u64, count: usize) -> Vec<u64> {
    let mut words: Vec<u64> = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant words.len() <= count, forall|w: int| 0 <= w < words.len() ==> #[trigger] words@[w] == word,
        decreases count - words.len(),
    ))]
    while words.len() < count { words.push(word); }
    words
}

/// Packs the answers of `test` about `count` rows into one word. No branch depends on an answer.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<RowModel>
    requires
        count <= 64,
        forall|row: usize| row < count ==> #[trigger] call_requires(test, (row,)),
        forall|row: usize, yes: bool| #[trigger] call_ensures(test, (row,), yes) ==> yes == means(row),
    ensures forall|j: int| 0 <= j < 64 ==> #[trigger] held(out, j) == (j < count && means(j as usize)),
))]
pub fn packed<T: Fn(usize) -> bool>(count: usize, test: T) -> u64 {
    let mut word = 0u64;
    let mut row = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|j: int| 0 <= j < 64 implies !#[trigger] held(word, j) by { every_row_is_known(j as u64); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            row <= count <= 64,
            forall|row: usize| row < count ==> #[trigger] call_requires(test, (row,)),
            forall|row: usize, yes: bool| #[trigger] call_ensures(test, (row,), yes) ==> yes == means(row),
            forall|j: int| 0 <= j < 64 ==> #[trigger] held(word, j) == (j < row && means(j as usize)),
        decreases count - row,
    ))]
    while row < count {
        let yes = test(row);
        let place = row as u64;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = word; }
        word = word | ((yes as u64) << place);
        #[cfg(verus_keep_ghost)]
        proof! {
            if !yes { assert(before | (0u64 << place) == before) by (bit_vector) requires place < 64u64; }
            assert forall|j: int| 0 <= j < 64 implies
                #[trigger] held(word, j) == (j < row + 1 && means(j as usize)) by {
                assert(held(before, j) == (j < row && means(j as usize)));
                marked(before, place, j as u64);
            }
        }
        row += 1;
    }
    word
}

/// The words of `len` rows, where `pack` answers for the rows from its first argument up to its second, at most 64 of
/// them. `pulse` runs before every 1024 rows, and its refusal ends the scan.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(means): Ghost<RowModel>
    requires
        forall|start: usize, end: usize| start < end <= len && end - start <= 64
            ==> #[trigger] call_requires(pack, (start, end)),
        forall|start: usize, end: usize, word: u64, j: int|
            #[trigger] call_ensures(pack, (start, end), word) && 0 <= j < 64
                ==> #[trigger] held(word, j) == (start + j < end && means((start + j) as usize)),
        call_requires(pulse, ()),
    ensures out matches Ok(words) ==> {
        &&& words@.len() == needed(len as int)
        &&& forall|at: int| 0 <= at < len ==> #[trigger] bit(words@, at) == means(at as usize)
    },
))]
pub fn decided_words<E, W: Fn(usize, usize) -> u64, P: Fn() -> Result<(), E>>(
    len: usize, pack: W, pulse: P,
) -> Result<Vec<u64>, E> {
    let mut words: Vec<u64> = Vec::with_capacity(words_for(len));
    let mut start = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= len,
            start < len ==> start == 64 * words@.len(),
            start == len ==> words@.len() == needed(len as int),
            forall|start: usize, end: usize| start < end <= len && end - start <= 64
                ==> #[trigger] call_requires(pack, (start, end)),
            forall|start: usize, end: usize, word: u64, j: int|
                #[trigger] call_ensures(pack, (start, end), word) && 0 <= j < 64
                    ==> #[trigger] held(word, j) == (start + j < end && means((start + j) as usize)),
            call_requires(pulse, ()),
            forall|at: int| 0 <= at < start ==> #[trigger] bit(words@, at) == means(at as usize),
        decreases len - start,
    ))]
    while start < len {
        if words.len() % 16 == 0 {
            match pulse() {
                Ok(()) => {}
                Err(error) => return Err(error),
            }
        }
        let end = if len - start < 64 { len } else { start + 64 };
        let word = pack(start, end);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost earlier = words@; }
        words.push(word);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < end implies #[trigger] bit(words@, at) == means(at as usize) by {
                if at < start {
                    assert(words@[at / 64] == earlier[at / 64]);
                    assert(bit(earlier, at) == means(at as usize));
                } else {
                    assert(at / 64 == earlier.len() && at % 64 == at - start);
                    assert(held(word, at - start));
                }
            }
        }
        start = end;
    }
    Ok(words)
}

/// The rows present on both sides.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires left@.len() == right@.len(),
    ensures
        out@.len() == left@.len(),
        forall|at: int| 0 <= at < 64 * out@.len() ==> #[trigger] bit(out@, at) == (bit(left@, at) && bit(right@, at)),
))]
pub fn both(left: Vec<u64>, right: &[u64]) -> Vec<u64> {
    let mut out = left;
    let mut word = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            out@.len() == left@.len() == right@.len(), word <= out@.len(),
            forall|w: int| word <= w < out@.len() ==> #[trigger] out@[w] == left@[w],
            forall|w: int| 0 <= w < word ==> #[trigger] out@[w] == left@[w] & right@[w],
        decreases out@.len() - word,
    ))]
    while word < out.len() {
        out[word] = out[word] & right[word];
        word += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| 0 <= at < 64 * out@.len() implies
            #[trigger] bit(out@, at) == (bit(left@, at) && bit(right@, at)) by {
            let (a, b, j) = (left@[at / 64], right@[at / 64], (at % 64) as u64);
            assert(out@[at / 64] == a & b);
            assert((((a & b) >> j) & 1u64 == 1u64) == ((a >> j) & 1u64 == 1u64 && (b >> j) & 1u64 == 1u64)) by (bit_vector)
                requires j < 64u64;
        }
    }
    out
}

/// Boolean rows read through a choice: a true row answers `on_true` and a false one `on_false`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == rows@.len(),
        forall|at: int| 0 <= at < 64 * out@.len() ==>
            #[trigger] bit(out@, at) == if bit(rows@, at) { on_true } else { on_false },
))]
pub fn chosen(rows: Vec<u64>, on_true: bool, on_false: bool) -> Vec<u64> {
    let mut out = rows;
    let (yes, no) = (if on_true { !0u64 } else { 0u64 }, if on_false { !0u64 } else { 0u64 });
    let mut word = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            out@.len() == rows@.len(), word <= out@.len(),
            forall|w: int| word <= w < out@.len() ==> #[trigger] out@[w] == rows@[w],
            forall|w: int| 0 <= w < word ==> #[trigger] out@[w] == (rows@[w] & yes) | (!rows@[w] & no),
        decreases out@.len() - word,
    ))]
    while word < out.len() {
        let row = out[word];
        out[word] = (row & yes) | (!row & no);
        word += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|at: int| 0 <= at < 64 * out@.len() implies
            #[trigger] bit(out@, at) == if bit(rows@, at) { on_true } else { on_false } by {
            let (w, j) = (rows@[at / 64], (at % 64) as u64);
            assert(out@[at / 64] == (w & yes) | (!w & no));
            every_row_is_known(j);
            assert(((((w & yes) | (!w & no)) >> j) & 1u64 == 1u64)
                == (((w >> j) & 1u64 == 1u64 && (yes >> j) & 1u64 == 1u64)
                    || ((w >> j) & 1u64 != 1u64 && (no >> j) & 1u64 == 1u64))) by (bit_vector)
                requires j < 64u64;
        }
    }
    out
}

/// Lays `part`, the trimmed words of `len` rows, at row `at`. Nothing stands there or later, and earlier rows stay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        trimmed(part@, len as int),
        at + len <= 64 * words@.len(),
        forall|row: int| at <= row < 64 * words@.len() ==> !#[trigger] bit(words@, row),
    ensures
        out@.len() == words@.len(),
        forall|row: int| 0 <= row < 64 * out@.len() ==> #[trigger] bit(out@, row)
            == if row < at { bit(words@, row) } else { row < at + len && bit(part@, row - at) },
))]
pub fn placed(words: Vec<u64>, at: usize, part: &[u64], len: usize) -> Vec<u64> {
    let mut out = words;
    let first = at / 64;
    let by = (at % 64) as u64;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= part@.len(), trimmed(part@, len as int), at + len <= 64 * words@.len(),
            first == at / 64, by == at % 64,
            out@.len() == words@.len(),
            forall|row: int| at <= row < 64 * words@.len() ==> !#[trigger] bit(words@, row),
            forall|row: int| 0 <= row < 64 * out@.len() ==> #[trigger] bit(out@, row)
                == if row < at { bit(words@, row) } else { row - at < 64 * next && bit(part@, row - at) },
        decreases part@.len() - next,
    ))]
    while next < part.len() {
        let word = part[next];
        let low = first + next;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(low < out@.len()); }
        out[low] = out[low] | (word << by);
        if by != 0 && low + 1 < out.len() {
            out[low + 1] = out[low + 1] | (word >> (64 - by));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|row: int| 0 <= row < 64 * out@.len() implies #[trigger] bit(out@, row)
                == if row < at { bit(words@, row) } else { row - at < 64 * (next + 1) && bit(part@, row - at) } by {
                let j = row % 64;
                assert(bit(before, row)
                    == if row < at { bit(words@, row) } else { row - at < 64 * next && bit(part@, row - at) });
                if row / 64 == low {
                    moved_up(before[low as int], word, by, j as u64);
                    if by <= j {
                        assert(row - at == 64 * next + (j - by));
                        assert((row - at) / 64 == next && (row - at) % 64 == j - by);
                    }
                } else if row / 64 == low + 1 && by != 0 {
                    moved_over(before[low + 1], word, by, (64 - by) as u64, j as u64);
                    if j < by {
                        assert(row - at == 64 * next + (j + 64 - by));
                        assert((row - at) / 64 == next && (row - at) % 64 == j + 64 - by);
                    }
                }
            }
        }
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|row: int| 0 <= row < 64 * out@.len() implies #[trigger] bit(out@, row)
            == if row < at { bit(words@, row) } else { row < at + len && bit(part@, row - at) } by {
            if at + len <= row && row - at < 64 * part@.len() { assert(!bit(part@, row - at)); }
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TruthRows {
    /// Every row of one truth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.well(), out.rows().len() == len, truth is Some ==> out.definite(),
            forall|at: int| 0 <= at < len ==> #[trigger] out.rows()[at] == truth,
    ))]
    pub fn constant(len: usize, truth: Option<bool>) -> Self {
        let (value, known) = truth::constant_words(truth);
        let count = words_for(len);
        let out = Self {
            value: filled(value, count),
            known: if truth.is_some() { None } else { Some(filled(known, count)) },
            len,
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < len implies #[trigger] out.rows()[at] == truth by {
                every_row_is_known((at % 64) as u64);
                assert(out.value@[at / 64] == value);
                assert(lane(value, known, (at % 64) as u64) == truth);
            }
        }
        out
    }

    /// Rows that are `matched` or not, and unknown where they are not `there`. A comparison is unknown beside a null.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires matched@.len() == needed(len as int), covers(there, len as int),
        ensures
            out.well(), out.rows().len() == len, out.definite() == (there is None),
            forall|at: int| 0 <= at < len ==>
                #[trigger] out.rows()[at] == if present(there, at) { Some(bit(matched@, at)) } else { None },
    ))]
    pub fn compared(matched: Vec<u64>, there: Option<Vec<u64>>, len: usize) -> Self {
        let out = Self { value: matched, known: there, len };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < len implies
                #[trigger] out.rows()[at] == if present(there, at) { Some(bit(matched@, at)) } else { None } by {
                every_row_is_known((at % 64) as u64);
            }
        }
        out
    }

    /// `x IN (values)` over a list with values, from where `x` is `there` and `matched` a present value.
    /// `absent` says that a value of the list is null.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires matched@.len() == needed(len as int), covers(there, len as int),
        ensures
            out.well(), out.rows().len() == len, out.definite() == (there is None && !absent),
            forall|at: int| 0 <= at < len ==>
                #[trigger] out.rows()[at] == membership(absent, present(there, at), bit(matched@, at)),
    ))]
    pub fn within(matched: Vec<u64>, there: Option<Vec<u64>>, absent: bool, len: usize) -> Self {
        if !absent { return Self::compared(matched, there, len); }
        let mut value = matched;
        let mut known = match there {
            Some(words) => words,
            None => filled(!0u64, value.len()),
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost shown = known@; }
        let mut word = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                value@.len() == matched@.len() == known@.len() == shown.len(), word <= value@.len(),
                forall|w: int| word <= w < value@.len() ==>
                    #[trigger] value@[w] == matched@[w] && #[trigger] known@[w] == shown[w],
                forall|w: int| 0 <= w < word ==> #[trigger] belongs(absent, matched@[w], shown[w], value@[w], known@[w]),
            decreases value@.len() - word,
        ))]
        while word < value.len() {
            let (yes, sure) = truth::within_words(value[word], known[word], absent);
            value[word] = yes;
            known[word] = sure;
            #[cfg(verus_keep_ghost)]
            proof! { assert(belongs(absent, matched@[word as int], shown[word as int], yes, sure)); }
            word += 1;
        }
        let out = Self { value, known: Some(known), len };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < len implies
                #[trigger] out.rows()[at] == membership(absent, present(there, at), bit(matched@, at)) by {
                let (w, row) = (at / 64, (at % 64) as u64);
                every_row_is_known(row);
                assert(belongs(absent, matched@[w], shown[w], value@[w], known@[w]));
                assert(lane(value@[w], known@[w], row)
                    == membership(absent, (shown[w] >> row) & 1u64 == 1u64, (matched@[w] >> row) & 1u64 == 1u64));
            }
        }
        out
    }

    /// `NOT`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out.well(), out.rows().len() == self.rows().len(), out.definite() == self.definite(),
            forall|at: int| 0 <= at < out.rows().len() ==> #[trigger] out.rows()[at] == negation(self.rows()[at]),
    ))]
    pub fn negated(self) -> Self {
        let Self { value, known, len } = self;
        let mut value = value;
        let mut word = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), known == self.known, len == self.len,
                value@.len() == self.value@.len(), word <= value@.len(),
                forall|w: int| word <= w < value@.len() ==> #[trigger] value@[w] == self.value@[w],
                forall|w: int| 0 <= w < word ==> #[trigger] negates(self.value@[w], known_at(known, w), value@[w]),
            decreases value@.len() - word,
        ))]
        while word < value.len() {
            let after = truth::not_words(value[word], known_word(&known, word));
            value[word] = after;
            #[cfg(verus_keep_ghost)]
            proof! { assert(negates(self.value@[word as int], known_at(known, word as int), after)); }
            word += 1;
        }
        let out = Self { value, known, len };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < len implies #[trigger] out.rows()[at] == negation(self.rows()[at]) by {
                let (w, row) = (at / 64, (at % 64) as u64);
                assert(negates(self.value@[w], known_at(known, w), value@[w]));
                assert(lane(value@[w], known_at(known, w), row) == negation(lane(self.value@[w], known_at(known, w), row)));
            }
        }
        out
    }

    /// `AND` (`conjunctive`) or `OR` of the same rows.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), other.well(), self.rows().len() == other.rows().len(),
        ensures
            out.well(), out.rows().len() == self.rows().len(),
            out.definite() == (self.definite() && other.definite()),
            forall|at: int| 0 <= at < out.rows().len() ==>
                #[trigger] out.rows()[at] == joined_truth(conjunctive, self.rows()[at], other.rows()[at]),
    ))]
    pub fn joined(self, other: &Self, conjunctive: bool) -> Self {
        let Self { value, known, len } = self;
        let undecided = if known.is_some() || other.known.is_none() { known } else { Some(filled(!0u64, value.len())) };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|w: int| 0 <= w < value@.len() implies known_at(undecided, w) == known_at(self.known, w) by {}
        }
        let (value, known) = match undecided {
            Some(known) => {
                let (value, known) = joined_words(value, known, other, conjunctive);
                (value, Some(known))
            }
            None => (joined_definite(value, other, conjunctive), None),
        };
        let out = Self { value, known, len };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < len implies
                #[trigger] out.rows()[at] == joined_truth(conjunctive, self.rows()[at], other.rows()[at]) by {
                let (w, row) = (at / 64, (at % 64) as u64);
                assert(known_at(undecided, w) == known_at(self.known, w));
                assert(joins(conjunctive, self.value@[w], known_at(self.known, w), other.value@[w],
                    known_at(other.known, w), out.value@[w], known_at(out.known, w)));
                assert(lane(out.value@[w], known_at(out.known, w), row) == joined_truth(conjunctive,
                    lane(self.value@[w], known_at(self.known, w), row), lane(other.value@[w], known_at(other.known, w), row)));
            }
        }
        out
    }

    /// Whether each row passes `test`, as words with nothing past the last row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            trimmed(out@, self.rows().len() as int),
            forall|at: int| 0 <= at < self.rows().len() ==> #[trigger] bit(out@, at) == passes(test, self.rows()[at]),
    ))]
    pub fn passing(self, test: Definite) -> Vec<u64> {
        let Self { value, known, len } = self;
        let mut value = value;
        let mut word = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), known == self.known, len == self.len,
                value@.len() == self.value@.len(), word <= value@.len(),
                forall|w: int| word <= w < value@.len() ==> #[trigger] value@[w] == self.value@[w],
                forall|w: int| 0 <= w < word ==> #[trigger] tests(self.value@[w], known_at(known, w), test, value@[w]),
            decreases value@.len() - word,
        ))]
        while word < value.len() {
            let after = truth::test_words(value[word], known_word(&known, word), test);
            value[word] = after;
            #[cfg(verus_keep_ghost)]
            proof! { assert(tests(self.value@[word as int], known_at(known, word as int), test, after)); }
            word += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost answers = value@; }
        let spare = (len % 64) as u64;
        if spare != 0 {
            let last = value.len() - 1;
            let kept = value[last];
            value[last] = kept & (u64::MAX >> (64 - spare));
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < 64 * value@.len() implies
                #[trigger] bit(value@, at) == (at < len && bit(answers, at)) by {
                if spare != 0 && at / 64 == answers.len() - 1 {
                    kept_below(answers[at / 64], spare, (64 - spare) as u64, (at % 64) as u64);
                }
            }
            assert forall|at: int| 0 <= at < len implies #[trigger] bit(value@, at) == passes(test, self.rows()[at]) by {
                let (w, row) = (at / 64, (at % 64) as u64);
                assert(tests(self.value@[w], known_at(known, w), test, answers[w]));
                assert(((answers[w] >> row) & 1u64 == 1u64) == passes(test, lane(self.value@[w], known_at(known, w), row)));
            }
        }
        value
    }

    /// Each row turned into whether it passes `test`, which is always known.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out.well(), out.rows().len() == self.rows().len(), out.definite(),
            forall|at: int| 0 <= at < out.rows().len() ==>
                #[trigger] out.rows()[at] == Some(passes(test, self.rows()[at])),
    ))]
    pub fn tested(self, test: Definite) -> Self {
        let len = self.len;
        Self::compared(self.passing(test), None, len)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.rows().len()))]
    pub fn len(&self) -> usize { self.len }

    /// Whether every row is known by its form, without a bitmap that says so.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.definite()))]
    pub fn is_definite(&self) -> bool { self.known.is_none() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), row < self.rows().len(),
        ensures out == self.rows()[row as int],
    ))]
    pub fn truth(&self, row: usize) -> Option<bool> {
        truth::lane_truth(self.value[row / 64], known_word(&self.known, row / 64), (row % 64) as u64)
    }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires known matches Some(words) ==> word < words@.len(),
    ensures out == known_at(*known, word as int),
))]
fn known_word(known: &Option<Vec<u64>>, word: usize) -> u64 {
    match known {
        Some(known) => known[word],
        None => !0u64,
    }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures joins(conjunctive, value, known, other, other_known, out.0, out.1),
))]
fn joined_word(conjunctive: bool, value: u64, known: u64, other: u64, other_known: u64) -> (u64, u64) {
    if conjunctive {
        truth::and_words(value, known, other, other_known)
    } else {
        truth::or_words(value, known, other, other_known)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires other.well(), value@.len() == known@.len() == other.value@.len(),
    ensures
        out.0@.len() == value@.len(), out.1@.len() == value@.len(),
        forall|w: int| 0 <= w < value@.len() ==> #[trigger] joins(conjunctive, value@[w], known@[w], other.value@[w],
            known_at(other.known, w), out.0@[w], out.1@[w]),
))]
fn joined_words(value: Vec<u64>, known: Vec<u64>, other: &TruthRows, conjunctive: bool) -> (Vec<u64>, Vec<u64>) {
    let (mut sum, mut sure) = (value, known);
    let mut word = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            other.well(), sum@.len() == sure@.len() == value@.len() == known@.len() == other.value@.len(),
            word <= sum@.len(),
            forall|w: int| word <= w < sum@.len() ==> #[trigger] sum@[w] == value@[w],
            forall|w: int| word <= w < sum@.len() ==> #[trigger] sure@[w] == known@[w],
            forall|w: int| 0 <= w < word ==> #[trigger] joins(conjunctive, value@[w], known@[w], other.value@[w],
                known_at(other.known, w), sum@[w], sure@[w]),
        decreases sum@.len() - word,
    ))]
    while word < sum.len() {
        let out = joined_word(conjunctive, sum[word], sure[word], other.value[word], known_word(&other.known, word));
        sum[word] = out.0;
        sure[word] = out.1;
        word += 1;
    }
    (sum, sure)
}

/// [`joined_words`] where every row of both sides is known, and so is every row of the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires other.well(), other.definite(), value@.len() == other.value@.len(),
    ensures
        out@.len() == value@.len(),
        forall|w: int| 0 <= w < value@.len() ==>
            #[trigger] joins(conjunctive, value@[w], !0u64, other.value@[w], !0u64, out@[w], !0u64),
))]
fn joined_definite(value: Vec<u64>, other: &TruthRows, conjunctive: bool) -> Vec<u64> {
    let mut sum = value;
    let mut word = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            sum@.len() == value@.len() == other.value@.len(), word <= sum@.len(),
            forall|w: int| word <= w < sum@.len() ==> #[trigger] sum@[w] == value@[w],
            forall|w: int| 0 <= w < word ==>
                #[trigger] joins(conjunctive, value@[w], !0u64, other.value@[w], !0u64, sum@[w], !0u64),
        decreases sum@.len() - word,
    ))]
    while word < sum.len() {
        let out = joined_word(conjunctive, sum[word], !0u64, other.value[word], !0u64);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (a, b) = (value@[word as int], other.value@[word as int]);
            assert forall|row: u64| row < 64 implies #[trigger] lane(out.0, !0u64, row)
                == joined_truth(conjunctive, lane(a, !0u64, row), lane(b, !0u64, row)) by {
                every_row_is_known(row);
                assert(lane(out.0, out.1, row) == joined_truth(conjunctive, lane(a, !0u64, row), lane(b, !0u64, row)));
            }
        }
        sum[word] = out.0;
        word += 1;
    }
    sum
}

/// The orders of two present operands that a comparison admits, read once for each operator.
#[derive(Clone, Copy)]
pub struct Admits {
    less: bool,
    equal: bool,
    greater: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Admits {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|order: Order| #[trigger] out.takes(order) == holds(relation, order),
    ))]
    pub fn of(relation: Relation) -> Self {
        Self {
            less: matches!(truth::compared(relation, Some(Order::Less)), Some(true)),
            equal: matches!(truth::compared(relation, Some(Order::Equal)), Some(true)),
            greater: matches!(truth::compared(relation, Some(Order::Greater)), Some(true)),
        }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.takes(order)))]
    pub fn admits(self, order: Order) -> bool {
        match order {
            Order::Less => self.less,
            Order::Equal => self.equal,
            Order::Greater => self.greater,
        }
    }

    /// The same comparison with its operands swapped: `a < b` is `b > a`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|order: Order| #[trigger] out.takes(order) == self.takes(reversed(order)),
    ))]
    pub fn mirrored(self) -> Self {
        Self { less: self.greater, equal: self.equal, greater: self.less }
    }

    /// The rows whose boolean on the left stands against the one on the right in an admitted order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires left@.len() == right@.len(),
        ensures
            out@.len() == left@.len(),
            forall|at: int| 0 <= at < 64 * out@.len() ==>
                #[trigger] bit(out@, at) == self.takes(bool_order(bit(left@, at), bit(right@, at))),
    ))]
    pub fn bools(self, left: Vec<u64>, right: &[u64]) -> Vec<u64> {
        let equal = if self.equal { !0u64 } else { 0u64 };
        let less = if self.less { !0u64 } else { 0u64 };
        let greater = if self.greater { !0u64 } else { 0u64 };
        let mut out = left;
        let mut word = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                out@.len() == left@.len() == right@.len(), word <= out@.len(),
                forall|w: int| word <= w < out@.len() ==> #[trigger] out@[w] == left@[w],
                forall|w: int| 0 <= w < word ==> #[trigger] out@[w] == (equal & !(left@[w] ^ right@[w]))
                    | (less & !left@[w] & right@[w]) | (greater & left@[w] & !right@[w]),
            decreases out@.len() - word,
        ))]
        while word < out.len() {
            let (a, b) = (out[word], right[word]);
            out[word] = (equal & !(a ^ b)) | (less & !a & b) | (greater & a & !b);
            word += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| 0 <= at < 64 * out@.len() implies
                #[trigger] bit(out@, at) == self.takes(bool_order(bit(left@, at), bit(right@, at))) by {
                let (a, b, j) = (left@[at / 64], right@[at / 64], (at % 64) as u64);
                assert(out@[at / 64] == (equal & !(a ^ b)) | (less & !a & b) | (greater & a & !b));
                every_row_is_known(j);
                assert(((((equal & !(a ^ b)) | (less & !a & b) | (greater & a & !b)) >> j) & 1u64 == 1u64) == (
                    ((equal >> j) & 1u64 == 1u64 && ((a >> j) & 1u64 == 1u64) == ((b >> j) & 1u64 == 1u64))
                    || ((less >> j) & 1u64 == 1u64 && (a >> j) & 1u64 != 1u64 && (b >> j) & 1u64 == 1u64)
                    || ((greater >> j) & 1u64 == 1u64 && (a >> j) & 1u64 == 1u64 && (b >> j) & 1u64 != 1u64)))
                    by (bit_vector) requires j < 64u64;
            }
        }
        out
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const TRUTHS: [Option<bool>; 3] = [Some(false), None, Some(true)];

    fn rows(truth: &TruthRows) -> Vec<Option<bool>> { (0..truth.len()).map(|row| truth.truth(row)).collect() }

    fn bits_of(bits: &[bool]) -> Vec<u64> {
        let pack = |start: usize, end: usize| packed(end - start, |at| bits[start + at]);
        decided_words(bits.len(), pack, || Ok::<_, ()>(())).unwrap()
    }

    /// Unknown rows carry a set value bit, as the cell of a null row may.
    fn made(truths: &[Option<bool>]) -> TruthRows {
        let value: Vec<bool> = truths.iter().map(|truth| truth.unwrap_or(true)).collect();
        let known: Vec<bool> = truths.iter().map(Option::is_some).collect();
        let there = known.contains(&false).then(|| bits_of(&known));
        TruthRows::compared(bits_of(&value), there, truths.len())
    }

    #[test]
    fn every_row_of_a_page_has_the_truth_of_the_row_alone() {
        for len in [0usize, 1, 63, 64, 65, 200] {
            for (left_step, right_step) in [(1, 3), (2, 5), (3, 1)] {
                let left: Vec<_> = (0..len).map(|row| TRUTHS[row / left_step % 3]).collect();
                let right: Vec<_> = (0..len).map(|row| TRUTHS[row / right_step % 3]).collect();
                let definite: Vec<_> = (0..len).map(|row| Some(row % 7 < 3)).collect();
                for (a, b) in [(&left, &right), (&left, &definite), (&definite, &right), (&definite, &definite)] {
                    let of = |step: fn(Option<bool>, Option<bool>) -> Option<bool>| -> Vec<_> {
                        a.iter().zip(b).map(|(a, b)| step(*a, *b)).collect()
                    };
                    assert_eq!(rows(&made(a).joined(&made(b), true)), of(truth::and));
                    assert_eq!(rows(&made(a).joined(&made(b), false)), of(truth::or));
                }
                assert_eq!(rows(&made(&left).negated()), left.iter().map(|truth| truth::not(*truth)).collect::<Vec<_>>());
                for test in [Definite::IsTrue, Definite::IsFalse, Definite::IsUnknown, Definite::IsKnown] {
                    let passed: Vec<_> = left.iter().map(|truth| truth::tested(*truth, test)).collect();
                    assert_eq!(made(&left).passing(test), bits_of(&passed));
                    assert_eq!(rows(&made(&left).tested(test)), passed.into_iter().map(Some).collect::<Vec<_>>());
                }
            }
            for truth in TRUTHS { assert_eq!(rows(&TruthRows::constant(len, truth)), vec![truth; len]); }
        }
    }

    #[test]
    fn a_membership_is_unknown_beside_a_null_unless_a_value_matches() {
        let (matched, there) = ([true, false, true, false], [true, true, false, false]);
        let within = |there: Option<Vec<u64>>, absent| rows(&TruthRows::within(bits_of(&matched), there, absent, 4));
        assert_eq!(within(Some(bits_of(&there)), false), [Some(true), Some(false), None, None]);
        assert_eq!(within(Some(bits_of(&there)), true), [Some(true), None, None, None]);
        assert_eq!(within(None, false), [Some(true), Some(false), Some(true), Some(false)]);
        assert_eq!(within(None, true), [Some(true), None, Some(true), None]);
        assert_eq!(both(bits_of(&matched), &bits_of(&there)), bits_of(&[true, false, false, false]));
    }

    #[test]
    fn parts_of_any_length_follow_one_another() {
        for step in [1usize, 7, 63, 64, 65, 100] {
            let bits: Vec<bool> = (0..300).map(|row| row % 3 == 0 || row % 11 == 4).collect();
            let mut words = vec![0; words_for(bits.len())];
            for start in (0..bits.len()).step_by(step) {
                let part = &bits[start..bits.len().min(start + step)];
                words = placed(words, start, &bits_of(part), part.len());
            }
            assert_eq!(words, bits_of(&bits), "{step}");
        }
    }

    #[test]
    fn booleans_compare_and_mirror_as_their_order_does() {
        let (left, right) = ([false, false, true, true], [false, true, false, true]);
        for relation in [Relation::Eq, Relation::NotEq, Relation::Lt, Relation::LtEq, Relation::Gt, Relation::GtEq] {
            let admits = Admits::of(relation);
            let expected: Vec<bool> = (0..4)
                .map(|row| truth::compared(relation, Some(left[row].cmp(&right[row]).into())) == Some(true))
                .collect();
            assert_eq!(admits.bools(bits_of(&left), &bits_of(&right))[0] & 0b1111, bits_of(&expected)[0]);
            assert_eq!(admits.mirrored().bools(bits_of(&right), &bits_of(&left))[0] & 0b1111, bits_of(&expected)[0]);
            for literal in [false, true] {
                let on = |value: bool| admits.admits(value.cmp(&literal).into());
                let against = chosen(bits_of(&left), on(true), on(false))[0] & 0b1111;
                assert_eq!(against, bits_of(&left.map(on))[0]);
            }
        }
    }

    #[test]
    fn a_refused_pulse_ends_the_scan() {
        let pulses = std::cell::Cell::new(0);
        let pulse = || { pulses.set(pulses.get() + 1); if pulses.get() == 3 { Err("stopped") } else { Ok(()) } };
        assert_eq!(decided_words(5000, |start, end| packed(end - start, |_| true), pulse), Err("stopped"));
    }
}
