//! The chunks of a segment bitmap in their one form.
//!
//! Chunks ascend without overlap inside the identifier space, no literal word is empty or full, no fill is empty, and no two
//! fills touch. The sequence is private and each way to change it keeps that form, so a decoder and a merge cannot disagree
//! about it. A changed identifier changes nothing else, and a merge gives each word what its operation gives the words of
//! both sides. Equal sets have equal chunks.
//! `verification/verus/segment_chunks` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The number of 64-bit words that the identifier space spans, two to the 58th.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WORDS: u64 = 0x0400_0000_0000_0000;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Chunk {
    /// The word `word`, holding the identifiers of `bits`: neither none nor all of them.
    Word { word: u64, bits: u64 },
    /// `words` consecutive full words starting at `word`.
    Fill { word: u64, words: u64 },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Chunks {
    held: Vec<Chunk>,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the empty bitmap.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Chunks {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.seq() == Seq::<Chunk>::empty()))]
    fn default() -> Self { Self::with_capacity(0) }
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn first_word(chunk: Chunk) -> int {
    match chunk { Chunk::Word { word, .. } => word as int, Chunk::Fill { word, .. } => word as int }
}

/// The word after the chunk's last.
pub open spec fn end_word(chunk: Chunk) -> int {
    match chunk { Chunk::Word { word, .. } => word + 1, Chunk::Fill { word, words } => word + words }
}

pub open spec fn chunk_ok(chunk: Chunk) -> bool {
    end_word(chunk) <= WORDS && match chunk {
        Chunk::Word { bits, .. } => bits != 0 && bits != u64::MAX,
        Chunk::Fill { words, .. } => words > 0,
    }
}

pub open spec fn in_order(before: Chunk, after: Chunk) -> bool {
    end_word(before) <= first_word(after)
        && !(before is Fill && after is Fill && end_word(before) == first_word(after))
}

pub open spec fn canonical(chunks: Seq<Chunk>) -> bool {
    &&& forall|i: int| 0 <= i < chunks.len() ==> chunk_ok(#[trigger] chunks[i])
    &&& forall|i: int, j: int| 0 <= i && j == i + 1 && j < chunks.len() ==>
            in_order(#[trigger] chunks[i], #[trigger] chunks[j])
}

pub open spec fn covers_word(chunk: Chunk, word: int) -> bool { first_word(chunk) <= word < end_word(chunk) }

pub open spec fn chunk_bits(chunk: Chunk) -> u64 {
    match chunk { Chunk::Word { bits, .. } => bits, Chunk::Fill { .. } => u64::MAX }
}

/// The identifiers that the chunks hold of one word.
pub open spec fn bits_at(chunks: Seq<Chunk>, word: int) -> u64
    decreases chunks.len(),
{
    if chunks.len() == 0 { 0 }
    else if covers_word(chunks.last(), word) { chunk_bits(chunks.last()) }
    else { bits_at(chunks.drop_last(), word) }
}

/// The word after all of the chunks.
pub open spec fn end_of(chunks: Seq<Chunk>) -> int {
    if chunks.len() == 0 { 0 } else { end_word(chunks.last()) }
}

/// The word and the place in it that an identifier has.
pub open spec fn holds(chunks: Seq<Chunk>, id: u64) -> bool {
    (bits_at(chunks, (id / 64) as int) >> (id % 64)) & 1u64 == 1u64
}

/// The bits that a merge gives one word.
pub open spec fn merged_bits(side: Merge, a: u64, b: u64) -> u64 {
    match side { Merge::Either => a | b, Merge::Without => a & !b, Merge::Both => a & b }
}

pub proof fn a_prefix_is_canonical(chunks: Seq<Chunk>)
    requires canonical(chunks), chunks.len() > 0,
    ensures canonical(chunks.drop_last()),
{
    let rest = chunks.drop_last();
    assert forall|i: int| 0 <= i < rest.len() implies chunk_ok(#[trigger] rest[i]) by { assert(rest[i] == chunks[i]); }
    assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < rest.len() implies
        in_order(#[trigger] rest[i], #[trigger] rest[j]) by {
        assert(rest[i] == chunks[i] && rest[j] == chunks[j]);
    }
}

/// A chunk starts no earlier than one before it, and past that one's end.
pub proof fn chunks_ascend(chunks: Seq<Chunk>, i: int, j: int)
    requires canonical(chunks), 0 <= i <= j < chunks.len(),
    ensures
        first_word(chunks[i]) <= first_word(chunks[j]),
        i < j ==> end_word(chunks[i]) <= first_word(chunks[j]),
    decreases j - i,
{
    assert(chunk_ok(chunks[i]));
    if i < j {
        chunks_ascend(chunks, i, j - 1);
        assert(chunk_ok(chunks[j - 1]));
        assert(in_order(chunks[j - 1], chunks[j]));
    }
}

/// Nothing is held between two chunks, in front of the first or past the last.
pub proof fn clear_between(chunks: Seq<Chunk>, at: int, word: int)
    requires
        canonical(chunks), 0 <= at <= chunks.len(),
        at > 0 ==> end_word(chunks[at - 1]) <= word,
        at < chunks.len() ==> word < first_word(chunks[at]),
    ensures bits_at(chunks, word) == 0,
    decreases chunks.len(),
{
    reveal(bits_at);
    if chunks.len() > 0 {
        let last = chunks.len() - 1;
        let rest = chunks.drop_last();
        a_prefix_is_canonical(chunks);
        assert(chunk_ok(chunks[last]));
        if at == chunks.len() {
            if last > 0 {
                assert(chunk_ok(chunks[last - 1]));
                chunks_ascend(chunks, last - 1, last);
                assert(rest[last - 1] == chunks[last - 1]);
            }
            clear_between(rest, last, word);
        } else {
            chunks_ascend(chunks, at, last);
            if at > 0 { assert(rest[at - 1] == chunks[at - 1]); }
            if at < last { assert(rest[at] == chunks[at]); }
            clear_between(rest, at, word);
        }
        assert(!covers_word(chunks.last(), word));
        assert(bits_at(chunks, word) == bits_at(rest, word));
    }
}

/// A word that a chunk covers holds that chunk's bits.
pub proof fn found_in(chunks: Seq<Chunk>, at: int, word: int)
    requires canonical(chunks), 0 <= at < chunks.len(), covers_word(chunks[at], word),
    ensures bits_at(chunks, word) == chunk_bits(chunks[at]),
    decreases chunks.len(),
{
    reveal(bits_at);
    let last = chunks.len() - 1;
    if at < last {
        chunks_ascend(chunks, at, last);
        a_prefix_is_canonical(chunks);
        assert(chunks.drop_last()[at] == chunks[at]);
        found_in(chunks.drop_last(), at, word);
    }
}

pub proof fn joined_are_canonical(left: Seq<Chunk>, right: Seq<Chunk>)
    requires
        canonical(left), canonical(right),
        left.len() > 0 && right.len() > 0 ==> in_order(left.last(), right[0]),
    ensures canonical(left + right),
{
    let all = left + right;
    let seam = left.len() as int;
    assert forall|i: int| 0 <= i < all.len() implies chunk_ok(#[trigger] all[i]) by {
        if i < seam { assert(all[i] == left[i]); } else { assert(all[i] == right[i - seam]); }
    }
    assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < all.len() implies
        in_order(#[trigger] all[i], #[trigger] all[j]) by {
        if j < seam { assert(all[i] == left[i] && all[j] == left[j]); }
        else if i >= seam { assert(all[i] == right[i - seam] && all[j] == right[j - seam]); }
        else { assert(all[i] == left.last() && all[j] == right[0]); }
    }
}

/// A word holds what the later chunks hold of it, and otherwise what the earlier ones do.
pub proof fn joined_bits(left: Seq<Chunk>, right: Seq<Chunk>, word: int)
    requires canonical(right),
    ensures bits_at(left + right, word) == if bits_at(right, word) != 0 { bits_at(right, word) } else { bits_at(left, word) },
    decreases right.len(),
{
    reveal(bits_at);
    if right.len() == 0 {
        assert(left + right =~= left);
    } else {
        assert(chunk_ok(right[right.len() - 1]));
        a_prefix_is_canonical(right);
        assert((left + right).last() == right.last());
        assert((left + right).drop_last() =~= left + right.drop_last());
        joined_bits(left, right.drop_last(), word);
    }
}

/// The two parts of a cut are canonical, and the later one holds nothing in front of its first chunk.
pub proof fn cut_in_two(chunks: Seq<Chunk>, at: int)
    requires canonical(chunks), 0 <= at <= chunks.len(),
    ensures
        chunks == chunks.take(at) + chunks.skip(at),
        canonical(chunks.take(at)), canonical(chunks.skip(at)),
        at > 0 && at < chunks.len() ==> in_order(chunks.take(at).last(), chunks.skip(at)[0]),
{
    let left = chunks.take(at);
    let right = chunks.skip(at);
    assert(chunks =~= left + right);
    assert forall|i: int| 0 <= i < left.len() implies chunk_ok(#[trigger] left[i]) by { assert(left[i] == chunks[i]); }
    assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < left.len() implies
        in_order(#[trigger] left[i], #[trigger] left[j]) by { assert(left[i] == chunks[i] && left[j] == chunks[j]); }
    assert forall|i: int| 0 <= i < right.len() implies chunk_ok(#[trigger] right[i]) by { assert(right[i] == chunks[at + i]); }
    assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < right.len() implies
        in_order(#[trigger] right[i], #[trigger] right[j]) by {
        assert(right[i] == chunks[at + i] && right[j] == chunks[at + j]);
    }
    if at > 0 && at < chunks.len() { assert(in_order(chunks[at - 1], chunks[at])); }
}

/// A walk stands at the first chunk that ends past `word`.
pub open spec fn stands(chunks: Seq<Chunk>, next: int, word: int) -> bool {
    &&& 0 <= next <= chunks.len()
    &&& next > 0 ==> end_word(chunks[next - 1]) <= word
    &&& next < chunks.len() ==> word < end_word(chunks[next])
}

impl Chunks {
    pub closed spec fn seq(self) -> Seq<Chunk> { self.held@ }

    pub open spec fn well(self) -> bool { canonical(self.seq()) }
}

}

/// What a merge keeps of two sets.
#[derive(Clone, Copy)]
pub enum Merge {
    Either,
    /// The identifiers of the first set that the second does not hold.
    Without,
    Both,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == merged_bits(side, a, b),
    merged_bits(side, 0, 0) == 0,
    (a == 0 || a == u64::MAX) && (b == 0 || b == u64::MAX) ==> out == 0 || out == u64::MAX,
))]
fn merge_word(side: Merge, a: u64, b: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((0u64 | 0u64) == 0u64 && (0u64 & !0u64) == 0u64 && (0u64 & 0u64) == 0u64) by (bit_vector);
        assert((a == 0u64 || a == 0xffff_ffff_ffff_ffffu64) && (b == 0u64 || b == 0xffff_ffff_ffff_ffffu64) ==>
            ((a | b) == 0u64 || (a | b) == 0xffff_ffff_ffff_ffffu64)
            && ((a & !b) == 0u64 || (a & !b) == 0xffff_ffff_ffff_ffffu64)
            && ((a & b) == 0u64 || (a & b) == 0xffff_ffff_ffff_ffffu64)) by (bit_vector);
    }
    match side {
        Merge::Either => a | b,
        Merge::Without => a & !b,
        Merge::Both => a & b,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == chunk_ok(chunk)))]
fn sound(chunk: Chunk) -> bool {
    match chunk {
        Chunk::Word { word, bits } => word < WORDS && bits != 0 && bits != u64::MAX,
        Chunk::Fill { word, words } => words > 0 && words <= WORDS && word <= WORDS - words,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires chunk_ok(before), ensures out == in_order(before, after)))]
fn follows(before: Chunk, after: Chunk) -> bool {
    let (end, start) = (before.end(), after.start());
    let both_full = matches!((before, after), (Chunk::Fill { .. }, Chunk::Fill { .. }));
    end < start || (end == start && !both_full)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Chunk {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == first_word(self)))]
    pub fn start(self) -> u64 {
        match self {
            Chunk::Word { word, .. } => word,
            Chunk::Fill { word, .. } => word,
        }
    }

    /// The word after the chunk's last.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires chunk_ok(self), ensures out == end_word(self)))]
    pub fn end(self) -> u64 {
        match self {
            Chunk::Word { word, .. } => word + 1,
            Chunk::Fill { word, words } => word + words,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Chunks {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.seq() == Seq::<Chunk>::empty()))]
    pub fn with_capacity(chunks: usize) -> Chunks { Chunks { held: Vec::with_capacity(chunks) } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.seq()))]
    pub fn as_slice(&self) -> &[Chunk] { self.held.as_slice() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if self.seq().len() == 0 { None::<Chunk> } else { Some(self.seq().last()) },
    ))]
    fn last(&self) -> Option<Chunk> {
        if self.held.len() == 0 { None } else { Some(self.held[self.held.len() - 1]) }
    }

    /// The word after the last chunk, or the first word where there is none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == end_of(self.seq()), out <= WORDS,
    ))]
    pub fn end(&self) -> u64 {
        match self.last() { Some(chunk) => chunk.end(), None => 0 }
    }

    /// Adds `chunk` after the others where the form allows it, and only there.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            out <==> chunk_ok(chunk) && (old(self).seq().len() == 0 || in_order(old(self).seq().last(), chunk)),
            final(self).seq() == if out { old(self).seq().push(chunk) } else { old(self).seq() },
    ))]
    pub fn accept(&mut self, chunk: Chunk) -> bool {
        if !sound(chunk) { return false; }
        match self.last() {
            Some(last) if !follows(last, chunk) => return false,
            _ => {}
        }
        self.held.push(chunk);
        true
    }

    /// Adds `words` words from `word` on that each hold `bits`, and joins full words to a fill they touch.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).well(), end_of(old(self).seq()) <= word, word + words <= WORDS,
            words == 1 || bits == 0 || bits == u64::MAX,
        ensures
            final(self).well(), end_of(final(self).seq()) <= word + words,
            forall|at: int| #[trigger] bits_at(final(self).seq(), at)
                == if word <= at < word + words { bits } else { bits_at(old(self).seq(), at) },
    ))]
    fn append(&mut self, word: u64, words: u64, bits: u64) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| word <= at implies #[trigger] bits_at(self.seq(), at) == 0 by {
                clear_between(self.seq(), self.seq().len() as int, at);
            }
        }
        if bits == 0 || words == 0 { return; }
        if bits != u64::MAX {
            self.held.push(Chunk::Word { word, bits });
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.seq().drop_last() =~= old(self).seq()); }
            return;
        }
        match self.last() {
            Some(Chunk::Fill { word: start, words: before }) if start + before == word => {
                let at = self.held.len() - 1;
                self.held[at] = Chunk::Fill { word: start, words: before + words };
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.seq().drop_last() =~= old(self).seq().drop_last()); }
            }
            _ => {
                self.held.push(Chunk::Fill { word, words });
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.seq().drop_last() =~= old(self).seq()); }
            }
        }
    }

    /// How many chunks start at or in front of `word`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out <= self.seq().len(),
            out > 0 ==> first_word(self.seq()[out - 1]) <= word,
            out < self.seq().len() ==> word < first_word(self.seq()[out as int]),
    ))]
    fn started(&self, word: u64) -> usize {
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (first_word(*chunk) <= word)))]
            |chunk: &Chunk| -> bool { (*chunk).start() <= word }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(|chunk: Chunk| first_word(chunk) <= word) }
        let at = cut::partition_point(self.held.as_slice(), test);
        at
    }

    /// The identifiers held of `word`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == bits_at(self.seq(), word as int)))]
    fn word_bits(&self, word: u64) -> u64 {
        let at = self.started(word);
        if at > 0 {
            let chunk = self.held[at - 1];
            #[cfg(verus_keep_ghost)]
            proof! { assert(chunk_ok(self.seq()[at - 1])); }
            if word < chunk.end() {
                #[cfg(verus_keep_ghost)]
                proof! { found_in(self.seq(), at - 1, word as int); }
                return match chunk { Chunk::Word { bits, .. } => bits, Chunk::Fill { .. } => u64::MAX };
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! { clear_between(self.seq(), at as int, word as int); }
        0
    }

    /// Puts `rest` after the chunks. Two fills that meet become one.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).well(), canonical(rest@),
            rest@.len() > 0 ==> end_of(old(self).seq()) <= first_word(rest@[0]),
        ensures
            final(self).well(),
            forall|at: int| #[trigger] bits_at(final(self).seq(), at)
                == if bits_at(rest@, at) != 0 { bits_at(rest@, at) } else { bits_at(old(self).seq(), at) },
    ))]
    fn join(&mut self, rest: Vec<Chunk>) {
        let mut rest = rest;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost left = self.held@; let ghost right = rest@; }
        if rest.len() > 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(chunk_ok(right[0]));
                if left.len() > 0 { assert(chunk_ok(left[left.len() - 1])); }
            }
            match (self.last(), rest[0]) {
                (Some(Chunk::Fill { word, words }), Chunk::Fill { word: next, words: more }) if word + words == next => {
                    self.held.pop();
                    rest[0] = Chunk::Fill { word, words: words + more };
                    self.held.append(&mut rest);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let one = Chunk::Fill { word, words: (words + more) as u64 };
                        let before = left.drop_last();
                        let after = right.skip(1);
                        let grown = before.push(one);
                        a_prefix_is_canonical(left);
                        cut_in_two(right, 1);
                        if before.len() > 0 { assert(in_order(left[left.len() - 2], left[left.len() - 1])); }
                        assert(canonical(grown)) by {
                            assert(canonical(seq![one]));
                            joined_are_canonical(before, seq![one]);
                            assert(grown =~= before + seq![one]);
                        }
                        assert(right.take(1).last() == right[0]);
                        joined_are_canonical(grown, after);
                        assert(self.held@ =~= grown + after);
                        assert forall|at: int| #[trigger] bits_at(self.seq(), at)
                            == if bits_at(right, at) != 0 { bits_at(right, at) } else { bits_at(left, at) } by {
                            joined_bits(grown, after, at);
                            joined_bits(right.take(1), after, at);
                            assert(grown.drop_last() =~= before);
                            assert(right.take(1).drop_last() =~= Seq::<Chunk>::empty());
                            assert(bits_at(right.take(1).drop_last(), at) == 0);
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
        self.held.append(&mut rest);
        #[cfg(verus_keep_ghost)]
        proof! {
            joined_are_canonical(left, right);
            assert(self.held@ =~= left + right);
            assert forall|at: int| #[trigger] bits_at(self.seq(), at)
                == if bits_at(right, at) != 0 { bits_at(right, at) } else { bits_at(left, at) } by {
                joined_bits(left, right, at);
            }
        }
    }

    /// Gives `word` the identifiers `bits`. It costs the chunks past the word, and nothing past the last one. A literal word
    /// that stays one is changed in place.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(), word < WORDS,
        ensures
            final(self).well(),
            forall|at: int| #[trigger] bits_at(final(self).seq(), at)
                == if at == word { bits } else { bits_at(old(self).seq(), at) },
    ))]
    fn set_word(&mut self, word: u64, bits: u64) {
        let at = self.started(word);
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost whole = self.held@;
            let ghost left = whole.take(at as int);
            let ghost right = whole.skip(at as int);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            cut_in_two(whole, at as int);
            if at > 0 { assert(left.last() == whole[at - 1]); }
            if at < whole.len() { assert(right[0] == whole[at as int]); }
            clear_between(right, 0, word as int);
        }
        if at > 0 && bits != 0 && bits != u64::MAX {
            match self.held[at - 1] {
                Chunk::Word { word: held, .. } if held == word => {
                    self.held[at - 1] = Chunk::Word { word, bits };
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let changed = left.drop_last().push(Chunk::Word { word, bits });
                        assert(self.held@ =~= changed + right);
                        assert forall|w: int| #[trigger] bits_at(self.seq(), w)
                            == if w == word { bits } else { bits_at(whole, w) } by {
                            joined_bits(changed, right, w);
                            joined_bits(left, right, w);
                            assert(changed.drop_last() =~= left.drop_last());
                        }
                    }
                    return;
                }
                _ => {}
            }
        }
        let rest = self.held.split_off(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.held@ =~= left);
            assert(rest@ =~= right);
            if left.len() > 0 { assert(chunk_ok(left[left.len() - 1])); }
        }
        match self.last() {
            Some(chunk) if word < chunk.end() => {
                let (start, end) = (chunk.start(), chunk.end());
                self.held.pop();
                #[cfg(verus_keep_ghost)]
                proof! {
                    a_prefix_is_canonical(left);
                    if left.len() > 1 { assert(in_order(left[left.len() - 2], left[left.len() - 1])); }
                    assert(self.held@ =~= left.drop_last());
                }
                self.append(start, word - start, u64::MAX);
                self.append(word, 1, bits);
                self.append(word + 1, end - word - 1, u64::MAX);
            }
            _ => self.append(word, 1, bits),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|w: int| #[trigger] bits_at(self.seq(), w)
                == if w == word { bits } else { bits_at(left, w) } by {}
            assert forall|w: int| #[trigger] bits_at(whole, w)
                == if bits_at(right, w) != 0 { bits_at(right, w) } else { bits_at(left, w) } by {
                joined_bits(left, right, w);
            }
        }
        self.join(rest);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.well(), ensures out == holds(self.seq(), id)))]
    pub fn contains(&self, id: u64) -> bool { (self.word_bits(id / 64) >> (id % 64)) & 1 == 1 }

    /// Adds `id`, returning whether it was absent.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(), out == !holds(old(self).seq(), id),
            forall|other: u64| #[trigger] holds(final(self).seq(), other) == (other == id || holds(old(self).seq(), other)),
    ))]
    pub fn insert(&mut self, id: u64) -> bool {
        let (word, place) = (id / 64, id % 64);
        let bits = self.word_bits(word);
        if (bits >> place) & 1 == 1 { return false; }
        self.set_word(word, bits | (1u64 << place));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: u64| #[trigger] holds(self.seq(), other) == (other == id || holds(old(self).seq(), other)) by {
                let q = other % 64;
                assert(((bits | (1u64 << place)) >> q) & 1u64 == 1u64 <==> (place == q || (bits >> q) & 1u64 == 1u64))
                    by (bit_vector) requires place < 64u64, q < 64u64;
            }
        }
        true
    }

    /// Removes `id`, returning whether it was present.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(), out == holds(old(self).seq(), id),
            forall|other: u64| #[trigger] holds(final(self).seq(), other) == (other != id && holds(old(self).seq(), other)),
    ))]
    pub fn remove(&mut self, id: u64) -> bool {
        let (word, place) = (id / 64, id % 64);
        let bits = self.word_bits(word);
        if (bits >> place) & 1 != 1 { return false; }
        self.set_word(word, bits & !(1u64 << place));
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: u64| #[trigger] holds(self.seq(), other) == (other != id && holds(old(self).seq(), other)) by {
                let q = other % 64;
                assert(((bits & !(1u64 << place)) >> q) & 1u64 == 1u64 <==> (place != q && (bits >> q) & 1u64 == 1u64))
                    by (bit_vector) requires place < 64u64, q < 64u64;
            }
        }
        true
    }

    /// The bits of `word` and how many words from it on hold the same, for a walk that stands at `next`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), word < WORDS, stands(self.seq(), next as int, word as int),
        ensures
            out.1 > 0, word + out.1 <= WORDS, out.1 == 1 || out.0 == 0 || out.0 == u64::MAX,
            forall|at: int| word <= at < word + out.1 ==> #[trigger] bits_at(self.seq(), at) == out.0,
    ))]
    fn stretch(&self, next: usize, word: u64) -> (u64, u64) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| word <= at < WORDS && (next < self.seq().len() ==> at < first_word(self.seq()[next as int]))
                implies #[trigger] bits_at(self.seq(), at) == 0 by {
                clear_between(self.seq(), next as int, at);
            }
        }
        if next >= self.held.len() { return (0, WORDS - word); }
        let chunk = self.held[next];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(chunk_ok(self.seq()[next as int]));
            assert forall|at: int| covers_word(chunk, at) implies #[trigger] bits_at(self.seq(), at) == chunk_bits(chunk) by {
                found_in(self.seq(), next as int, at);
            }
        }
        if word < chunk.start() { return (0, chunk.start() - word); }
        match chunk {
            Chunk::Word { bits, .. } => (bits, 1),
            Chunk::Fill { .. } => (u64::MAX, chunk.end() - word),
        }
    }

    /// Where a walk that stood at `next` stands once it reaches `word`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), next <= self.seq().len(), next > 0 ==> end_word(self.seq()[next - 1]) <= word,
        ensures stands(self.seq(), out as int, word as int),
    ))]
    fn passed(&self, next: usize, word: u64) -> usize {
        let mut next = next;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), next <= self.seq().len(), next > 0 ==> end_word(self.seq()[next - 1]) <= word,
            ensures stands(self.seq(), next as int, word as int),
            decreases self.seq().len() - next,
        ))]
        while next < self.held.len() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(chunk_ok(self.seq()[next as int])); }
            if self.held[next].end() > word { break; }
            next += 1;
        }
        next
    }

    /// The set whose every word is what `side` gives the words of both sets, in one pass over the chunks of both. A fill is
    /// never expanded.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), other.well(),
        ensures
            out.well(),
            forall|at: int| #[trigger] bits_at(out.seq(), at)
                == merged_bits(side, bits_at(self.seq(), at), bits_at(other.seq(), at)),
    ))]
    pub fn merged(&self, other: &Chunks, side: Merge) -> Chunks {
        let mut out = Chunks::with_capacity(0);
        let (mut a, mut b) = (self.passed(0, 0), other.passed(0, 0));
        let mut word = 0u64;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(merged_bits(side, 0, 0) == 0) by {
                assert((0u64 | 0u64) == 0u64 && (0u64 & !0u64) == 0u64 && (0u64 & 0u64) == 0u64) by (bit_vector);
            }
            assert forall|at: int| at < 0 implies #[trigger] bits_at(out.seq(), at)
                == merged_bits(side, bits_at(self.seq(), at), bits_at(other.seq(), at)) by {
                clear_between(self.seq(), 0, at);
                clear_between(other.seq(), 0, at);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), other.well(), out.well(), word <= WORDS, end_of(out.seq()) <= word,
                stands(self.seq(), a as int, word as int), stands(other.seq(), b as int, word as int),
                merged_bits(side, 0, 0) == 0,
                forall|at: int| at < word ==> #[trigger] bits_at(out.seq(), at)
                    == merged_bits(side, bits_at(self.seq(), at), bits_at(other.seq(), at)),
            decreases WORDS - word,
        ))]
        while a < self.held.len() || b < other.held.len() {
            #[cfg(verus_keep_ghost)]
            proof! {
                if a < self.seq().len() { assert(chunk_ok(self.seq()[a as int])); }
                if b < other.seq().len() { assert(chunk_ok(other.seq()[b as int])); }
            }
            let (left, left_run) = self.stretch(a, word);
            let (right, right_run) = other.stretch(b, word);
            let run = if left_run < right_run { left_run } else { right_run };
            out.append(word, run, merge_word(side, left, right));
            word += run;
            a = self.passed(a, word);
            b = other.passed(b, word);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: int| #[trigger] bits_at(out.seq(), at)
                == merged_bits(side, bits_at(self.seq(), at), bits_at(other.seq(), at)) by {
                if at >= word {
                    clear_between(self.seq(), a as int, at);
                    clear_between(other.seq(), b as int, at);
                    clear_between(out.seq(), out.seq().len() as int, at);
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::{Chunk, Chunks, WORDS};

    #[test]
    fn the_default_bitmap_accepts_the_first_word() {
        let mut chunks = Chunks::default();
        assert!(chunks.as_slice().is_empty());
        assert_eq!(chunks.end(), 0);
        assert!(chunks.accept(Chunk::Word { word: 0, bits: 1 }));
    }

    fn of(chunks: &[Chunk]) -> Chunks {
        let mut out = Chunks::default();
        for &chunk in chunks { assert!(out.accept(chunk)); }
        out
    }

    #[test]
    fn a_chunk_that_breaks_the_form_is_not_kept() {
        let mut chunks = of(&[Chunk::Word { word: 1, bits: 1 }, Chunk::Fill { word: 2, words: 3 }]);
        let before = chunks.clone();
        for chunk in [
            Chunk::Word { word: 4, bits: 1 },
            Chunk::Word { word: 5, bits: 0 },
            Chunk::Word { word: 5, bits: u64::MAX },
            Chunk::Word { word: WORDS, bits: 1 },
            Chunk::Fill { word: 5, words: 1 },
            Chunk::Fill { word: 6, words: 0 },
            Chunk::Fill { word: 6, words: WORDS },
            Chunk::Fill { word: 6, words: u64::MAX },
        ] {
            assert!(!chunks.accept(chunk), "{chunk:?}");
            assert_eq!(chunks, before);
        }
    }

    #[test]
    fn a_changed_word_splits_and_joins_the_fills_around_it() {
        let whole = Chunk::Fill { word: WORDS - 3, words: 3 };
        let mut chunks = of(&[whole]);
        chunks.set_word(WORDS - 2, 0);
        assert_eq!(chunks.as_slice(), &[Chunk::Fill { word: WORDS - 3, words: 1 }, Chunk::Fill { word: WORDS - 1, words: 1 }]);
        chunks.set_word(WORDS - 2, 6);
        assert_eq!(chunks.as_slice()[1], Chunk::Word { word: WORDS - 2, bits: 6 });
        chunks.set_word(WORDS - 2, 5);
        assert_eq!(chunks.as_slice()[1], Chunk::Word { word: WORDS - 2, bits: 5 });
        chunks.set_word(WORDS - 2, u64::MAX);
        assert_eq!(chunks.as_slice(), &[whole]);
        chunks.set_word(0, 1);
        assert_eq!(chunks.as_slice(), &[Chunk::Word { word: 0, bits: 1 }, whole]);
    }
}
