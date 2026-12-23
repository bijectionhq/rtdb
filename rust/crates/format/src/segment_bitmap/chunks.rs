//! The chunks of a segment bitmap in their one form.
//!
//! Chunks ascend without overlap inside the identifier space, no literal word is empty or full, no fill is empty, and no two
//! fills touch. The sequence is private and each way to change it keeps that form or changes nothing, so a decoder and a
//! builder cannot disagree about it. Equal sets have equal chunks.
//! `verification/verus/segment_chunks` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The number of 64-bit words that the identifier space spans, two to the 58th.
pub const WORDS: u64 = 0x0400_0000_0000_0000;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Chunk {
    /// The word `word`, holding the identifiers of `bits`: neither none nor all of them.
    Word { word: u64, bits: u64 },
    /// `words` consecutive full words starting at `word`.
    Fill { word: u64, words: u64 },
}

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, Default, PartialEq, Eq))]
pub struct Chunks {
    held: Vec<Chunk>,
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

pub open spec fn side_by_side(before: Option<Chunk>, after: Option<Chunk>) -> bool {
    match (before, after) { (Some(before), Some(after)) => in_order(before, after), _ => true }
}

impl Chunks {
    pub closed spec fn seq(self) -> Seq<Chunk> { self.held@ }

    pub open spec fn well(self) -> bool { canonical(self.seq()) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == chunk_ok(chunk)))]
fn sound(chunk: Chunk) -> bool {
    match chunk {
        Chunk::Word { word, bits } => word < WORDS && bits != 0 && bits != u64::MAX,
        Chunk::Fill { word, words } => words > 0 && words <= WORDS && word <= WORDS - words,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires before matches Some(chunk) ==> chunk_ok(chunk),
    ensures out == side_by_side(before, after),
))]
fn fits(before: Option<Chunk>, after: Option<Chunk>) -> bool {
    match (before, after) {
        (Some(before), Some(after)) => {
            let (end, start) = (before.end(), after.start());
            let both_full = matches!((before, after), (Chunk::Fill { .. }, Chunk::Fill { .. }));
            end < start || (end == start && !both_full)
        }
        _ => true,
    }
}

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
        ensures out == if self.seq().len() == 0 { 0 } else { end_word(self.seq().last()) },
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
        if !sound(chunk) || !fits(self.last(), Some(chunk)) { return false; }
        self.held.push(chunk);
        true
    }

    /// Adds `words` words from `word` on that each hold `bits`, and joins full words to a fill they touch. `false`, and
    /// nothing is added, for words in front of the last chunk or past the space, and for a stretch of partial words.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            !out || bits == 0 ==> final(self).seq() == old(self).seq(),
            out && bits != 0 ==> forall|at: int| #[trigger] bits_at(final(self).seq(), at)
                == if word <= at < word + words { bits } else { bits_at(old(self).seq(), at) },
    ))]
    pub fn append(&mut self, word: u64, words: u64, bits: u64) -> bool {
        if bits == 0 { return true; }
        if bits != u64::MAX {
            if words != 1 { return false; }
            let added = self.accept(Chunk::Word { word, bits });
            #[cfg(verus_keep_ghost)]
            proof! { if added { assert(self.seq().drop_last() =~= old(self).seq()); } }
            return added;
        }
        match self.last() {
            Some(Chunk::Fill { word: start, words: before }) if start + before == word => {
                if words == 0 || words > WORDS - word { return false; }
                let at = self.held.len() - 1;
                self.held[at] = Chunk::Fill { word: start, words: before + words };
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.seq().drop_last() =~= old(self).seq().drop_last()); }
                true
            }
            _ => {
                let added = self.accept(Chunk::Fill { word, words });
                #[cfg(verus_keep_ghost)]
                proof! { if added { assert(self.seq().drop_last() =~= old(self).seq()); } }
                added
            }
        }
    }

    /// Gives the literal word at `at` other bits, where it is one and stays one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(),
        ensures
            final(self).well(),
            !out ==> final(self).seq() == old(self).seq(),
            out ==> at < old(self).seq().len() && old(self).seq()[at as int] is Word
                && final(self).seq() == old(self).seq().update(at as int,
                    Chunk::Word { word: first_word(old(self).seq()[at as int]) as u64, bits }),
    ))]
    pub fn rewrite(&mut self, at: usize, bits: u64) -> bool {
        if at >= self.held.len() || bits == 0 || bits == u64::MAX { return false; }
        match self.held[at] {
            Chunk::Word { word, .. } => {
                self.held[at] = Chunk::Word { word, bits };
                true
            }
            Chunk::Fill { .. } => false,
        }
    }

    /// Puts `middle` in the place of the chunks from `low` to `high`. `false`, and nothing changes, where the two seams would
    /// break the form.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).well(), middle.well(),
        ensures
            final(self).well(),
            !out ==> final(self).seq() == old(self).seq(),
            out ==> low <= high <= old(self).seq().len() && final(self).seq()
                == old(self).seq().take(low as int) + middle.seq() + old(self).seq().skip(high as int),
    ))]
    pub fn replace(&mut self, low: usize, high: usize, middle: Chunks) -> bool {
        if low > high || high > self.held.len() { return false; }
        let before = if low > 0 { Some(self.held[low - 1]) } else { None };
        let after = if high < self.held.len() { Some(self.held[high]) } else { None };
        let seams = if middle.held.len() == 0 { fits(before, after) } else {
            fits(before, Some(middle.held[0])) && fits(middle.last(), after)
        };
        if !seams { return false; }
        let mut middle = middle.held;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost whole = self.held@; let ghost put = middle@; }
        let mut rest = self.held.split_off(high);
        self.held.truncate(low);
        self.held.append(&mut middle);
        self.held.append(&mut rest);
        #[cfg(verus_keep_ghost)]
        proof! {
            let left = whole.take(low as int);
            let right = whole.skip(high as int);
            let now = self.held@;
            assert(now =~= left + put + right);
            let seam = low + put.len();
            assert forall|i: int| 0 <= i < now.len() implies chunk_ok(#[trigger] now[i]) by {
                if i < low { assert(now[i] == whole[i]); }
                else if i < seam { assert(now[i] == put[i - low]); }
                else { assert(now[i] == whole[i - seam + high]); }
            }
            assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < now.len() implies
                in_order(#[trigger] now[i], #[trigger] now[j]) by {
                if j < low {
                    assert(now[i] == whole[i] && now[j] == whole[j]);
                } else if i >= low && j < seam {
                    assert(now[i] == put[i - low] && now[j] == put[j - low]);
                } else if i >= seam {
                    assert(now[i] == whole[i - seam + high] && now[j] == whole[j - seam + high]);
                } else if put.len() == 0 {
                    assert(now[i] == whole[low - 1] && now[j] == whole[high as int]);
                } else if j == low {
                    assert(now[i] == whole[low - 1] && now[j] == put[0]);
                } else {
                    assert(now[i] == put.last() && now[j] == whole[high as int]);
                }
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::{Chunk, Chunks, WORDS};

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
        assert!(chunks.append(5, WORDS - 5, u64::MAX));
        assert_eq!(chunks.as_slice()[1], Chunk::Fill { word: 2, words: WORDS - 2 });
        assert!(!chunks.append(WORDS, 1, u64::MAX));
    }

    #[test]
    fn a_replacement_keeps_the_form_at_both_seams() {
        let (left, right) = (Chunk::Fill { word: 0, words: 2 }, Chunk::Fill { word: 3, words: 1 });
        let mut chunks = of(&[left, Chunk::Word { word: 2, bits: 1 }, right]);
        let before = chunks.clone();
        assert!(!chunks.replace(1, 2, of(&[Chunk::Fill { word: 2, words: 1 }])));
        assert!(!chunks.replace(2, 1, Chunks::default()));
        assert!(!chunks.rewrite(0, 3) && !chunks.rewrite(1, 0) && !chunks.rewrite(3, 3));
        assert_eq!(chunks, before);
        assert!(chunks.rewrite(1, 3));
        assert_eq!(chunks.as_slice(), &[left, Chunk::Word { word: 2, bits: 3 }, right]);
        assert!(chunks.replace(1, 2, Chunks::default()));
        assert_eq!(chunks.as_slice(), &[left, right]);
        assert!(chunks.replace(0, 2, of(&[Chunk::Fill { word: 0, words: 4 }])));
        assert_eq!(chunks.as_slice(), &[Chunk::Fill { word: 0, words: 4 }]);
    }
}
