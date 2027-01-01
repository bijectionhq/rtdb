//! In which page of a run a closed unit lies, the filter over all of them, and what the pages that were read say.
//!
//! A unit is known by its digest. The first bytes choose the page, and the next ones the marks in the filter, so a lookup
//! reads at most one page of a run. The filter admits each unit that it was built from. It may admit another one too, so only
//! the page says that a unit is closed. A page that was not read says nothing, and then nobody says that the unit is open.
//!
//! Verus area `closed_units`.
#![allow(unexpected_cfgs)]

use rtdb_scalar::packed_bits::PackedBits;
use rtdb_format_keys::trie::{admits_entry, bits_for, mark_entry};
use rtdb_blob::digest_step::digest_is;
#[cfg(verus_keep_ghost)]
use rtdb_format_keys::trie::admits;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many units a page holds on average.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const UNITS_PER_PAGE: u64 = 1024;

/// The most pages of a run. A larger run has larger pages.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const MOST_PAGES: u64 = 4096;

#[cfg(verus_keep_ghost)]
verus! {

/// Eight bytes of a digest as a number.
pub open spec fn word_of(unit: Seq<u8>, at: int) -> u64 {
    (unit[at] as u64) | ((unit[at + 1] as u64) << 8) | ((unit[at + 2] as u64) << 16) | ((unit[at + 3] as u64) << 24)
        | ((unit[at + 4] as u64) << 32) | ((unit[at + 5] as u64) << 40) | ((unit[at + 6] as u64) << 48) | ((unit[at + 7] as u64) << 56)
}

pub open spec fn page_of(unit: Seq<u8>, pages: int) -> int { word_of(unit, 0) as int % pages }

/// The unit is among `units`.
pub open spec fn among(units: Seq<[u8; 32]>, unit: Seq<u8>) -> bool {
    exists|k: int| 0 <= k < units.len() && (#[trigger] units[k])@ == unit
}

/// The filter admits the unit.
pub open spec fn admitted(marks: PackedBits, unit: Seq<u8>) -> bool { admits(marks, word_of(unit, 8), word_of(unit, 16)) }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at <= 24,
    ensures out == word_of(unit@, at as int),
))]
fn word(unit: &[u8; 32], at: usize) -> u64 {
    (unit[at] as u64) | ((unit[at + 1] as u64) << 8) | ((unit[at + 2] as u64) << 16) | ((unit[at + 3] as u64) << 24)
        | ((unit[at + 4] as u64) << 32) | ((unit[at + 5] as u64) << 40) | ((unit[at + 6] as u64) << 48) | ((unit[at + 7] as u64) << 56)
}

/// A page may be empty, but no byte after the tag may fall outside a complete digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match tagged { Some(body) => body@.len() % 32 == 0, None => false },
))]
pub(super) fn complete_page(tagged: Option<&[u8]>) -> bool {
    match tagged {
        Some(body) => body.len() % 32 == 0,
        None => false,
    }
}

/// How many pages a run of so many units has.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures 0 < out <= MOST_PAGES))]
pub(crate) fn pages_for(units: u64) -> u32 {
    let pages = units / UNITS_PER_PAGE;
    if pages >= MOST_PAGES { MOST_PAGES as u32 } else { pages as u32 + 1 }
}

/// The page that holds `unit`, if the run does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pages > 0,
    ensures out < pages, out as int == page_of(unit@, pages as int),
))]
pub(crate) fn page_with(unit: &[u8; 32], pages: u32) -> u32 { (word(unit, 0) % (pages as u64)) as u32 }

/// Count the actual partition before copying digests so a skewed page never grows by repeated doubling.
/// The histogram uses the same slot count as the destination vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < count <= u32::MAX,
    ensures
        out@.len() == count,
        forall|p: int| 0 <= p < count ==> #[trigger] out@[p] <= units@.len(),
))]
fn page_sizes(units: &[[u8; 32]], count: usize) -> Vec<usize> {
    let pages = count as u32;
    let mut sizes: Vec<usize> = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            sizes@.len() <= count,
            forall|p: int| 0 <= p < sizes@.len() ==> #[trigger] sizes@[p] == 0,
        decreases count - sizes@.len(),
    ))]
    while sizes.len() < count {
        sizes.push(0);
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= units@.len(),
            pages > 0,
            pages == count,
            sizes@.len() == pages,
            forall|p: int| 0 <= p < pages ==> #[trigger] sizes@[p] <= at,
        decreases units@.len() - at,
    ))]
    while at < units.len() {
        let page = page_with(&units[at], pages) as usize;
        let next = sizes[page] + 1;
        sizes[page] = next;
        at += 1;
    }
    sizes
}

/// `units` in their pages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires pages > 0,
    ensures
        out@.len() == pages,
        forall|i: int| 0 <= i < units@.len() ==> among(out@[page_of((#[trigger] units@[i])@, pages as int)]@, units@[i]@),
        forall|p: int, k: int| 0 <= p < pages && 0 <= k < out@[p]@.len() ==> among(units@, (#[trigger] out@[p]@[k])@),
))]
pub(crate) fn dealt(units: &[[u8; 32]], pages: u32) -> Vec<Vec<[u8; 32]>> {
    let count = pages as usize;
    // The usual single-page run already has its exact size.
    let sizes = if count == 1 { Vec::new() } else { page_sizes(units, count) };
    let mut out: Vec<Vec<[u8; 32]>> = Vec::with_capacity(count);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            count == 1 || sizes@.len() == count,
            out@.len() <= count,
            forall|p: int| 0 <= p < out@.len() ==> (#[trigger] out@[p])@.len() == 0,
        decreases count - out@.len(),
    ))]
    while out.len() < count {
        let size = if count == 1 { units.len() } else { sizes[out.len()] };
        let none: Vec<[u8; 32]> = Vec::with_capacity(size);
        out.push(none);
    }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= units@.len(),
            pages > 0,
            count == pages,
            out@.len() == count,
            forall|i: int| 0 <= i < at ==> among(out@[page_of((#[trigger] units@[i])@, pages as int)]@, units@[i]@),
            forall|p: int, k: int| 0 <= p < pages && 0 <= k < out@[p]@.len() ==> among(units@, (#[trigger] out@[p]@[k])@),
        decreases units@.len() - at,
    ))]
    while at < units.len() {
        let unit = units[at];
        let page = page_with(&unit, pages) as usize;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        out[page].push(unit);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(out@[page as int]@ == before[page as int]@.push(unit));
            assert(forall|p: int| 0 <= p < pages && p != page ==> #[trigger] out@[p] == before[p]);
            assert forall|i: int| 0 <= i < at + 1 implies among(out@[page_of((#[trigger] units@[i])@, pages as int)]@, units@[i]@) by {
                let p = page_of(units@[i]@, pages as int);
                if i < at {
                    let k = choose|k: int| 0 <= k < before[p]@.len() && (#[trigger] before[p]@[k])@ == units@[i]@;
                    assert(out@[p]@[k] == before[p]@[k]);
                } else {
                    assert(out@[p]@[before[p]@.len() as int]@ == units@[i]@);
                }
            }
            assert forall|p: int, k: int| 0 <= p < pages && 0 <= k < out@[p]@.len() implies among(units@, (#[trigger] out@[p]@[k])@) by {
                if p == page && k == before[p]@.len() { assert(units@[at as int]@ == out@[p]@[k]@); }
                else { assert(out@[p]@[k] == before[p]@[k]); }
            }
        }
        at += 1;
    }
    out
}

/// The filter over `units`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.well(), out.size() > 0,
        forall|i: int| 0 <= i < units@.len() ==> admitted(out, (#[trigger] units@[i])@),
))]
pub(crate) fn filter_of(units: &[[u8; 32]]) -> PackedBits {
    let mut marks = PackedBits::new(bits_for(units.len()) as usize);
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= units@.len(), marks.well(), marks.size() > 0,
            forall|i: int| 0 <= i < at ==> admitted(marks, (#[trigger] units@[i])@),
        decreases units@.len() - at,
    ))]
    while at < units.len() {
        mark_entry(&mut marks, word(&units[at], 8), word(&units[at], 16));
        at += 1;
    }
    marks
}

/// Whether the filter asks for the page of `unit`. One that says no is always right.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires marks.well(), marks.size() > 0,
    ensures out == admitted(*marks, unit@),
))]
pub(crate) fn asks_for(marks: &PackedBits, unit: &[u8; 32]) -> bool { admits_entry(marks, word(unit, 8), word(unit, 16)) }

/// Whether `page` holds `unit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == among(page@, unit@)))]
pub(crate) fn is_in(page: &[[u8; 32]], unit: &[u8; 32]) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= page@.len(),
            forall|k: int| 0 <= k < at ==> (#[trigger] page@[k])@ != unit@,
        decreases page@.len() - at,
    ))]
    while at < page.len() {
        if digest_is(&page[at], unit) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(page@[at as int]@ == unit@); }
            return true;
        }
        at += 1;
    }
    false
}

/// Puts `more` behind `all`.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(all)@ == old(all)@ + more@))]
pub(crate) fn gather(all: &mut Vec<[u8; 32]>, more: &[[u8; 32]]) {
    let mut at: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(old(all)@ + more@.take(0) =~= old(all)@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= more@.len(), all@ == old(all)@ + more@.take(at as int),
        decreases more@.len() - at,
    ))]
    while at < more.len() {
        all.push(more[at]);
        at += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(all@ =~= old(all)@ + more@.take(at as int)); }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(more@.take(at as int) =~= more@); }
}

/// What one run says of a unit.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Said {
    /// Its filter does not admit the unit.
    NotAdmitted,
    /// Its page was read, and holds the unit or not.
    Read(bool),
    /// Its page could not be read.
    Unread,
}

/// What all runs together say of a unit.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Answer { Closed, Open, NotKnown }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Closed <==> exists|i: int| 0 <= i < said@.len() && #[trigger] said@[i] == Said::Read(true),
        out is Open <==> forall|i: int| 0 <= i < said@.len() ==>
            (#[trigger] said@[i]) == Said::NotAdmitted || said@[i] == Said::Read(false),
))]
pub(crate) fn answer(said: &[Said]) -> Answer {
    let mut out = Answer::Open;
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= said@.len(),
            !(out is Closed),
            forall|i: int| 0 <= i < at ==> (#[trigger] said@[i]) != Said::Read(true),
            out is Open <==> forall|i: int| 0 <= i < at ==>
                (#[trigger] said@[i]) == Said::NotAdmitted || said@[i] == Said::Read(false),
        decreases said@.len() - at,
    ))]
    while at < said.len() {
        match said[at] {
            Said::Read(true) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(said@[at as int] == Said::Read(true)); }
                return Answer::Closed;
            }
            Said::Unread => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(said@[at as int] == Said::Unread); }
                out = Answer::NotKnown;
            }
            Said::Read(false) | Said::NotAdmitted => {}
        }
        at += 1;
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn unit(number: u64) -> [u8; 32] {
        let word = |at: u64| number.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ at;
        let mut unit = [0; 32];
        for (at, bytes) in (0..).zip(unit.chunks_exact_mut(8)) { bytes.copy_from_slice(&word(at).to_le_bytes()); }
        unit
    }

    #[test]
    fn page_sizes_include_duplicates_and_empty_pages_in_the_stable_partition() {
        let in_page = |page: u8, value: u8| {
            let mut digest = [0; 32];
            digest[0] = page;
            digest[31] = value;
            digest
        };
        let (a, b, c) = (in_page(0, 1), in_page(3, 2), in_page(0, 3));
        let units = [a, b, c, a];
        assert_eq!(page_sizes(&units, 4), [3, 0, 0, 1]);
        assert_eq!(dealt(&units, 4), [vec![a, c, a], vec![], vec![], vec![b]]);
        assert_eq!(page_sizes(&units, 1), [4]);
        assert_eq!(dealt(&units, 1), [units.to_vec()]);
        assert_eq!(dealt(&[], pages_for(0)), [Vec::<[u8; 32]>::new()]);
        let full = vec![a; UNITS_PER_PAGE as usize - 1];
        assert_eq!(dealt(&full, pages_for(full.len() as u64)), [full]);
        assert_eq!(page_sizes(&[], 3), [0, 0, 0]);
    }

    /// Unrun.
    #[test]
    fn each_unit_is_admitted_and_lies_in_its_page_and_no_other_unit_does() {
        let units: Vec<_> = (1..=3_000).map(unit).collect();
        let pages = pages_for(units.len() as u64);
        assert_eq!(pages, 3);
        let (dealt, marks) = (dealt(&units, pages), filter_of(&units));
        assert_eq!(dealt.iter().map(Vec::len).sum::<usize>(), units.len());
        for unit in &units { assert!(asks_for(&marks, unit) && is_in(&dealt[page_with(unit, pages) as usize], unit)); }
        for other in (3_001..=4_000).map(unit) { assert!(!is_in(&dealt[page_with(&other, pages) as usize], &other)); }
        assert_eq!((pages_for(0), pages_for(u64::MAX)), (1, 4_096));
    }

    /// Unrun.
    #[test]
    fn an_unread_page_is_no_answer_unless_another_page_holds_the_unit() {
        assert_eq!(answer(&[]), Answer::Open);
        assert_eq!(answer(&[Said::NotAdmitted, Said::Read(false)]), Answer::Open);
        assert_eq!(answer(&[Said::Unread, Said::Read(false)]), Answer::NotKnown);
        assert_eq!(answer(&[Said::Unread, Said::Read(true)]), Answer::Closed);
    }
}
