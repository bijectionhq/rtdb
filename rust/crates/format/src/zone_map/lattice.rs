//! The labels of a page directory in their stored bytes.
//!
//! The first byte is the number of distinct tags, and they follow in byte order. Behind them each page has sixteen bytes
//! with a bit for each tag. A directory with more than 128 tags stores 129, and each page has a list of its own. The reader
//! refuses labels that contradict a page's summary, so a slot that is missing or stands at another page is found, except
//! where two tags have the same mark. A read passes over a page by its labels, so a wrong one hides rows.
//! `verification/verus/label_lattice` mounts this file.

#![allow(unexpected_cfgs)]

use std::sync::Arc;

use super::entry::{EMPTY, PageZoneMap};
use crate::label_slots::{Dictionary, Slots, Stems, WIDTH};
use rtdb_storage_encoding::tag_marks::{Tag, marks_of};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use {
    crate::label_slots::marks_in,
    rtdb_storage_encoding::{algebra::join::raised_by, tag_marks::{marks, unions}},
    rtdb_storage_encoding::field::{a_take_splits, bytes32, joined, numbers_have_one_form, one_more_entry},
    vstd::{bytes::*, prelude::*},
};

/// The first byte of labels that are listed at each page.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const LISTS: u8 = 129;

/// The flag of a page with a row whose label is not in the summary.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const UNLABELED: u8 = 0x02;

/// Directory-local tag identities are full salted digests of opaque label bytes.
/// A colon in an RTDB label has no special meaning.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum CompiledLabelLattice {
    Compact { stems: Arc<Dictionary>, pages: Vec<Slots> },
    Overflow(Vec<Stems>),
}

/// Why bytes are not the labels of a directory's pages.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Misread {
    Truncated,
    /// The length of a list of tags is no `usize`.
    Length,
    /// The tags are not distinct and in order.
    Order,
    /// A page has a slot that no tag has.
    Slot,
    /// The labels of a page are not those of its summary.
    Summary,
    /// The first byte is none that a writer puts.
    Width,
}

/// Why labels have no stored form.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unwritable {
    /// A list has more tags than its length can say.
    Long,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn views(tags: Seq<Tag>) -> Seq<Seq<u8>> { Seq::new(tags.len(), |i: int| tags[i]@) }

pub open spec fn bytes128(bits: u128) -> Seq<u8> {
    spec_u64_to_le_bytes(bits as u64) + spec_u64_to_le_bytes((bits >> 64u128) as u64)
}

pub open spec fn slot_entries(pages: Seq<Slots>) -> Seq<Seq<u8>> {
    Seq::new(pages.len(), |i: int| bytes128(pages[i].all()))
}

/// A list of tags behind its length.
pub open spec fn listed(stems: Stems) -> Seq<u8> { bytes32(stems.list().len() as u32) + joined(views(stems.list())) }

pub open spec fn list_entries(pages: Seq<Stems>) -> Seq<Seq<u8>> { Seq::new(pages.len(), |i: int| listed(pages[i])) }

/// Whether a page with this summary can have labels with these marks.
pub(super) open spec fn agreed(summary: PageZoneMap, marks: u64) -> bool {
    summary.flags & EMPTY != 0 || summary.flags & UNLABELED != 0 || (marks != 0 && marks == summary.label_bloom_or_bitset)
}

pub open spec fn marks_of_slots(stems: Dictionary, slots: Slots) -> u64 {
    marks_in(stems.list(), slots.all(), stems.list().len() as int)
}

pub open spec fn marks_of_list(stems: Stems) -> u64 { raised_by(unions(), 0u64, marks(stems.list())) }

/// The stored form.
pub(crate) open(super) spec fn laid(lattice: CompiledLabelLattice) -> Seq<u8> {
    match lattice {
        CompiledLabelLattice::Compact { stems, pages } =>
            seq![(*stems).list().len() as u8] + joined(views((*stems).list())) + joined(slot_entries(pages@)),
        CompiledLabelLattice::Overflow(pages) => seq![LISTS] + joined(list_entries(pages@)),
    }
}

/// Every list length can be written back in its original field.
pub(super) open spec fn encodable(lattice: CompiledLabelLattice) -> bool {
    match lattice {
        CompiledLabelLattice::Compact { stems, .. } => (*stems).list().len() <= WIDTH,
        CompiledLabelLattice::Overflow(pages) => forall|i: int| 0 <= i < pages@.len()
            ==> (#[trigger] pages@[i]).list().len() <= u32::MAX,
    }
}

/// Every page has labels, and they agree with its summary.
pub(super) open spec fn fits(lattice: CompiledLabelLattice, summaries: Seq<PageZoneMap>) -> bool {
    match lattice {
        CompiledLabelLattice::Compact { stems, pages } => (*stems).well() && pages@.len() == summaries.len()
            && forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).of(*stems)
                && agreed(summaries[i], marks_of_slots(*stems, pages@[i])),
        CompiledLabelLattice::Overflow(pages) => pages@.len() == summaries.len()
            && forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).well()
                && agreed(summaries[i], marks_of_list(pages@[i])),
    }
}

}

/// Takes the next `count` tags. They must be distinct and in order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(stems) ==> stems.well() && stems.list().len() == count
        && (*old(input))@ == joined(views(stems.list())) + (*final(input))@,
))]
fn read_tags(input: &mut &[u8], count: usize) -> Result<Stems, Misread> {
    let length = match count.checked_mul(32) { Some(length) => length, None => return Err(Misread::Length) };
    let mut part = match field::take(input, length) { Some(part) => part, None => return Err(Misread::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = part@; }
    #[cfg(verus_keep_ghost)]
    proof! { a_take_splits((*old(input))@, length as int); }
    let mut tags: Vec<Tag> = Vec::with_capacity(count);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(views(tags@) =~= Seq::<Seq<u8>>::empty());
        assert(joined(views(tags@)) + part@ =~= whole);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            tags@.len() <= count, part@.len() == 32 * (count - tags@.len()), whole == joined(views(tags@)) + part@,
        decreases count - tags@.len(),
    ))]
    while tags.len() < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost held = tags@;
            let ghost before = part@;
        }
        let tag = match field::array::<32>(&mut part) { Some(tag) => tag, None => return Err(Misread::Truncated) };
        tags.push(tag);
        #[cfg(verus_keep_ghost)]
        proof! {
            a_take_splits(before, 32);
            assert(views(tags@) =~= views(held).push(tag@));
            one_more_entry(views(held), tag@);
            assert(joined(views(held)) + (tag@ + part@) =~= joined(views(held)) + tag@ + part@);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(joined(views(tags@)) + part@ =~= joined(views(tags@))); }
    match Stems::admit(tags) { Some(stems) => Ok(stems), None => Err(Misread::Order) }
}

/// Takes the slots of the next page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stems.well(),
    ensures out matches Ok(slots) ==> slots.of(*stems) && (*old(input))@ == bytes128(slots.all()) + (*final(input))@,
))]
fn read_slots(input: &mut &[u8], stems: &Dictionary) -> Result<Slots, Misread> {
    let low = match field::u64_le(input) { Some(low) => low, None => return Err(Misread::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost middle = (*input)@; }
    let high = match field::u64_le(input) { Some(high) => high, None => return Err(Misread::Truncated) };
    let bits = (low as u128) | ((high as u128) << 64u128);
    #[cfg(verus_keep_ghost)]
    proof! {
        a_take_splits((*old(input))@, 8);
        a_take_splits(middle, 8);
        lemma_auto_spec_u64_to_from_le_bytes();
        assert(bits as u64 == low && (bits >> 64u128) as u64 == high) by (bit_vector)
            requires bits == (low as u128) | ((high as u128) << 64u128);
        assert(spec_u64_to_le_bytes(low) == (*old(input))@.take(8));
        assert(spec_u64_to_le_bytes(high) == middle.take(8));
        assert((*old(input))@ =~= bytes128(bits) + (*input)@);
    }
    match stems.admit(bits) { Some(slots) => Ok(slots), None => Err(Misread::Slot) }
}

/// Takes the list of the next page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(stems) ==> stems.well() && stems.list().len() <= u32::MAX
        && (*old(input))@ == listed(stems) + (*final(input))@,
))]
fn read_list(input: &mut &[u8]) -> Result<Stems, Misread> {
    let count = match field::u32_le(input) { Some(count) => count, None => return Err(Misread::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost middle = (*input)@; }
    let stems = match read_tags(input, count as usize) { Ok(stems) => stems, Err(why) => return Err(why) };
    #[cfg(verus_keep_ghost)]
    proof! {
        a_take_splits((*old(input))@, 4);
        numbers_have_one_form();
        assert(bytes32(count) == (*old(input))@.take(4));
        assert((*old(input))@ =~= listed(stems) + (*input)@);
    }
    Ok(stems)
}

/// Whether a page with this summary can have labels with these marks. Two tags can have the same mark, so this is no proof
/// that the labels are complete.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == agreed(*summary, marks)))]
fn agrees(summary: &PageZoneMap, marks: u64) -> bool {
    summary.flags & EMPTY != 0 || summary.flags & UNLABELED != 0 || (marks != 0 && marks == summary.label_bloom_or_bitset)
}

/// Takes the labels of the pages with these summaries. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(lattice) ==> fits(lattice, summaries@) && encodable(lattice)
        && (*old(rest))@ == laid(lattice) + (*final(rest))@,
    out is Err ==> *final(rest) == *old(rest),
))]
pub(super) fn read_lattice<'a>(rest: &mut &'a [u8], summaries: &[PageZoneMap]) -> Result<CompiledLabelLattice, Misread> {
    let mut input: &'a [u8] = *rest;
    let width = match field::array::<1>(&mut input) { Some(width) => width[0], None => return Err(Misread::Truncated) };
    #[cfg(verus_keep_ghost)]
    proof! {
        a_take_splits((*old(rest))@, 1);
        assert((*old(rest))@ =~= seq![width] + input@);
    }
    let lattice = if width as usize <= WIDTH {
        let stems = match read_tags(&mut input, width as usize) { Ok(stems) => stems, Err(why) => return Err(why) };
        let stems = match Dictionary::new(stems) { Some(stems) => stems, None => return Err(Misread::Width) };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost head = seq![width] + joined(views(stems.list())); }
        let mut pages: Vec<Slots> = Vec::with_capacity(summaries.len());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(slot_entries(pages@) =~= Seq::<Seq<u8>>::empty());
            assert((*old(rest))@ =~= head + joined(slot_entries(pages@)) + input@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *rest == *old(rest), stems.well(), pages@.len() <= summaries@.len(),
                (*old(rest))@ == head + joined(slot_entries(pages@)) + input@,
                forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).of(stems)
                    && agreed(summaries@[i], marks_of_slots(stems, pages@[i])),
            decreases summaries@.len() - pages@.len(),
        ))]
        while pages.len() < summaries.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = pages@; }
            let slots = match read_slots(&mut input, &stems) { Ok(slots) => slots, Err(why) => return Err(why) };
            if !agrees(&summaries[pages.len()], stems.marks(slots)) { return Err(Misread::Summary); }
            pages.push(slots);
            #[cfg(verus_keep_ghost)]
            proof! {
                let next = bytes128(slots.all());
                assert(slot_entries(pages@) =~= slot_entries(held).push(next));
                one_more_entry(slot_entries(held), next);
                assert(head + joined(slot_entries(held)) + (next + input@)
                    =~= head + (joined(slot_entries(held)) + next) + input@);
            }
        }
        CompiledLabelLattice::Compact { stems: Arc::new(stems), pages }
    } else if width == LISTS {
        let mut pages: Vec<Stems> = Vec::with_capacity(summaries.len());
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(list_entries(pages@) =~= Seq::<Seq<u8>>::empty());
            assert((*old(rest))@ =~= seq![LISTS] + joined(list_entries(pages@)) + input@);
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                *rest == *old(rest), pages@.len() <= summaries@.len(),
                (*old(rest))@ == seq![LISTS] + joined(list_entries(pages@)) + input@,
                forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).list().len() <= u32::MAX,
                forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).well()
                    && agreed(summaries@[i], marks_of_list(pages@[i])),
            decreases summaries@.len() - pages@.len(),
        ))]
        while pages.len() < summaries.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = pages@; }
            let labels = match read_list(&mut input) { Ok(labels) => labels, Err(why) => return Err(why) };
            if !agrees(&summaries[pages.len()], marks_of(labels.as_slice())) { return Err(Misread::Summary); }
            pages.push(labels);
            #[cfg(verus_keep_ghost)]
            proof! {
                let next = listed(labels);
                assert(list_entries(pages@) =~= list_entries(held).push(next));
                one_more_entry(list_entries(held), next);
                assert(seq![LISTS] + joined(list_entries(held)) + (next + input@)
                    =~= seq![LISTS] + (joined(list_entries(held)) + next) + input@);
            }
        }
        CompiledLabelLattice::Overflow(pages)
    } else {
        return Err(Misread::Width);
    };
    *rest = input;
    Ok(lattice)
}

/// Writes the tags one behind the other.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + joined(views(tags@))))]
fn write_tags(out: &mut Vec<u8>, tags: &[Tag]) {
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(views(tags@.take(0)) =~= Seq::<Seq<u8>>::empty());
        assert(out@ =~= old(out)@ + joined(views(tags@.take(0))));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= tags@.len(), out@ == old(out)@ + joined(views(tags@.take(at as int))),
        decreases tags@.len() - at,
    ))]
    while at < tags.len() {
        field::put(out, &tags[at]);
        #[cfg(verus_keep_ghost)]
        proof! {
            let held = views(tags@.take(at as int));
            assert(views(tags@.take(at + 1)) =~= held.push(tags@[at as int]@));
            one_more_entry(held, tags@[at as int]@);
            assert(out@ =~= old(out)@ + (joined(held) + tags@[at as int]@));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(tags@.take(at as int) =~= tags@); }
}

/// Writes the stored form of `lattice` behind what `out` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    encodable(*lattice) ==> out is Ok,
    out is Ok ==> final(bytes)@ == old(bytes)@ + laid(*lattice),
))]
pub(super) fn write_lattice(lattice: &CompiledLabelLattice, bytes: &mut Vec<u8>) -> Result<(), Unwritable> {
    let mut at = 0usize;
    match lattice {
        CompiledLabelLattice::Compact { stems, pages } => {
            let tags = stems.as_slice();
            if tags.len() > WIDTH { return Err(Unwritable::Long); }
            bytes.push(tags.len() as u8);
            write_tags(bytes, tags);
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost head = seq![tags@.len() as u8] + joined(views(tags@)); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(slot_entries(pages@.take(0)) =~= Seq::<Seq<u8>>::empty());
                assert(bytes@ =~= old(bytes)@ + (head + joined(slot_entries(pages@.take(0)))));
            }
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at <= pages@.len(),
                    bytes@ == old(bytes)@ + (head + joined(slot_entries(pages@.take(at as int)))),
                decreases pages@.len() - at,
            ))]
            while at < pages.len() {
                let bits = pages[at].bits();
                field::put_u64(bytes, bits as u64);
                field::put_u64(bytes, (bits >> 64u128) as u64);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let held = slot_entries(pages@.take(at as int));
                    assert(slot_entries(pages@.take(at + 1)) =~= held.push(bytes128(bits)));
                    one_more_entry(held, bytes128(bits));
                    assert(bytes@ =~= old(bytes)@ + (head + (joined(held) + bytes128(bits))));
                }
                at += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(pages@.take(at as int) =~= pages@); }
        }
        CompiledLabelLattice::Overflow(pages) => {
            bytes.push(LISTS);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(list_entries(pages@.take(0)) =~= Seq::<Seq<u8>>::empty());
                assert(bytes@ =~= old(bytes)@ + (seq![LISTS] + joined(list_entries(pages@.take(0)))));
            }
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at <= pages@.len(),
                    encodable(*lattice) ==> forall|i: int| 0 <= i < pages@.len()
                        ==> (#[trigger] pages@[i]).list().len() <= u32::MAX,
                    bytes@ == old(bytes)@ + (seq![LISTS] + joined(list_entries(pages@.take(at as int)))),
                decreases pages@.len() - at,
            ))]
            while at < pages.len() {
                let tags = pages[at].as_slice();
                if tags.len() > u32::MAX as usize { return Err(Unwritable::Long); }
                field::put_u32(bytes, tags.len() as u32);
                write_tags(bytes, tags);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let held = list_entries(pages@.take(at as int));
                    let next = listed(pages@[at as int]);
                    assert(list_entries(pages@.take(at + 1)) =~= held.push(next));
                    one_more_entry(held, next);
                    assert(bytes@ =~= old(bytes)@ + (seq![LISTS] + (joined(held) + next)));
                }
                at += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(pages@.take(at as int) =~= pages@); }
        }
    }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unwritable {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out@ == "A list of labels is longer than its stored length can say"@,
    ))]
    pub(super) fn write_reason(self) -> &'static str {
        match self { Self::Long => "A list of labels is longer than its stored length can say" }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Misread {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self is Truncated ==> out@ == "Truncated label lattice"@,
        self is Length ==> out@ == "Label lattice length overflow"@,
        self is Order ==> out@ == "Noncanonical label lattice"@,
        self is Slot ==> out@ == "Unknown label slot"@,
        self is Summary ==> out@ == "Label lattice disagrees with page summary"@,
        self is Width ==> out@ == "Invalid label lattice width"@,
    ))]
    pub(super) fn read_reason(self) -> &'static str {
        match self {
            Self::Truncated => "Truncated label lattice",
            Self::Length => "Label lattice length overflow",
            Self::Order => "Noncanonical label lattice",
            Self::Slot => "Unknown label slot",
            Self::Summary => "Label lattice disagrees with page summary",
            Self::Width => "Invalid label lattice width",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn page(labels: u64, flags: u8) -> PageZoneMap {
        PageZoneMap {
            label_bloom_or_bitset: labels, erasure_unit_bloom: 0, all_erased_before_epoch: None, min_valid_from: 0,
            max_valid_to: 1, flags, single_unit_salted_tag: None,
        }
    }

    fn read(bytes: &[u8], pages: &[PageZoneMap]) -> Result<(CompiledLabelLattice, usize), Misread> {
        let mut rest = bytes;
        let read = read_lattice(&mut rest, pages);
        if read.is_err() { assert_eq!(rest, bytes); }
        read.map(|lattice| (lattice, rest.len()))
    }

    #[test]
    fn each_refusal_has_its_cause() {
        // Two tags whose marks are the bits 1 and 2, and one page that has the second.
        let bytes = |slots: u8, second: u8| [&[2][..], &[1; 32], &[second; 32], &[slots], &[0; 15], &[9]].concat();
        let labelled = [page(0b100, 0)];
        let (lattice, left) = read(&bytes(0b10, 2), &labelled).unwrap();
        assert!(matches!(&lattice, CompiledLabelLattice::Compact { pages, .. } if pages[0].bits() == 0b10));
        assert_eq!(left, 1);
        assert_eq!(read(&bytes(0b01, 2), &labelled).unwrap_err(), Misread::Summary);
        assert_eq!(read(&bytes(0, 2), &labelled).unwrap_err(), Misread::Summary);
        assert!(read(&bytes(0b01, 2), &[page(0b100, UNLABELED)]).is_ok());
        assert_eq!(read(&bytes(0b100, 2), &labelled).unwrap_err(), Misread::Slot);
        assert_eq!(read(&bytes(0b10, 1), &labelled).unwrap_err(), Misread::Order);
        assert_eq!(read(&bytes(0b10, 2)[..80], &labelled).unwrap_err(), Misread::Truncated);
        assert_eq!(read(&[130], &labelled).unwrap_err(), Misread::Width);
        let mut again = Vec::new();
        write_lattice(&lattice, &mut again).unwrap();
        assert_eq!(again, bytes(0b10, 2)[..81]);
        let list = [&[LISTS, 1, 0, 0, 0][..], &[2; 32]].concat();
        let (lattice, left) = read(&list, &labelled).unwrap();
        assert!(matches!(lattice, CompiledLabelLattice::Overflow(_)) && left == 0);
        let mut again = Vec::new();
        write_lattice(&lattice, &mut again).unwrap();
        assert_eq!(again, list);

        let mut stored = vec![WIDTH as u8];
        for tag in 0..WIDTH as u8 { stored.extend_from_slice(&[tag; 32]); }
        stored.extend_from_slice(&(1u128 << 127).to_le_bytes());
        stored.extend_from_slice(&[1, 2]);
        let (lattice, left) = read(&stored, &[page(0, UNLABELED)]).unwrap();
        assert_eq!(left, 2);
        let mut prefixed = vec![42];
        write_lattice(&lattice, &mut prefixed).unwrap();
        assert_eq!(prefixed[0], 42);
        assert_eq!(&prefixed[1..], &stored[..stored.len() - left]);
    }
}
