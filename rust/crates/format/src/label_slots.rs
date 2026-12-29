//! The labels of a page directory, and the slots that name them.
//!
//! A directory with few labels keeps each label's salted tag once, in byte order, and a page keeps one bit for each. A bit
//! means nothing without the tags it counts into. So a [`Dictionary`] gives out every [`Slots`], none of them has a bit
//! beyond its tags, and a bit is set exactly where the page has the tag. Two sets of slots that do not meet have no label
//! in common, and that lets a read pass over a page.
//!
//! `verification/verus/label_slots` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_storage_encoding::algebra::cut;
use rtdb_value::lex_native::compare;
#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::algebra::join::join, rtdb_scalar::lex::{before, order, transitive}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::tag_marks::{Tag, joined, tag_mark};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::tag_marks::{mark, unions};

/// The most tags that a slot can name.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const WIDTH: usize = 128;

/// Up to this many tags are put in one at a time. More are halved and merged.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const FEW: usize = 16;

/// Distinct tags in byte order.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stems { held: Vec<Tag> }

/// At most [`WIDTH`] tags, each named by its place.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Dictionary { stems: Stems }

/// Some tags of one [`Dictionary`], a bit for each.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Slots { bits: u128 }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ascends(stems: Seq<Tag>) -> bool {
    forall|i: int, j: int| 0 <= i < j < stems.len() ==> before(#[trigger] stems[i]@, #[trigger] stems[j]@)
}

pub open spec fn holds(stems: Seq<Tag>, tag: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < stems.len() && (#[trigger] stems[i])@ == tag
}

pub open spec fn slot(bits: u128, at: int) -> bool { bits & (1u128 << (at as u128)) != 0 }

/// No bit at `width` or after it is set.
pub open spec fn within(bits: u128, width: int) -> bool { width == 128 || bits >> (width as u128) == 0 }

/// The marks of the first `count` tags whose slot is set.
#[verifier::opaque]
pub open spec fn marks_in(stems: Seq<Tag>, bits: u128, count: int) -> u64
    decreases count,
{
    if count <= 0 {
        0
    } else if slot(bits, count - 1) {
        join(unions(), marks_in(stems, bits, count - 1), mark(stems[count - 1]@[0]))
    } else {
        marks_in(stems, bits, count - 1)
    }
}

proof fn one_more_tag(tags: Seq<Tag>, at: int, other: Seq<u8>)
    requires 0 <= at < tags.len(),
    ensures holds(tags.take(at + 1), other) == (holds(tags.take(at), other) || other == tags[at]@),
{
    let (seen, now) = (tags.take(at), tags.take(at + 1));
    if holds(seen, other) {
        let i = choose|i: int| 0 <= i < seen.len() && (#[trigger] seen[i])@ == other;
        assert(now[i]@ == other);
    }
    if holds(now, other) {
        let i = choose|i: int| 0 <= i < now.len() && (#[trigger] now[i])@ == other;
        if i < at { assert(seen[i]@ == other); }
    }
    if other == tags[at]@ { assert(now[at]@ == other); }
}

proof fn in_either_half(tags: Seq<Tag>, half: int, other: Seq<u8>)
    requires 0 <= half <= tags.len(),
    ensures holds(tags, other) == (holds(tags.take(half), other) || holds(tags.skip(half), other)),
{
    let (low, high) = (tags.take(half), tags.skip(half));
    if holds(tags, other) {
        let i = choose|i: int| 0 <= i < tags.len() && (#[trigger] tags[i])@ == other;
        if i < half { assert(low[i]@ == other); } else { assert(high[i - half]@ == other); }
    }
    if holds(low, other) {
        let i = choose|i: int| 0 <= i < low.len() && (#[trigger] low[i])@ == other;
        assert(tags[i]@ == other);
    }
    if holds(high, other) {
        let i = choose|i: int| 0 <= i < high.len() && (#[trigger] high[i])@ == other;
        assert(tags[i + half]@ == other);
    }
}

proof fn pushed(tags: Seq<Tag>, tag: Tag)
    ensures forall|other: Seq<u8>| #[trigger] holds(tags.push(tag), other) == (holds(tags, other) || other == tag@),
{
    let all = tags.push(tag);
    assert forall|other: Seq<u8>| #[trigger] holds(all, other) == (holds(tags, other) || other == tag@) by {
        one_more_tag(all, tags.len() as int, other);
        assert(all.take(tags.len() as int) =~= tags);
        assert(all.take((tags.len() + 1) as int) =~= all);
    }
}

/// `tag` comes before each of `rest` from `from` on.
spec fn leads(tag: Tag, rest: Seq<Tag>, from: int) -> bool {
    forall|k: int| from <= k < rest.len() ==> before(tag@, #[trigger] rest[k]@)
}

/// Each of `merged` comes before what is left of `rest`.
spec fn all_lead(merged: Seq<Tag>, rest: Seq<Tag>, from: int) -> bool {
    forall|m: int, k: int| 0 <= m < merged.len() && from <= k < rest.len() ==> before(#[trigger] merged[m]@, #[trigger] rest[k]@)
}

/// A tag that comes before one of an ascending list comes before those after it.
proof fn leads_the_rest(tag: Tag, rest: Seq<Tag>, from: int)
    requires ascends(rest), 0 <= from, from < rest.len() ==> before(tag@, rest[from]@),
    ensures leads(tag, rest, from),
{
    assert forall|k: int| from <= k < rest.len() implies before(tag@, #[trigger] rest[k]@) by {
        if k > from { transitive(tag@, rest[from]@, rest[k]@); }
    }
}

/// A tag stands at one place only.
pub proof fn one_place(stems: Seq<Tag>, i: int, j: int)
    requires ascends(stems), 0 <= i < stems.len(), 0 <= j < stems.len(), stems[i]@ == stems[j]@,
    ensures i == j,
{
    order(stems[i]@, stems[j]@);
    if i < j { assert(before(stems[i]@, stems[j]@)); }
    if j < i { assert(before(stems[j]@, stems[i]@)); }
}

pub proof fn nothing_beyond(bits: u128, width: int, at: int)
    requires within(bits, width), 0 <= width <= at < 128,
    ensures !slot(bits, at),
{
    let (w, a) = (width as u128, at as u128);
    assert(bits >> w == 0u128 && w <= a && a < 128u128 ==> bits & (1u128 << a) == 0u128) by (bit_vector);
}

proof fn a_slot_is_set(bits: u128, at: u128, width: int)
    requires at < width <= 128, within(bits, width),
    ensures
        within(bits | (1u128 << at), width),
        forall|i: int| 0 <= i < 128 ==> #[trigger] slot(bits | (1u128 << at), i) == (slot(bits, i) || i == at),
{
    if width < 128 {
        let w = width as u128;
        assert(at < w && w < 128u128 && bits >> w == 0u128 ==> (bits | (1u128 << at)) >> w == 0u128) by (bit_vector);
    }
    assert forall|i: int| 0 <= i < 128 implies #[trigger] slot(bits | (1u128 << at), i) == (slot(bits, i) || i == at) by {
        let k = i as u128;
        assert(k < 128u128 && at < 128u128 ==>
            (((bits | (1u128 << at)) & (1u128 << k) != 0u128) <==> (bits & (1u128 << k) != 0u128 || k == at))) by (bit_vector);
    }
}

proof fn no_slot_is_set(width: int)
    requires 0 <= width <= 128,
    ensures within(0u128, width), forall|i: int| 0 <= i < 128 ==> !#[trigger] slot(0u128, i),
{
    let w = width as u128;
    assert(w < 128u128 ==> 0u128 >> w == 0u128) by (bit_vector);
    assert forall|i: int| 0 <= i < 128 implies !#[trigger] slot(0u128, i) by {
        let k = i as u128;
        assert(0u128 & (1u128 << k) == 0u128) by (bit_vector);
    }
}

pub proof fn slots_that_miss(left: u128, right: u128, at: int)
    requires left & right == 0, 0 <= at < 128,
    ensures !(slot(left, at) && slot(right, at)),
{
    let k = at as u128;
    assert(k < 128u128 && left & right == 0u128 ==>
        !(left & (1u128 << k) != 0u128 && right & (1u128 << k) != 0u128)) by (bit_vector);
}

impl Stems {
    pub closed spec fn list(&self) -> Seq<Tag> { self.held@ }

    pub open spec fn well(&self) -> bool { ascends(self.list()) }
}

impl Dictionary {
    pub closed spec fn list(&self) -> Seq<Tag> { self.stems.list() }

    pub open spec fn well(&self) -> bool { ascends(self.list()) && self.list().len() <= 128 }
}

impl Slots {
    pub closed spec fn all(self) -> u128 { self.bits }

    /// Every bit names a tag of `dictionary`.
    pub open spec fn of(self, dictionary: Dictionary) -> bool { within(self.all(), dictionary.list().len() as int) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Stems {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.list() == Seq::<Tag>::empty()))]
    pub fn new() -> Self { Self { held: Vec::new() } }

    /// `listed`, if its tags are distinct and in byte order.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> ascends(listed@),
        out matches Some(stems) ==> stems.well() && stems.list() == listed@,
    ))]
    pub fn admit(listed: Vec<Tag>) -> Option<Self> {
        let mut at = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= at, at <= listed@.len() || at == 1,
                forall|i: int, j: int| 0 <= i < j < at && j < listed@.len()
                    ==> before(#[trigger] listed@[i]@, #[trigger] listed@[j]@),
            decreases listed@.len() - at,
        ))]
        while at < listed.len() {
            let (last, next) = (listed[at - 1], listed[at]);
            if !matches!(compare(last.as_slice(), next.as_slice()), Ordering::Less) { return None; }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 <= i < at implies before(#[trigger] listed@[i]@, listed@[at as int]@) by {
                    if i < at - 1 { transitive(listed@[i]@, listed@[at - 1]@, listed@[at as int]@); }
                }
            }
            at += 1;
        }
        Some(Self { held: listed })
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.list()))]
    pub fn as_slice(&self) -> &[Tag] { self.held.as_slice() }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.list().len()))]
    pub fn len(&self) -> usize { self.held.len() }

    /// How many tags come before `tag`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out <= self.list().len(),
            forall|i: int| 0 <= i < out ==> before(#[trigger] self.list()[i]@, tag@),
            forall|i: int| out <= i < self.list().len() ==> !before(#[trigger] self.list()[i]@, tag@),
    ))]
    fn place(&self, tag: &Tag) -> usize {
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == before(stem@, tag@)))]
            |stem: &Tag| -> bool { matches!(compare(stem.as_slice(), tag.as_slice()), Ordering::Less) }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            let passes = |stem: Tag| before(stem@, tag@);
            assert forall|i: int, j: int| 0 <= i < j < self.held@.len() && passes(#[trigger] self.held@[j])
                implies passes(#[trigger] self.held@[i]) by {
                transitive(self.held@[i]@, self.held@[j]@, tag@);
            }
            assert(cut::descends(self.held@, passes, 0, self.held@.len() as int));
        }
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(|stem: Tag| before(stem@, tag@)) }
        let at = cut::partition_point(self.held.as_slice(), test);
        at
    }

    /// Where `tag` stands.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures match out {
            Some(at) => at < self.list().len() && self.list()[at as int]@ == tag@,
            None => !holds(self.list(), tag@),
        },
    ))]
    pub fn find(&self, tag: &Tag) -> Option<usize> {
        let at = self.place(tag);
        if at < self.held.len() {
            let found = self.held[at];
            if matches!(compare(found.as_slice(), tag.as_slice()), Ordering::Equal) { return Some(at); }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            if holds(self.held@, tag@) {
                let i = choose|i: int| 0 <= i < self.held@.len() && (#[trigger] self.held@[i])@ == tag@;
                order(tag@, tag@);
                if at < i { assert(before(self.held@[at as int]@, self.held@[i]@)); }
            }
        }
        None
    }

    /// Adds `tag` where it is missing. Tags that come in byte order are each put at the end.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).well(),
        ensures
            final(self).well(),
            forall|other: Seq<u8>| #[trigger] holds(final(self).list(), other) == (holds(old(self).list(), other) || other == tag@),
    ))]
    pub fn insert(&mut self, tag: Tag) {
        let at = self.place(&tag);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost old_held = self.held@; }
        if at < self.held.len() {
            let found = self.held[at];
            if matches!(compare(found.as_slice(), tag.as_slice()), Ordering::Equal) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(old_held[at as int]@ == tag@); }
                return;
            }
        }
        self.held.insert(at, tag);
        #[cfg(verus_keep_ghost)]
        proof! {
            let held = self.held@;
            assert(held =~= old_held.insert(at as int, tag));
            assert forall|k: int| at <= k < old_held.len() implies before(tag@, #[trigger] old_held[k]@) by {
                if k > at { assert(before(old_held[at as int]@, old_held[k]@)); }
                order(old_held[at as int]@, tag@);
                if k > at { transitive(tag@, old_held[at as int]@, old_held[k]@); }
            }
            assert forall|i: int, j: int| 0 <= i < j < held.len() implies before(#[trigger] held[i]@, #[trigger] held[j]@) by {
                if i < at { assert(held[i] == old_held[i]); }
                if j < at { assert(held[j] == old_held[j]); }
                if i > at { assert(held[i] == old_held[i - 1]); }
                if j > at { assert(held[j] == old_held[j - 1]); }
            }
            assert forall|other: Seq<u8>| #[trigger] holds(held, other) == (holds(old_held, other) || other == tag@) by {
                if holds(held, other) {
                    let i = choose|i: int| 0 <= i < held.len() && (#[trigger] held[i])@ == other;
                    if i < at { assert(old_held[i]@ == other); }
                    if i > at { assert(old_held[i - 1]@ == other); }
                }
                if holds(old_held, other) {
                    let i = choose|i: int| 0 <= i < old_held.len() && (#[trigger] old_held[i])@ == other;
                    if i < at { assert(held[i]@ == other); } else { assert(held[i + 1]@ == other); }
                }
                if other == tag@ { assert(held[at as int]@ == other); }
            }
        }
    }

    /// The tags of both sides.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), other.well(),
        ensures
            out.well(),
            forall|tag: Seq<u8>| #[trigger] holds(out.list(), tag) == (holds(self.list(), tag) || holds(other.list(), tag)),
    ))]
    fn merged(&self, other: &Stems) -> Self {
        let (left, right) = (self.held.as_slice(), other.held.as_slice());
        let mut held: Vec<Tag> = Vec::new();
        let mut l = 0;
        let mut r = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                l <= left@.len(), r <= right@.len(), ascends(left@), ascends(right@), ascends(held@),
                all_lead(held@, left@, l as int), all_lead(held@, right@, r as int),
                forall|tag: Seq<u8>| #[trigger] holds(held@, tag)
                    == (holds(left@.take(l as int), tag) || holds(right@.take(r as int), tag)),
            decreases left@.len() - l + right@.len() - r,
        ))]
        while l < left.len() || r < right.len() {
            let side = if r == right.len() {
                Ordering::Less
            } else if l == left.len() {
                Ordering::Greater
            } else {
                compare(left[l].as_slice(), right[r].as_slice())
            };
            let (from_left, from_right) = (!matches!(side, Ordering::Greater), !matches!(side, Ordering::Less));
            let next = if from_left { left[l] } else { right[r] };
            #[cfg(verus_keep_ghost)]
            proof! {
                let (l_next, r_next) = (l + if from_left { 1int } else { 0 }, r + if from_right { 1int } else { 0 });
                if from_left { assert(next@ == left@[l as int]@); }
                if from_right { assert(next@ == right@[r as int]@); }
                leads_the_rest(next, left@, l_next);
                leads_the_rest(next, right@, r_next);
                pushed(held@, next);
                assert forall|tag: Seq<u8>| #[trigger] holds(held@.push(next), tag)
                    == (holds(left@.take(l_next), tag) || holds(right@.take(r_next), tag)) by {
                    assert(holds(held@, tag) == (holds(left@.take(l as int), tag) || holds(right@.take(r as int), tag)));
                    if from_left { one_more_tag(left@, l as int, tag); }
                    if from_right { one_more_tag(right@, r as int, tag); }
                }
            }
            held.push(next);
            if from_left { l += 1; }
            if from_right { r += 1; }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(left@.take(l as int) =~= left@);
            assert(right@.take(r as int) =~= right@);
        }
        Self { held }
    }

    /// The distinct ones of `tags`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.well(),
            forall|other: Seq<u8>| #[trigger] holds(out.list(), other) == holds(tags@, other),
        decreases tags@.len(),
    ))]
    pub fn of(tags: &[Tag]) -> Self {
        if tags.len() > FEW {
            let half = tags.len() / 2;
            let (low, high) = tags.split_at(half);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(low@ =~= tags@.take(half as int));
                assert(high@ =~= tags@.skip(half as int));
                assert forall|other: Seq<u8>| #[trigger] holds(tags@, other) == (holds(low@, other) || holds(high@, other)) by {
                    in_either_half(tags@, half as int, other);
                }
            }
            return Self::of(low).merged(&Self::of(high));
        }
        let mut stems = Self::new();
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= tags@.len(), stems.well(),
                forall|other: Seq<u8>| #[trigger] holds(stems.list(), other) == holds(tags@.take(at as int), other),
            decreases tags@.len() - at,
        ))]
        while at < tags.len() {
            stems.insert(tags[at]);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: Seq<u8>| #[trigger] holds(stems.list(), other) == holds(tags@.take(at + 1), other) by {
                    one_more_tag(tags@, at as int, other);
                }
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(tags@.take(at as int) =~= tags@); }
        stems
    }

    /// The tags that are here and among `tags`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out.well(),
            forall|other: Seq<u8>| #[trigger] holds(out.list(), other) == (holds(self.list(), other) && holds(tags@, other)),
    ))]
    pub fn shared(&self, tags: &[Tag]) -> Self {
        let mut stems = Self::new();
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= tags@.len(), self.well(), stems.well(),
                forall|other: Seq<u8>| #[trigger] holds(stems.list(), other)
                    == (holds(self.list(), other) && holds(tags@.take(at as int), other)),
            decreases tags@.len() - at,
        ))]
        while at < tags.len() {
            let found = self.find(&tags[at]).is_some();
            #[cfg(verus_keep_ghost)]
            proof! { assert(found == holds(self.list(), tags@[at as int]@)); }
            if found { stems.insert(tags[at]); }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: Seq<u8>| #[trigger] holds(stems.list(), other)
                    == (holds(self.list(), other) && holds(tags@.take(at + 1), other)) by {
                    one_more_tag(tags@, at as int, other);
                }
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(tags@.take(at as int) =~= tags@); }
        stems
    }

    /// Whether both sides have a tag.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), other.well(),
        ensures out == exists|i: int| 0 <= i < self.list().len() && holds(other.list(), (#[trigger] self.list()[i])@),
    ))]
    pub fn meets(&self, other: &Stems) -> bool {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.held@.len(), other.well(),
                forall|i: int| 0 <= i < at ==> !holds(other.list(), (#[trigger] self.held@[i])@),
            decreases self.held@.len() - at,
        ))]
        while at < self.held.len() {
            if let Some(_place) = other.find(&self.held[at]) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(other.list()[_place as int]@ == self.held@[at as int]@);
                    assert(holds(other.list(), self.list()[at as int]@));
                }
                return true;
            }
            at += 1;
        }
        false
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Dictionary {
    /// `None` where there are more tags than slots.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires stems.well(),
        ensures
            out is Some <==> stems.list().len() <= 128,
            out matches Some(dictionary) ==> dictionary.well() && dictionary.list() == stems.list(),
    ))]
    pub fn new(stems: Stems) -> Option<Self> {
        if stems.len() <= WIDTH { Some(Self { stems }) } else { None }
    }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.list()))]
    pub fn as_slice(&self) -> &[Tag] { self.stems.as_slice() }

    /// The slots of the `labels` that are here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out.of(*self),
            forall|i: int| 0 <= i < self.list().len() ==>
                #[trigger] slot(out.all(), i) == holds(labels@, self.list()[i]@),
    ))]
    pub fn slots(&self, labels: &[Tag]) -> Slots {
        let mut bits = 0u128;
        let mut at = 0;
        #[cfg(verus_keep_ghost)]
        proof! { no_slot_is_set(self.list().len() as int); }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                self.well(), at <= labels@.len(), within(bits, self.list().len() as int),
                forall|i: int| 0 <= i < self.list().len() ==>
                    #[trigger] slot(bits, i) == holds(labels@.take(at as int), self.list()[i]@),
            decreases labels@.len() - at,
        ))]
        while at < labels.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost had = bits; }
            let place = self.stems.find(&labels[at]);
            if let Some(place) = place {
                #[cfg(verus_keep_ghost)]
                proof! { a_slot_is_set(bits, place as u128, self.list().len() as int); }
                bits |= 1u128 << (place as u128);
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let (seen, now) = (labels@.take(at as int), labels@.take(at + 1));
                let tag = labels@[at as int]@;
                assert forall|i: int| 0 <= i < self.list().len()
                    implies #[trigger] slot(bits, i) == holds(now, self.list()[i]@) by {
                    let stem = self.list()[i]@;
                    assert(slot(had, i) == holds(seen, stem));
                    if holds(seen, stem) {
                        let k = choose|k: int| 0 <= k < seen.len() && (#[trigger] seen[k])@ == stem;
                        assert(now[k]@ == stem);
                    }
                    if holds(now, stem) {
                        let k = choose|k: int| 0 <= k < now.len() && (#[trigger] now[k])@ == stem;
                        if k < at { assert(seen[k]@ == stem); }
                    }
                    if tag == stem { assert(now[at as int]@ == stem); assert(holds(self.list(), tag)); }
                    if let Some(place) = place {
                        if tag == stem { one_place(self.list(), place as int, i); }
                    }
                }
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(labels@.take(at as int) =~= labels@); }
        Slots { bits }
    }

    /// Stored slots, if each names a tag that is here.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures
            out is Some <==> within(bits, self.list().len() as int),
            out matches Some(slots) ==> slots.of(*self) && slots.all() == bits,
    ))]
    pub fn admit(&self, bits: u128) -> Option<Slots> {
        let width = self.stems.len();
        if width == WIDTH || bits >> (width as u128) == 0 { Some(Slots { bits }) } else { None }
    }

    /// The marks of the tags in `slots`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(),
        ensures out == marks_in(self.list(), slots.all(), self.list().len() as int),
    ))]
    pub fn marks(&self, slots: Slots) -> u64 {
        let stems = self.stems.as_slice();
        let mut held = 0u64;
        let mut at = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(marks_in(stems@, slots.all(), 0) == 0) by { reveal(marks_in); } }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= stems@.len(), stems@ == self.list(), stems@.len() <= 128,
                held == marks_in(stems@, slots.all(), at as int),
            decreases stems@.len() - at,
        ))]
        while at < stems.len() {
            if slots.bits & (1u128 << (at as u128)) != 0 { held = joined(held, tag_mark(&stems[at])); }
            at += 1;
            #[cfg(verus_keep_ghost)]
            proof! { reveal(marks_in); }
        }
        held
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Slots {
    /// The slots as a page directory stores them.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.all()))]
    pub fn bits(self) -> u128 { self.bits }

    /// Whether a slot is on both sides. Both sides are from one dictionary.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.all() & other.all() != 0)))]
    pub fn meets(self, other: Slots) -> bool { self.bits & other.bits != 0 }
}

#[cfg(test)]
mod tests {
    use super::{Dictionary, Stems, WIDTH};

    fn tag(first: u8, last: u8) -> [u8; 32] {
        let mut tag = [0; 32];
        (tag[0], tag[31]) = (first, last);
        tag
    }

    fn stems(tags: &[[u8; 32]]) -> Stems {
        let mut stems = Stems::new();
        for tag in tags { stems.insert(*tag); }
        stems
    }

    #[test]
    fn stems_are_distinct_and_ordered_whatever_the_order_they_came_in() {
        let ordered = [tag(0, 1), tag(0, 2), tag(7, 0), tag(200, 0)];
        assert_eq!(stems(&[ordered[2], ordered[0], ordered[3], ordered[2], ordered[1]]).as_slice(), ordered);
        assert!(Stems::admit(ordered.to_vec()).is_some());
        assert!(Stems::admit(vec![ordered[0], ordered[0]]).is_none());
        assert!(Stems::admit(vec![ordered[1], ordered[0]]).is_none());
        assert!(Stems::admit(Vec::new()).is_some());
        assert_eq!(Stems::of(&[ordered[2], ordered[0], ordered[2]]).as_slice(), [ordered[0], ordered[2]]);
        let many: Vec<_> = (0..200u8).rev().map(|at| tag(at % 100, 0)).collect();
        assert_eq!(Stems::of(&many), stems(&many));
        assert_eq!(Stems::of(&many).len(), 100);
        assert_eq!(Stems::of(&ordered).shared(&[ordered[3], tag(9, 9), ordered[1], ordered[3]]).as_slice(), [ordered[1], ordered[3]]);
    }

    #[test]
    fn slots_name_only_tags_of_their_dictionary() {
        let few = Dictionary::new(stems(&[tag(1, 0), tag(2, 0), tag(3, 0)])).unwrap();
        let slots = few.slots(&[tag(3, 0), tag(9, 0), tag(1, 0)]);
        assert_eq!(slots.bits(), 0b101);
        assert_eq!(few.marks(slots), 1 << 1 | 1 << 3);
        assert!(slots.meets(few.slots(&[tag(1, 0)])) && !slots.meets(few.slots(&[tag(2, 0), tag(9, 0)])));
        assert!(few.admit(0b111).is_some() && few.admit(0b1000).is_none());
        let full: Vec<_> = (0..WIDTH as u8).map(|first| tag(first, 0)).collect();
        assert_eq!(Dictionary::new(stems(&full)).unwrap().admit(u128::MAX).unwrap().bits(), u128::MAX);
        assert!(Dictionary::new(stems(&[full, vec![tag(255, 0)]].concat())).is_none());
    }
}
