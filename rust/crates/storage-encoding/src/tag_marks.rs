//! The 64 marks that stand for the salted tags of a page or of a query.
//!
//! Each tag sets the mark that its first byte names, and marks are only added. A set of marks covers another that it
//! holds whole, and the union is the least set that covers two, so the order of the tags and their repeats do not
//! matter. Two sets that do not meet have no tag in common: a page is never skipped for a tag it holds. Sets that meet may
//! still have no tag in common.
//! `verification/verus/tag_marks` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use crate::algebra::join::{Join, covers, join, lawful, raised_by};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub type Tag = [u8; 32];

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn mark(first: u8) -> u64 { 1u64 << ((first & 63u8) as u64) }

/// The marks of each tag, in order.
pub open spec fn marks(tags: Seq<Tag>) -> Seq<u64> { Seq::new(tags.len(), |i: int| mark(tags[i]@[0])) }

pub open spec fn unions() -> Join<u64> {
    Join {
        covers: |high: u64, low: u64| high & low == low,
        join: |held: u64, more: u64| held | more,
    }
}

pub proof fn unions_are_lawful()
    ensures lawful(unions()),
{
    reveal(lawful);
    let on = unions();
    assert forall|a: u64| #[trigger] covers(on, a, a) by { assert(a & a == a) by (bit_vector); }
    assert forall|a: u64, b: u64, c: u64| #[trigger] covers(on, a, b) && #[trigger] covers(on, b, c)
        implies covers(on, a, c) by {
        assert(a & b == b && b & c == c ==> a & c == c) by (bit_vector);
    }
    assert forall|a: u64, b: u64| covers(on, #[trigger] join(on, a, b), a) && covers(on, join(on, a, b), b) by {
        assert((a | b) & a == a && (a | b) & b == b) by (bit_vector);
    }
    assert forall|a: u64, b: u64, c: u64| covers(on, c, a) && covers(on, c, b)
        implies #[trigger] covers(on, c, join(on, a, b)) by {
        assert(c & a == a && c & b == b ==> c & (a | b) == (a | b)) by (bit_vector);
    }
}

/// Every tag has a mark.
pub proof fn a_mark_is_set(first: u8)
    ensures mark(first) != 0,
{
    let place = (first & 63u8) as u64;
    assert(first & 63u8 < 64u8) by (bit_vector);
    assert(1u64 << place != 0u64) by (bit_vector) requires place < 64u64;
}

}

/// The mark of one tag.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == mark(tag@[0])))]
pub fn tag_mark(tag: &Tag) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        let first = tag@[0];
        assert(first & 63u8 < 64u8) by (bit_vector);
    }
    1u64 << ((tag[0] & 63) as u64)
}

/// The marks of both sides.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == join(unions(), held, more)))]
pub fn joined(held: u64, more: u64) -> u64 { held | more }

/// The marks of all `tags`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == raised_by(unions(), 0u64, marks(tags@))))]
pub fn marks_of(tags: &[Tag]) -> u64 {
    let mut held = 0u64;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(raised_by(unions(), 0u64, marks(tags@.take(0))) == 0u64) by { reveal(raised_by); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= tags@.len(), held == raised_by(unions(), 0u64, marks(tags@.take(at as int))),
        decreases tags@.len() - at,
    ))]
    while at < tags.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            let next = marks(tags@.take(at + 1));
            assert(next.drop_last() =~= marks(tags@.take(at as int)));
            assert(next.last() == mark(tags@[at as int]@[0]));
            assert(raised_by(unions(), 0u64, next) == join(unions(), held, next.last())) by { reveal(raised_by); }
        }
        held = joined(held, tag_mark(&tags[at]));
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(tags@.take(at as int) =~= tags@); }
    held
}

/// Whether two sets share a mark. Where they do not, no tag is on both sides.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held & asked != 0)))]
pub fn meet(held: u64, asked: u64) -> bool { held & asked != 0 }

#[cfg(test)]
mod tests {
    use super::{marks_of, meet, tag_mark};

    #[test]
    fn a_shared_tag_meets_and_only_the_low_six_bits_name_a_mark() {
        let tag = |first: u8| { let mut tag = [9; 32]; tag[0] = first; tag };
        let page = [tag(3), tag(200), tag(3)];
        assert_eq!(marks_of(&page), 1 << 3 | 1 << 8);
        assert_eq!(marks_of(&[]), 0);
        for held in &page { assert!(meet(marks_of(&page), tag_mark(held))); }
        assert!(meet(marks_of(&page), tag_mark(&tag(67))));
        assert!(!meet(marks_of(&page), tag_mark(&tag(4))));
    }
}
