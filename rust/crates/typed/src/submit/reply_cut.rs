//! The cut that the reply to a decided submission names.
//!
//! The receipt states the cut of the record, and an applied batch states it a second time in its evidence. A reply is built
//! only where both agree, so it never names the cut of another write, of the group, or of the retry it answers.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the evidence in a receipt says of the cut of its record.
pub enum Stands<H> {
    /// An applied batch states its own cut.
    At(H),
    /// A recorded refusal states none.
    Silent,
    /// No record holds this answer.
    Unrecorded,
}

/// The cut a reply names for the record at `record`. None where the evidence states another cut, or was never recorded.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|a: &H, b: &H| #[trigger] call_requires(same, (a, b)),
        forall|a: &H, b: &H, yes: bool| #[trigger] call_ensures(same, (a, b), yes) ==> yes == (*a == *b),
    ensures
        out matches Some(cut) ==> cut == record && !(stands is Unrecorded),
        out matches Some(cut) ==> (stands matches Stands::At(stated) ==> stated == cut),
        out.is_none() ==> stands is Unrecorded || (stands matches Stands::At(stated) && stated != record),
))]
pub fn named<H, F: Fn(&H, &H) -> bool>(stands: Stands<H>, record: H, same: F) -> Option<H> {
    match stands {
        Stands::At(stated) => if same(&stated, &record) { Some(record) } else { None },
        Stands::Silent => Some(record),
        Stands::Unrecorded => None,
    }
}

#[test]
fn a_reply_names_the_cut_of_its_own_record_or_none() {
    let same = |a: &(u64, i64), b: &(u64, i64)| a == b;
    assert_eq!(named(Stands::At((7, 20)), (7, 20), same), Some((7, 20)));
    assert_eq!(named(Stands::At((8, 20)), (7, 20), same), None, "the position of a neighbour in the group");
    assert_eq!(named(Stands::At((7, 21)), (7, 20), same), None, "the time of another record");
    assert_eq!(named(Stands::Silent, (7, 20), same), Some((7, 20)));
    assert_eq!(named(Stands::Unrecorded, (7, 20), same), None);
}
