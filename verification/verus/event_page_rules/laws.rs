// What the reader of an event page relies on.

use crate::legs::{tag_of, Leg};
use crate::page_rules::{first_behind, form, the_forms, LegKind};
use vstd::prelude::*;

verus! {

/// The kind of leg that holds the events of `leg`.
pub open spec fn kind_of(leg: Leg) -> LegKind {
    match leg {
        Leg::Delete => LegKind::Delete,
        Leg::Erase => LegKind::Erase,
        Leg::Put => LegKind::Put,
        Leg::Redacted => LegKind::Redacted,
    }
}

/// EVENT-PAGE-RULES-1: in an admitted union the tag that a row of `leg` carries is the tag of the leg of that kind.
proof fn the_legs_have_the_tags_that_are_read(put: bool, redacted: bool, leg: Leg)
    requires leg is Put ==> put, leg is Redacted ==> redacted,
    ensures tag_of(leg, put) matches Some(tag) && 0 <= tag < form(put, redacted).len()
        && form(put, redacted)[tag as int] == (tag, kind_of(leg)),
{
    the_forms(form(put, redacted));
}

/// The columns that a page has lie in the order of the list.
pub open spec fn ordered(places: Seq<Option<usize>>, columns: int) -> bool {
    &&& forall|i: int| 0 <= i < places.len() && (#[trigger] places[i]) is Some ==> places[i]->0 < columns
    &&& forall|i: int, j: int| 0 <= i < j < places.len() && (#[trigger] places[i]) is Some && (#[trigger] places[j]) is Some
        ==> places[i]->0 < places[j]->0
}

/// The first of the columns that a page has is one of them, and none before it is there.
proof fn the_first_is_one_of_them(behind: Seq<Option<usize>>, columns: int)
    ensures
        (forall|i: int| 0 <= i < behind.len() ==> (#[trigger] behind[i]) is None) && first_behind(behind, columns) == columns
        || exists|i: int| 0 <= i < behind.len() && (#[trigger] behind[i]) is Some && behind[i]->0 == first_behind(behind, columns)
            && forall|j: int| 0 <= j < i ==> (#[trigger] behind[j]) is None,
    decreases behind.len(),
{
    if behind.len() > 0 {
        if behind[0] is Some {
            assert(behind[0]->0 == first_behind(behind, columns));
        } else {
            let rest = behind.skip(1);
            the_first_is_one_of_them(rest, columns);
            assert(first_behind(behind, columns) == first_behind(rest, columns));
            if exists|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]) is Some && rest[i]->0 == first_behind(rest, columns)
                && forall|j: int| 0 <= j < i ==> (#[trigger] rest[j]) is None
            {
                let i = choose|i: int| 0 <= i < rest.len() && (#[trigger] rest[i]) is Some
                    && rest[i]->0 == first_behind(rest, columns) && forall|j: int| 0 <= j < i ==> (#[trigger] rest[j]) is None;
                assert(behind[i + 1] == rest[i]);
                assert forall|j: int| 0 <= j < i + 1 implies (#[trigger] behind[j]) is None by {
                    if j > 0 { assert(rest[j - 1] is None); }
                }
            } else {
                assert forall|j: int| 0 <= j < behind.len() implies (#[trigger] behind[j]) is None by {
                    if j > 0 { assert(rest[j - 1] is None); }
                }
            }
        }
    }
}

/// EVENT-PAGE-RULES-2: a page whose optional columns are in order keeps that order when it gets one that it lacks. Those
/// before it in the list stay in front of its place, and those behind it move behind it.
proof fn a_column_keeps_the_order_of_a_page(places: Seq<Option<usize>>, columns: int, name: int, other: int)
    requires ordered(places, columns), 0 <= name < places.len(), places[name] is None, 0 <= other < places.len(), places[other] is Some,
    ensures ({
        let place = first_behind(places.skip(name + 1), columns);
        &&& place <= columns
        &&& other < name ==> places[other]->0 < place
        &&& name < other ==> place <= places[other]->0
    }),
{
    let behind = places.skip(name + 1);
    the_first_is_one_of_them(behind, columns);
    assert forall|i: int| 0 <= i < behind.len() implies #[trigger] behind[i] == places[name + 1 + i] by {}
    if name < other { assert(behind[other - name - 1] == places[other]); }
}

}
