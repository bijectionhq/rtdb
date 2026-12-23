// From the rows that a writer saw to the pages that a read passes over.

use crate::algebra_join::{covers, raised_by, raises_cover};
use crate::label_slots::{Dictionary, Stems, holds, slot, slots_that_miss};
use crate::page_facts::*;
use crate::skip_laws::a_skipped_page_has_no_answer;
use crate::tag_marks::{Tag, a_mark_is_set, mark, marks, marks_of, meet, unions, unions_are_lawful};
use crate::zone_skip::*;
use vstd::prelude::*;

verus! {

type TaggedQuestion = Question<Seq<u8>, Seq<u8>>;

/// The read may see no label but those that its query names.
pub open spec fn asks_for(question: TaggedQuestion, query: Seq<Tag>) -> bool {
    question.allowed matches Some(allowed) && forall|label: Seq<u8>| #[trigger] allowed.contains(label) ==> holds(query, label)
}

/// What the read answers for its closed units, apart from its labels.
pub open spec fn knows_its_closed_units<C: Fn(&UnitTag) -> bool>(
    asked: Asked, closes: C, names: Names<Seq<u8>>, question: TaggedQuestion,
) -> bool {
    &&& asked.window == question.window && asked.epoch == question.epoch
    &&& asked.closed_slots matches Some(closed) ==> forall|unit: Seq<u8>| closed & #[trigger] (names.slot)(unit) != 0
            ==> question.closed.contains(unit)
    &&& forall|tag: &UnitTag| #[trigger] call_requires(closes, (tag,))
    &&& forall|tag: &UnitTag, unit: Seq<u8>| #[trigger] call_ensures(closes, (tag,), true)
            && #[trigger] (names.tag)(unit) == *tag ==> question.closed.contains(unit)
}

proof fn marks_that_miss(held: u64, query: Seq<Tag>, label: Seq<u8>)
    requires marked(held, label), held & raised_by(unions(), 0u64, marks(query)) == 0,
    ensures !holds(query, label),
{
    if holds(query, label) {
        let place = choose|i: int| 0 <= i < query.len() && (#[trigger] query[i])@ == label;
        let asked = raised_by(unions(), 0u64, marks(query));
        let shared = mark(label[0]);
        unions_are_lawful();
        raises_cover(unions(), 0u64, marks(query));
        assert(marks(query)[place] == shared);
        assert(covers(unions(), asked, shared));
        a_mark_is_set(label[0]);
        assert(held & shared == shared && asked & shared == shared && shared != 0u64 ==> held & asked != 0u64) by (bit_vector);
    }
}

/// A page whose summary was made from its rows and which is passed over, for the marks of its labels or for any other
/// reason, has no row that answers the read.
fn a_page_skipped_by_its_marks_has_no_answer<T: Fn(&Tag) -> UnitTag, C: Fn(&UnitTag) -> bool>(
    fold: &PageFold, query: &[Tag], asked: &Asked, tag: T, closes: C,
    names: Ghost<Names<Seq<u8>>>, rows: Ghost<Seq<TaggedRow>>, question: Ghost<TaggedQuestion>,
) -> (out: ZoneMapDecision)
    requires
        fold.covers(rows@), asks_for(question@, query@), knows_its_closed_units(*asked, closes, names@, question@),
        forall|unit: &Tag| #[trigger] call_requires(tag, (unit,)),
        forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(tag, (unit,), name) ==> (names@.tag)(unit@) == name,
    ensures !(out is MayMatch) ==> forall|i: int| 0 <= i < rows@.len() ==> !answers(#[trigger] rows@[i], question@),
{
    let page = fold.finish(tag);
    let held = fold.marks();
    let wanted = marks_of(query);
    let misses = || -> (missed: bool) ensures missed == (held & wanted == 0) { !meet(held, wanted) };
    proof {
        assert(describes(page, names@, rows@));
        assert(labels_marked(held, rows@));
        if held & wanted == 0 {
            assert forall|i: int, label: Seq<u8>| 0 <= i < rows@.len() && (#[trigger] rows@[i]).label == Some(label)
                implies !#[trigger] question@.allowed->0.contains(label) by {
                marks_that_miss(held, query@, label);
            }
        }
    }
    a_skipped_page_has_no_answer(&page, asked, closes, misses, names, rows, question)
}

/// The same for the slots of a directory. `labels` are those of the page's rows, and the directory has them all.
fn a_page_skipped_by_its_slots_has_no_answer<C: Fn(&UnitTag) -> bool>(
    page: &PageFacts, dictionary: &Dictionary, labels: &[Tag], query: &[Tag], asked: &Asked, closes: C,
    names: Ghost<Names<Seq<u8>>>, rows: Ghost<Seq<TaggedRow>>, question: Ghost<TaggedQuestion>,
) -> (out: ZoneMapDecision)
    requires
        describes(*page, names@, rows@), dictionary.well(),
        forall|i: int| 0 <= i < labels@.len() ==> holds(dictionary.list(), (#[trigger] labels@[i])@),
        forall|i: int, label: Seq<u8>| 0 <= i < rows@.len() && (#[trigger] rows@[i]).label == Some(label)
            ==> #[trigger] holds(labels@, label),
        asks_for(question@, query@), knows_its_closed_units(*asked, closes, names@, question@),
    ensures !(out is MayMatch) ==> forall|i: int| 0 <= i < rows@.len() ==> !answers(#[trigger] rows@[i], question@),
{
    let held = dictionary.slots(labels);
    let wanted = dictionary.slots(query);
    let misses = || -> (missed: bool) ensures missed == (held.all() & wanted.all() == 0) { !held.meets(wanted) };
    proof {
        if held.all() & wanted.all() == 0 {
            assert forall|i: int, label: Seq<u8>| 0 <= i < rows@.len() && (#[trigger] rows@[i]).label == Some(label)
                implies !#[trigger] question@.allowed->0.contains(label) by {
                if question@.allowed->0.contains(label) {
                    assert(holds(labels@, label) && holds(query@, label));
                    let of_page = choose|k: int| 0 <= k < labels@.len() && (#[trigger] labels@[k])@ == label;
                    assert(holds(dictionary.list(), labels@[of_page]@));
                    let at = choose|k: int| 0 <= k < dictionary.list().len() && (#[trigger] dictionary.list()[k])@ == label;
                    assert(slot(held.all(), at) && slot(wanted.all(), at));
                    slots_that_miss(held.all(), wanted.all(), at);
                }
            }
        }
    }
    a_skipped_page_has_no_answer(page, asked, closes, misses, names, rows, question)
}

/// The same for a directory of more labels than slots, which lists the labels of each page.
fn a_page_skipped_by_its_stems_has_no_answer<C: Fn(&UnitTag) -> bool>(
    page: &PageFacts, held: &Stems, query: &[Tag], asked: &Asked, closes: C,
    names: Ghost<Names<Seq<u8>>>, rows: Ghost<Seq<TaggedRow>>, question: Ghost<TaggedQuestion>,
) -> (out: ZoneMapDecision)
    requires
        describes(*page, names@, rows@), held.well(),
        forall|i: int, label: Seq<u8>| 0 <= i < rows@.len() && (#[trigger] rows@[i]).label == Some(label)
            ==> #[trigger] holds(held.list(), label),
        asks_for(question@, query@), knows_its_closed_units(*asked, closes, names@, question@),
    ensures !(out is MayMatch) ==> forall|i: int| 0 <= i < rows@.len() ==> !answers(#[trigger] rows@[i], question@),
{
    let wanted = Stems::of(query);
    let misses = || -> (missed: bool)
        ensures missed ==> forall|k: int| 0 <= k < held.list().len() ==> !holds(wanted.list(), (#[trigger] held.list()[k])@)
    { !held.meets(&wanted) };
    proof {
        assert forall|i: int, label: Seq<u8>| call_ensures(misses, (), true) && 0 <= i < rows@.len()
            && (#[trigger] rows@[i]).label == Some(label) implies !#[trigger] question@.allowed->0.contains(label) by {
            if question@.allowed->0.contains(label) {
                assert(holds(held.list(), label) && holds(wanted.list(), label));
                let at = choose|k: int| 0 <= k < held.list().len() && (#[trigger] held.list()[k])@ == label;
                assert(!holds(wanted.list(), held.list()[at]@));
            }
        }
    }
    a_skipped_page_has_no_answer(page, asked, closes, misses, names, rows, question)
}

/// The labels that the fold itself lists are enough for that.
fn a_folded_page_skipped_by_its_stems_has_no_answer<T: Fn(&Tag) -> UnitTag, C: Fn(&UnitTag) -> bool>(
    fold: &PageFold, query: &[Tag], asked: &Asked, tag: T, closes: C,
    names: Ghost<Names<Seq<u8>>>, rows: Ghost<Seq<TaggedRow>>, question: Ghost<TaggedQuestion>,
) -> (out: ZoneMapDecision)
    requires
        fold.covers(rows@), asks_for(question@, query@), knows_its_closed_units(*asked, closes, names@, question@),
        forall|unit: &Tag| #[trigger] call_requires(tag, (unit,)),
        forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(tag, (unit,), name) ==> (names@.tag)(unit@) == name,
    ensures !(out is MayMatch) ==> forall|i: int| 0 <= i < rows@.len() ==> !answers(#[trigger] rows@[i], question@),
{
    let page = fold.finish(tag);
    let held = fold.labels();
    proof {
        assert(describes(page, names@, rows@));
        assert(labels_held(held.list(), rows@));
    }
    a_page_skipped_by_its_stems_has_no_answer(&page, &held, query, asked, closes, names, rows, question)
}

/// The flags and the columns of a stored summary give back what the writer said of the page.
fn a_summary_reads_back(page: &PageFacts, places: bool, units: u64)
    requires page.slots is None,
{
    let flags = flags_of(page, places);
    let back = facts_of(flags, page.first, page.last, page.erased_before, units, page.common);
    assert(back == *page);
    assert((flags & 64u8 != 0) == places);
}

}
