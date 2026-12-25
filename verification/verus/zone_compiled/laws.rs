// From the rows of a page to the read that passes over it, and to the erasure scan that must open it.

use crate::{
    compiled::*, label_slots::{Stems, holds}, lattice::CompiledLabelLattice, page_facts::{PageFold, TaggedRow}, question::*,
    summary::*, tag_marks::Tag, zone_skip::{Names, UnitTag, describes},
};
use vstd::prelude::*;

verus! {

/// ZONE-COMPILED-1: a page is summed up from its rows, its labels go into the directory, and a read compiles its question
/// for that directory. If the read then passes over the page, the question keeps none of the rows.
fn a_page_passed_over_has_no_kept_row<L: Fn(&[u8]) -> Tag, U: Fn(&Tag) -> UnitTag + Copy>(
    fold: &PageFold, units: u64, places: bool, query: &ZoneMapQuery, salt: [u8; 32], stem: L, unit_tag: U, closed: u64,
    case: Ghost<Case>,
)
    requires
        forall|label: &[u8]| #[trigger] call_requires(stem, (label,)),
        forall|unit: &Tag| #[trigger] call_requires(unit_tag, (unit,)),
        case@.query == *query,
        fold.covers(all_tagged(case@.rows, case@.stem)),
        hashes_as(stem, unit_tag, case@.names, case@.stem),
        apart(case@),
{
    let page = summary_of(fold, units, places, unit_tag);
    let mut labels: Vec<Stems> = Vec::new();
    labels.push(fold.labels());
    let ghost held = labels@[0].list();
    let lattice = CompiledLabelLattice::new(labels);
    let asked = compiled(query, Some(&lattice), salt, stem, unit_tag, closed);
    let out = asked.judge(&page, Some((&lattice, 0)), true);
    proof {
        let rows = all_tagged(case@.rows, case@.stem);
        let index = Some((&lattice, 0usize));
        assert(describes(stated(page), case@.names, rows));
        assert forall|i: int| 0 <= i < rows.len() implies
            ((#[trigger] rows[i]).label matches Some(tag) ==> has_label(page, index, tag)) by {
            if let Some(tag) = rows[i].label { assert(holds(held, tag)); }
        }
        assert(at_hand(asked, page, index, case@));
        assert(out is MayMatch || keeps_none(case@, places));
    }
}

/// ZONE-COMPILED-2: a row with a unit is added to a page. An erasure scan for that unit opens the page.
fn an_erasure_scan_opens_the_page_of_its_unit<M: Fn(&Tag) -> u64, U: Fn(&Tag) -> UnitTag>(
    fold: &PageFold, before: u64, units: &[Tag], places: bool, mark_of: M, unit_tag: U, wanted: u64,
    names: Ghost<Names<Seq<u8>>>, rows: Ghost<Seq<TaggedRow>>, at: Ghost<int>,
)
    requires
        forall|unit: &Tag| #[trigger] call_requires(mark_of, (unit,)),
        forall|unit: &Tag| #[trigger] call_requires(unit_tag, (unit,)),
        forall|unit: &Tag, name: UnitTag| #[trigger] call_ensures(unit_tag, (unit,), name) ==> (names@.tag)(unit@) == name,
        fold.covers(rows@), rows@.len() > 0, 0 <= at@ < units@.len(),
        forall|mark: u64| #[trigger] call_ensures(mark_of, (&units@[at@],), mark) ==> mark != 0 && has_all(wanted, mark),
{
    let opt_units = Some(units);
    let marks = with_units(before, opt_units, mark_of);
    let page = summary_of(fold, marks, places, unit_tag);
    let opened = may_hold(&page, wanted);
    proof {
        assert(describes(stated(page), names@, rows@));
        assert(opt_units matches Some(u) && u@ == units@);
        assert(raised(mark_of, units@[at@], marks));
        let mark = choose|mark: u64| #[trigger] call_ensures(mark_of, (&units@[at@],), mark) && has_all(marks, mark);
        assert(has_all(page.erasure_unit_bloom, mark));
        assert(opened);
    }
}

}
