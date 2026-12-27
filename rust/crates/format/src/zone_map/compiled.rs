//! A read's question under the salt of one directory, and whether it passes over a page.
//!
//! A read passes over a page for good, so [`CompiledZoneMapQuery::judge`] is stated over the rows that the page was made
//! from: where it passes over the page, the question keeps none of them (`question::keeps`). The question has the labels
//! and the units themselves, and the page has only salted tags of them. Two labels of one tag make a page be read without
//! need. Two units of one tag could hide a row, so the law asks that the units at hand have tags of their own (`apart`).
//! `verification/verus/zone_compiled` mounts this file.

#![allow(unexpected_cfgs)]

use std::{cmp::Ordering, sync::Arc};

use rtdb_value::lex_native::compare;
#[cfg(verus_keep_ghost)]
use {
    super::{
        lattice::{bytes128, laid, list_entries, listed, slot_entries, views},
        question::{PlainRow, keeps, lists, speaks_of},
        summary::stated,
    },
    crate::{
        label_slots::{holds, one_place, slot, slots_that_miss},
        page_facts::{TaggedRow, marked},
        tag_marks::{a_mark_is_set, mark, marks, unions, unions_are_lawful},
        zone_skip::{Names, Row, covers_row, describes, out_of_epoch},
    },
    rtdb_value::{
        algebra::join::{covers, raised_by, raises_cover},
        field::{joined as end_to_end, joined_length, numbers_have_one_form, one_more_entry},
    },
    vstd::{bytes::*, prelude::*},
};

use super::{
    entry::PageZoneMap,
    lattice::CompiledLabelLattice,
    question::{LabelDomain, ValidTimeRange, ZoneMapQuery},
};
use crate::{
    label_slots::{Dictionary, Slots, Stems, WIDTH},
    page_facts::FLAG_EXACT_UNIT_BITSET,
    tag_marks::{Tag, marks_of, meet},
    zone_skip::{Asked, UnitTag, ZoneMapDecision, decide},
};

/// The labels of a question as a directory names them. The slots are those of the dictionary beside them.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum LabelClauseMask {
    Compact { stems: Arc<Dictionary>, slots: Slots },
    Overflow(Stems),
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct CompiledClearance {
    pub(super) domain: LabelDomain,
    pub(super) bloom: u64,
    pub(super) clause: Option<LabelClauseMask>,
}

/// Directory-scoped compiled [`ZoneMapQuery`] for page pruning across every page
/// sharing one `zone_map_salt` without recomputing SHA-256 hashes per page.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CompiledZoneMapQuery {
    pub(super) salt: [u8; 32],
    pub(super) clearance: Option<CompiledClearance>,
    pub(super) valid_range: Option<ValidTimeRange>,
    pub(super) erasure_epoch: Option<u64>,
    /// The slots of closed units, for summaries that give each unit a slot.
    pub(super) closed_slots: Option<u64>,
    /// The marks of the closed units, which spare most pages the search for a tag.
    pub(super) closed_unit_bloom: u64,
    pub(super) closed_unit_tags: Vec<[u8; 16]>,
}

/// Per-directory collection of salted [`PageZoneMap`]s stored inside `RTDBDIR3`.
///
/// Lives inside the sealed `PageDirectory` so cryptographic erasure of the metadata unit
/// destroys both `zone_map_salt` and every page's zone map simultaneously.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PageDirectoryZoneMaps {
    pub zone_map_salt: [u8; 32],
    pub pages: Vec<PageZoneMap>,
}

/// Sealed directory metadata keeps the page order and label dictionary together.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IndexedZoneMaps {
    pub(crate) maps: PageDirectoryZoneMaps,
    pub(crate) lattice: CompiledLabelLattice,
}

/// A page and its distinct salted tags before directory-wide interning.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct IndexedPage {
    pub(crate) page: PageZoneMap,
    pub(super) salt: [u8; 32],
    pub(super) tags: Stems,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A page as the read sees it and the rows that it was made from. `names` name the units and `stem` the labels.
pub(super) ghost struct Case {
    pub query: ZoneMapQuery,
    pub names: Names<Seq<u8>>,
    pub stem: spec_fn(Seq<u8>) -> Seq<u8>,
    pub rows: Seq<PlainRow>,
}

pub(super) open spec fn tagged(row: PlainRow, stem: spec_fn(Seq<u8>) -> Seq<u8>) -> TaggedRow {
    Row {
        from: row.from, to: row.to, erased_at: row.erased_at, units: row.units,
        label: match row.label { Some(label) => Some(stem(label)), None => None },
    }
}

pub(super) open spec fn all_tagged(rows: Seq<PlainRow>, stem: spec_fn(Seq<u8>) -> Seq<u8>) -> Seq<TaggedRow> {
    Seq::new(rows.len(), |i: int| tagged(rows[i], stem))
}

/// A slot of `bits` names `tag`.
pub(super) open spec fn has_slot(list: Seq<Tag>, bits: u128, tag: Seq<u8>) -> bool {
    exists|k: int| 0 <= k < list.len() && (#[trigger] list[k])@ == tag && slot(bits, k)
}

pub(crate) open(super) spec fn well_laid(lattice: CompiledLabelLattice) -> bool {
    match lattice {
        CompiledLabelLattice::Compact { stems, .. } => (*stems).well(),
        CompiledLabelLattice::Overflow(pages) => forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).well(),
    }
}

/// The labels of the page numbered `page` have `tag`.
pub(super) open spec fn page_lists(lattice: CompiledLabelLattice, page: int, tag: Seq<u8>) -> bool {
    match lattice {
        CompiledLabelLattice::Compact { stems, pages } =>
            0 <= page < pages@.len() && has_slot((*stems).list(), pages@[page].all(), tag),
        CompiledLabelLattice::Overflow(pages) => 0 <= page < pages@.len() && holds(pages@[page].list(), tag),
    }
}

pub(super) open spec fn clause_well(clause: LabelClauseMask) -> bool {
    match clause {
        LabelClauseMask::Compact { stems, .. } => (*stems).well(),
        LabelClauseMask::Overflow(labels) => labels.well(),
    }
}

/// The clause asks for `tag`, unless no page of the directory has it.
pub(super) open spec fn stands_for(clause: LabelClauseMask, tag: Seq<u8>) -> bool {
    match clause {
        LabelClauseMask::Compact { stems, slots } =>
            holds((*stems).list(), tag) ==> has_slot((*stems).list(), slots.all(), tag),
        LabelClauseMask::Overflow(labels) => holds(labels.list(), tag),
    }
}

/// The slots of the clause are those of the directory.
pub(super) open spec fn one_dictionary(lattice: CompiledLabelLattice, clause: LabelClauseMask) -> bool {
    match (lattice, clause) {
        (CompiledLabelLattice::Compact { stems, .. }, LabelClauseMask::Compact { stems: dictionary, .. }) =>
            (*stems).list() == (*dictionary).list(),
        _ => true,
    }
}

/// The question was compiled for the directory with these labels.
pub(super) open spec fn meant_for(query: CompiledZoneMapQuery, lattice: CompiledLabelLattice) -> bool {
    query.clearance matches Some(held) ==> (held.clause matches Some(clause) ==> one_dictionary(lattice, clause))
}

pub(super) open spec fn clearance_well(query: CompiledZoneMapQuery) -> bool {
    query.clearance matches Some(held) ==> (held.clause matches Some(clause) ==> clause_well(clause))
}

pub(super) open spec fn cleared(held: CompiledClearance, tag: Seq<u8>) -> bool {
    marked(held.bloom, tag) && match held.clause { Some(clause) => stands_for(clause, tag), None => true }
}

/// `tag` is the name of a unit that the question calls closed.
pub(super) open spec fn names_a_closed(query: ZoneMapQuery, names: Names<Seq<u8>>, tag: UnitTag) -> bool {
    query.prune_closed_units && exists|k: int| 0 <= k < query.closed_unit_digests@.len()
        && (names.tag)((#[trigger] query.closed_unit_digests@[k])@)@ == tag@
}

/// `compiled` asks what `query` does, under these names.
pub(super) open spec fn compiled_for(
    compiled: CompiledZoneMapQuery, query: ZoneMapQuery, names: Names<Seq<u8>>, stem: spec_fn(Seq<u8>) -> Seq<u8>,
) -> bool {
    &&& compiled.valid_range == query.valid_range && compiled.erasure_epoch == query.erasure_epoch
    &&& compiled.closed_slots is None
    &&& forall|k: int| 0 <= k < compiled.closed_unit_tags@.len()
            ==> names_a_closed(query, names, #[trigger] compiled.closed_unit_tags@[k])
    &&& match (compiled.clearance, query.labels) {
        (Some(held), Some((domain, labels))) => held.domain == domain
            && forall|label: Seq<u8>| #[trigger] lists(labels@, label) ==> cleared(held, stem(label)),
        (Some(_), None) => false,
        (None, _) => true,
    }
}

/// The page may have a row with the label `tag`.
pub(super) open spec fn has_label(page: PageZoneMap, index: Option<(&CompiledLabelLattice, usize)>, tag: Seq<u8>) -> bool {
    marked(page.label_bloom_or_bitset, tag)
        && match index { Some((lattice, at)) => page_lists(*lattice, at as int, tag), None => true }
}

/// The summary, and the labels of the directory where the read has them, are of `rows`.
pub(super) open spec fn made_from(
    page: PageZoneMap, index: Option<(&CompiledLabelLattice, usize)>, names: Names<Seq<u8>>, rows: Seq<TaggedRow>,
) -> bool {
    &&& describes(stated(page), names, rows)
    &&& forall|i: int| 0 <= i < rows.len() ==> ((#[trigger] rows[i]).label matches Some(tag) ==> has_label(page, index, tag))
}

/// No unit of a row has the tag of a closed unit that it is not.
pub(super) open spec fn apart(case: Case) -> bool {
    forall|i: int, unit: Seq<u8>, k: int|
        0 <= i < case.rows.len() && #[trigger] case.rows[i].units.contains(unit)
        && 0 <= k < case.query.closed_unit_digests@.len()
        && (case.names.tag)(unit)@ == (case.names.tag)((#[trigger] case.query.closed_unit_digests@[k])@)@
        ==> unit == case.query.closed_unit_digests@[k]@
}

/// What the read and the writer of the page agree on.
pub(super) open spec fn at_hand(
    compiled: CompiledZoneMapQuery, page: PageZoneMap, index: Option<(&CompiledLabelLattice, usize)>, case: Case,
) -> bool {
    &&& compiled_for(compiled, case.query, case.names, case.stem)
    &&& made_from(page, index, case.names, all_tagged(case.rows, case.stem))
    &&& apart(case)
}

/// The question keeps no row of the page.
pub(super) open spec fn keeps_none(case: Case, places: bool) -> bool {
    forall|i: int| 0 <= i < case.rows.len() ==> !keeps(case.query, places, #[trigger] case.rows[i])
}

/// `stem` gives `bytes` the tag `tag`.
pub(super) open spec fn stemmed<L: Fn(&[u8]) -> Tag>(stem: L, bytes: Seq<u8>, tag: Tag) -> bool {
    exists|label: &[u8]| label@ == bytes && #[trigger] call_ensures(stem, (label,), tag)
}

/// The hashes give each label and each unit the name that the case does.
pub(super) open spec fn hashes_as<L: Fn(&[u8]) -> Tag, U: Fn(&Tag) -> UnitTag>(
    stem: L, unit_tag: U, names: Names<Seq<u8>>, by: spec_fn(Seq<u8>) -> Seq<u8>,
) -> bool {
    &&& forall|label: &[u8], tag: Tag| #[trigger] call_ensures(stem, (label,), tag) ==> tag@ == by(label@)
    &&& forall|unit: &Tag, tag: UnitTag| #[trigger] call_ensures(unit_tag, (unit,), tag) ==> (names.tag)(unit@) == tag
}

/// A tag of a list has its mark among those of the list.
proof fn a_listed_tag_is_marked(tags: Seq<Tag>, tag: Seq<u8>)
    requires holds(tags, tag),
    ensures marked(raised_by(unions(), 0u64, marks(tags)), tag),
{
    let place = choose|i: int| 0 <= i < tags.len() && (#[trigger] tags[i])@ == tag;
    unions_are_lawful();
    raises_cover(unions(), 0u64, marks(tags));
    assert(marks(tags)[place] == mark(tag[0]));
    assert(covers(unions(), raised_by(unions(), 0u64, marks(tags)), marks(tags)[place]));
}

/// Two sets of marks that do not meet have no tag in common.
proof fn no_common_tag(held: u64, asked: u64, tag: Seq<u8>)
    requires held & asked == 0, marked(held, tag),
    ensures !marked(asked, tag),
{
    let one = mark(tag[0]);
    a_mark_is_set(tag[0]);
    assert(one != 0u64 && held & one == one && asked & one == one ==> held & asked != 0u64) by (bit_vector);
}

/// A page and a clause whose slots do not meet have no tag in common.
proof fn no_common_slot(stems: Dictionary, held: u128, asked: u128, tag: Seq<u8>)
    requires stems.well(), held & asked == 0, has_slot(stems.list(), held, tag),
    ensures !has_slot(stems.list(), asked, tag),
{
    let list = stems.list();
    if has_slot(list, asked, tag) {
        let i = choose|k: int| 0 <= k < list.len() && (#[trigger] list[k])@ == tag && slot(held, k);
        let j = choose|k: int| 0 <= k < list.len() && (#[trigger] list[k])@ == tag && slot(asked, k);
        one_place(list, i, j);
        slots_that_miss(held, asked, i);
    }
}

proof fn tags_have_one_width(tags: Seq<Tag>)
    ensures end_to_end(views(tags)).len() == 32 * tags.len(),
{
    assert forall|i: int| 0 <= i < views(tags).len() implies (#[trigger] views(tags)[i]).len() == 32 by {
        assert(views(tags)[i] == tags[i]@);
    }
    joined_length(views(tags), 32);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CompiledLabelLattice {
    /// The labels of `pages`: slots where a directory has few labels, else a list at each page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).well(),
        ensures
            well_laid(out),
            forall|page: int, tag: Seq<u8>| 0 <= page < pages@.len() && #[trigger] holds(pages@[page].list(), tag)
                ==> page_lists(out, page, tag),
    ))]
    pub(super) fn new(pages: Vec<Stems>) -> Self {
        let mut stems = Stems::new();
        let mut at = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= pages@.len(), stems.well(),
                stems.list().len() <= 128 ==> forall|page: int, tag: Seq<u8>|
                    0 <= page < at && #[trigger] holds(pages@[page].list(), tag) ==> holds(stems.list(), tag),
            decreases pages@.len() - at,
        ))]
        while at < pages.len() && stems.len() <= WIDTH {
            let tags = pages[at].as_slice();
            let mut next = 0usize;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    at < pages@.len(), next <= tags@.len(), stems.well(),
                    stems.list().len() <= 128 ==> forall|page: int, tag: Seq<u8>|
                        0 <= page < at && #[trigger] holds(pages@[page].list(), tag) ==> holds(stems.list(), tag),
                    stems.list().len() <= 128 ==> forall|i: int|
                        0 <= i < next ==> holds(stems.list(), (#[trigger] tags@[i])@),
                decreases tags@.len() - next,
            ))]
            while next < tags.len() && stems.len() <= WIDTH {
                stems.insert(tags[next]);
                next += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                if stems.list().len() <= 128 {
                    assert forall|page: int, tag: Seq<u8>| 0 <= page < at + 1 && #[trigger] holds(pages@[page].list(), tag)
                        implies holds(stems.list(), tag) by {
                        if page == at {
                            let i = choose|i: int| 0 <= i < tags@.len() && (#[trigger] tags@[i])@ == tag;
                            assert(holds(stems.list(), tags@[i]@));
                        }
                    }
                }
            }
            at += 1;
        }
        let stems = match Dictionary::new(stems) { Some(stems) => stems, None => return Self::Overflow(pages) };
        let mut slots: Vec<Slots> = Vec::with_capacity(pages.len());
        let mut done = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                done <= pages@.len(), slots@.len() == done, stems.well(),
                forall|page: int, tag: Seq<u8>| 0 <= page < pages@.len() && #[trigger] holds(pages@[page].list(), tag)
                    ==> holds(stems.list(), tag),
                forall|page: int, tag: Seq<u8>| 0 <= page < done && #[trigger] holds(pages@[page].list(), tag)
                    ==> has_slot(stems.list(), slots@[page].all(), tag),
            decreases pages@.len() - done,
        ))]
        while done < pages.len() {
            let held = stems.slots(pages[done].as_slice());
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|tag: Seq<u8>| #[trigger] holds(pages@[done as int].list(), tag)
                    implies has_slot(stems.list(), held.all(), tag) by {
                    let k = choose|k: int| 0 <= k < stems.list().len() && (#[trigger] stems.list()[k])@ == tag;
                    assert(slot(held.all(), k));
                }
            }
            slots.push(held);
            done += 1;
        }
        Self::Compact { stems: Arc::new(stems), pages: slots }
    }

    /// The labels with these tags as this directory names them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires well_laid(*self),
        ensures
            clause_well(out), one_dictionary(*self, out),
            forall|tag: Seq<u8>| #[trigger] holds(labels@, tag) ==> stands_for(out, tag),
    ))]
    fn compile(&self, labels: &[Tag]) -> LabelClauseMask {
        match self {
            Self::Compact { stems, .. } => {
                let slots = stems.slots(labels);
                #[cfg(verus_keep_ghost)]
                proof! {
                    let list = (**stems).list();
                    assert forall|tag: Seq<u8>| #[trigger] holds(labels@, tag) && holds(list, tag)
                        implies has_slot(list, slots.all(), tag) by {
                        let k = choose|k: int| 0 <= k < list.len() && (#[trigger] list[k])@ == tag;
                        assert(slot(slots.all(), k));
                    }
                }
                LabelClauseMask::Compact { stems: Arc::clone(stems), slots }
            }
            Self::Overflow(_) => LabelClauseMask::Overflow(Stems::of(labels)),
        }
    }

    /// Whether the page numbered `page` may have a label of `clause`. `same` tells that the slots of both are from one
    /// dictionary. A page that the directory does not have, and slots of two dictionaries, tell nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires well_laid(*self), clause_well(*clause), same ==> one_dictionary(*self, *clause),
        ensures !out ==> forall|tag: Seq<u8>| #[trigger] stands_for(*clause, tag) ==> !page_lists(*self, page as int, tag),
    ))]
    fn intersects(&self, page: usize, clause: &LabelClauseMask, same: bool) -> bool {
        match (self, clause) {
            (Self::Compact { stems: _stems, pages }, LabelClauseMask::Compact { slots, .. }) => {
                if !same || page >= pages.len() { return true; }
                let met = pages[page].meets(*slots);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if !met {
                        let (list, held) = ((**_stems).list(), pages@[page as int].all());
                        assert forall|tag: Seq<u8>| #[trigger] stands_for(*clause, tag)
                            implies !page_lists(*self, page as int, tag) by {
                            if has_slot(list, held, tag) {
                                no_common_slot(**_stems, held, slots.all(), tag);
                                let k = choose|k: int| 0 <= k < list.len() && (#[trigger] list[k])@ == tag && slot(held, k);
                                assert(holds(list, list[k]@));
                            }
                        }
                    }
                }
                met
            }
            (Self::Overflow(pages), LabelClauseMask::Overflow(labels)) => {
                if page >= pages.len() { return true; }
                let met = pages[page].meets(labels);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if !met {
                        let list = pages@[page as int].list();
                        assert forall|tag: Seq<u8>| #[trigger] stands_for(*clause, tag)
                            implies !page_lists(*self, page as int, tag) by {
                            if holds(list, tag) {
                                let i = choose|i: int| 0 <= i < list.len() && (#[trigger] list[i])@ == tag;
                                assert(!holds(labels.list(), list[i]@));
                            }
                        }
                    }
                }
                met
            }
            _ => true,
        }
    }

    /// How many bytes the stored form has, `None` where no `usize` says it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires well_laid(*self),
        ensures out matches Some(length) ==> length == laid(*self).len(),
    ))]
    pub(crate) fn encoded_len(&self) -> Option<usize> {
        match self {
            Self::Compact { stems, pages } => {
                let tags = stems.as_slice();
                #[cfg(verus_keep_ghost)]
                proof! {
                    lemma_auto_spec_u64_to_from_le_bytes();
                    tags_have_one_width(tags@);
                    assert forall|i: int| 0 <= i < slot_entries(pages@).len()
                        implies (#[trigger] slot_entries(pages@)[i]).len() == 16 by {
                        assert(slot_entries(pages@)[i] == bytes128(pages@[i].all()));
                    }
                    joined_length(slot_entries(pages@), 16);
                }
                match pages.len().checked_mul(16) {
                    Some(slots) => slots.checked_add(1 + tags.len() * 32),
                    None => None,
                }
            }
            Self::Overflow(pages) => {
                let mut length = 1usize;
                let mut at = 0usize;
                #[cfg(verus_keep_ghost)]
                proof! { assert(list_entries(pages@.take(0)) =~= Seq::<Seq<u8>>::empty()); }
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        at <= pages@.len(),
                        length == 1 + end_to_end(list_entries(pages@.take(at as int))).len(),
                    decreases pages@.len() - at,
                ))]
                while at < pages.len() {
                    let tags = pages[at].as_slice();
                    let own = match tags.len().checked_mul(32) { Some(own) => own, None => return None };
                    let own = match own.checked_add(4) { Some(own) => own, None => return None };
                    length = match length.checked_add(own) { Some(length) => length, None => return None };
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        let held = list_entries(pages@.take(at as int));
                        let next = listed(pages@[at as int]);
                        numbers_have_one_form();
                        tags_have_one_width(tags@);
                        assert(next.len() == own);
                        assert(list_entries(pages@.take(at + 1)) =~= held.push(next));
                        one_more_entry(held, next);
                    }
                    at += 1;
                }
                #[cfg(verus_keep_ghost)]
                proof! { assert(pages@.take(at as int) =~= pages@); }
                Some(length)
            }
        }
    }
}

/// Whether `tag` is one of `tags`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> exists|k: int| 0 <= k < tags@.len() && (#[trigger] tags@[k])@ == tag@,
))]
fn names_one(tags: &[UnitTag], tag: &UnitTag) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= tags@.len(),
        decreases tags@.len() - at,
    ))]
    while at < tags.len() {
        if matches!(compare(tags[at].as_slice(), tag.as_slice()), Ordering::Equal) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(tags@[at as int]@ == tag@); }
            return true;
        }
        at += 1;
    }
    false
}

/// `query` for one directory. `stem` gives a label its salted tag, `unit_tag` a unit its name in a summary, and
/// `closed_unit_bloom` has the marks of the closed units.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|label: &[u8]| #[trigger] call_requires(stem, (label,)),
        forall|unit: &Tag| #[trigger] call_requires(unit_tag, (unit,)),
        lattice matches Some(lattice) ==> well_laid(*lattice),
    ensures
        clearance_well(out), out.salt == salt,
        lattice matches Some(lattice) ==> meant_for(out, *lattice),
        forall|names: Names<Seq<u8>>, by: spec_fn(Seq<u8>) -> Seq<u8>| #[trigger] hashes_as(stem, unit_tag, names, by)
            ==> compiled_for(out, *query, names, by),
))]
pub(super) fn compiled<L: Fn(&[u8]) -> Tag, U: Fn(&Tag) -> UnitTag>(
    query: &ZoneMapQuery, lattice: Option<&CompiledLabelLattice>, salt: [u8; 32], stem: L, unit_tag: U, closed_unit_bloom: u64,
) -> CompiledZoneMapQuery {
    let clearance = match &query.labels {
        None => None,
        Some((domain, labels)) => {
            let mut tags: Vec<Tag> = Vec::with_capacity(labels.len());
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    tags@.len() <= labels@.len(),
                    forall|label: &[u8]| #[trigger] call_requires(stem, (label,)),
                    forall|i: int| 0 <= i < tags@.len() ==> stemmed(stem, labels@[i]@, #[trigger] tags@[i]),
                decreases labels@.len() - tags@.len(),
            ))]
            while tags.len() < labels.len() {
                let label = labels[tags.len()].as_slice();
                let tag = stem(label);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(call_ensures(stem, (label,), tag));
                    assert(stemmed(stem, labels@[tags@.len() as int]@, tag));
                }
                tags.push(tag);
            }
            let bloom = marks_of(tags.as_slice());
            let clause = match lattice { Some(index) => Some(index.compile(tags.as_slice())), None => None };
            let held = CompiledClearance { domain: *domain, bloom, clause };
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|names: Names<Seq<u8>>, by: spec_fn(Seq<u8>) -> Seq<u8>, label: Seq<u8>|
                    #[trigger] hashes_as(stem, unit_tag, names, by) && #[trigger] lists(labels@, label)
                    implies cleared(held, by(label)) by {
                    let i = choose|i: int| 0 <= i < labels@.len() && (#[trigger] labels@[i])@ == label;
                    assert(stemmed(stem, labels@[i]@, tags@[i]));
                    assert(tags@[i]@ == by(label));
                    assert(holds(tags@, by(label)));
                    a_listed_tag_is_marked(tags@, by(label));
                }
            }
            Some(held)
        }
    };
    let mut closed_unit_tags: Vec<UnitTag> = Vec::new();
    if query.prune_closed_units {
        let digests = query.closed_unit_digests.as_slice();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                closed_unit_tags@.len() <= digests@.len(),
                forall|unit: &Tag| #[trigger] call_requires(unit_tag, (unit,)),
                forall|k: int| 0 <= k < closed_unit_tags@.len()
                    ==> call_ensures(unit_tag, (&digests@[k],), #[trigger] closed_unit_tags@[k]),
            decreases digests@.len() - closed_unit_tags@.len(),
        ))]
        while closed_unit_tags.len() < digests.len() {
            let tag = unit_tag(&digests[closed_unit_tags.len()]);
            closed_unit_tags.push(tag);
        }
    }
    let out = CompiledZoneMapQuery {
        salt, clearance, valid_range: query.valid_range, erasure_epoch: query.erasure_epoch, closed_slots: None,
        closed_unit_bloom, closed_unit_tags,
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|names: Names<Seq<u8>>, by: spec_fn(Seq<u8>) -> Seq<u8>| #[trigger] hashes_as(stem, unit_tag, names, by)
            implies compiled_for(out, *query, names, by) by {
            assert forall|k: int| 0 <= k < out.closed_unit_tags@.len()
                implies names_a_closed(*query, names, #[trigger] out.closed_unit_tags@[k]) by {
                assert(call_ensures(unit_tag, (&query.closed_unit_digests@[k],), out.closed_unit_tags@[k]));
                assert((names.tag)(query.closed_unit_digests@[k]@)@ == out.closed_unit_tags@[k]@);
            }
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CompiledZoneMapQuery {
    /// Whether `tag`, which a unit of every row of `page` has, is that of a closed unit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out ==> exists|k: int| 0 <= k < self.closed_unit_tags@.len() && (#[trigger] self.closed_unit_tags@[k])@ == tag@,
    ))]
    fn closes(&self, page: &PageZoneMap, tag: &UnitTag) -> bool {
        (page.flags & FLAG_EXACT_UNIT_BITSET != 0 || meet(page.erasure_unit_bloom, self.closed_unit_bloom))
            && names_one(self.closed_unit_tags.as_slice(), tag)
    }

    /// Whether the page has no label that the read may see. `same` tells that the question was compiled for the directory
    /// of `index`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            clearance_well(*self),
            index matches Some((lattice, _)) ==> well_laid(*lattice) && (same ==> meant_for(*self, *lattice)),
        ensures
            out ==> (self.clearance matches Some(held) && speaks_of(held.domain, page.flags & 64u8 != 0)
                && forall|tag: Seq<u8>| #[trigger] cleared(held, tag) ==> !has_label(*page, index, tag)),
    ))]
    fn misses(&self, page: &PageZoneMap, index: Option<(&CompiledLabelLattice, usize)>, same: bool) -> bool {
        let held = match &self.clearance { Some(held) => held, None => return false };
        if !held.domain.matches_flags(page.flags) { return false; }
        match (index, &held.clause) {
            (Some((lattice, at)), Some(clause)) => !lattice.intersects(at, clause, same),
            _ => {
                let met = meet(page.label_bloom_or_bitset, held.bloom);
                #[cfg(verus_keep_ghost)]
                proof! {
                    if !met {
                        assert forall|tag: Seq<u8>| #[trigger] cleared(*held, tag) implies !has_label(*page, index, tag) by {
                            if marked(page.label_bloom_or_bitset, tag) {
                                no_common_tag(page.label_bloom_or_bitset, held.bloom, tag);
                            }
                        }
                    }
                }
                !met
            }
        }
    }

    /// Whether the read passes over `page`. `index` has the labels of its directory and its number there, and `same` tells
    /// that the question was compiled for that directory.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            clearance_well(*self),
            index matches Some((lattice, _)) ==> well_laid(*lattice) && (same ==> meant_for(*self, *lattice)),
        ensures
            forall|case: Case| #[trigger] at_hand(*self, *page, index, case)
                ==> out is MayMatch || keeps_none(case, page.flags & 64u8 != 0),
    ))]
    pub(super) fn judge(&self, page: &PageZoneMap, index: Option<(&CompiledLabelLattice, usize)>, same: bool) -> ZoneMapDecision {
        let facts = page.facts();
        let asked = Asked {
            window: match self.valid_range { Some(range) => Some((range.from, range.to)), None => None },
            epoch: self.erasure_epoch, closed_slots: self.closed_slots,
        };
        let closed = match facts.common { Some(tag) => facts.bound && self.closes(page, &tag), None => false };
        let missed = facts.labelled && self.misses(page, index, same);
        let closes = {
            #[cfg_attr(verus_keep_ghost, verus_spec(yes => ensures yes == closed))]
            |_tag: &UnitTag| -> bool { closed }
        };
        let misses = {
            #[cfg_attr(verus_keep_ghost, verus_spec(yes => ensures yes == missed))]
            || -> bool { missed }
        };
        let out = decide(&facts, &asked, closes, misses);
        #[cfg(verus_keep_ghost)]
        proof! {
            let places = page.flags & 64u8 != 0;
            assert forall|case: Case| #[trigger] at_hand(*self, *page, index, case)
                implies out is MayMatch || keeps_none(case, places) by {
                if !(out is MayMatch) {
                    let rows = all_tagged(case.rows, case.stem);
                    assert forall|i: int| 0 <= i < case.rows.len() implies !keeps(case.query, places, #[trigger] case.rows[i]) by {
                        let row = case.rows[i];
                        assert(rows[i] == tagged(row, case.stem));
                        assert(covers_row(facts, case.names, rows[i]));
                        if out is SkipAllErased && !out_of_epoch(facts, asked) {
                            let tag = facts.common->0;
                            let k = choose|k: int| 0 <= k < self.closed_unit_tags@.len()
                                && (#[trigger] self.closed_unit_tags@[k])@ == tag@;
                            assert(names_a_closed(case.query, case.names, self.closed_unit_tags@[k]));
                            let digests = case.query.closed_unit_digests@;
                            let at = choose|at: int| 0 <= at < digests.len()
                                && (case.names.tag)((#[trigger] digests[at])@)@ == self.closed_unit_tags@[k]@;
                            let unit = choose|unit: Seq<u8>| #[trigger] rows[i].units.contains(unit) && (case.names.tag)(unit) == tag;
                            assert(case.rows[i].units.contains(unit));
                            assert(unit == digests[at]@);
                            assert(holds(digests, unit));
                        }
                        if out is SkipLabelClearance {
                            let label = row.label->0;
                            assert(rows[i].label == Some((case.stem)(label)));
                            assert(has_label(*page, index, (case.stem)(label)));
                            if keeps(case.query, places, row) {
                                assert(lists((case.query.labels->0).1@, label));
                                assert(cleared(self.clearance->0, (case.stem)(label)));
                            }
                        }
                    }
                }
            }
        }
        out
    }
}

/// Whether the labels of every page are salted with `salt`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == forall|i: int| 0 <= i < pages@.len() ==> (#[trigger] pages@[i]).salt@ == salt@,
))]
pub(super) fn of_one_salt(pages: &[IndexedPage], salt: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= pages@.len(), forall|i: int| 0 <= i < at ==> (#[trigger] pages@[i]).salt@ == salt@,
        decreases pages@.len() - at,
    ))]
    while at < pages.len() {
        if !matches!(compare(pages[at].salt.as_slice(), salt.as_slice()), Ordering::Equal) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(pages@[at as int].salt@ != salt@); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl IndexedZoneMaps {
    /// Whether a read passes over the page numbered `page`. `same` tells that the question was compiled for this
    /// directory. A question for another salt, and a page that the directory does not have, pass over nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires well_laid(self.lattice), clearance_well(*query), same ==> meant_for(*query, self.lattice),
        ensures
            out is MayMatch || (query.salt@ == self.maps.zone_map_salt@ && page < self.maps.pages@.len()
                && forall|case: Case|
                    #[trigger] at_hand(*query, self.maps.pages@[page as int], Some((&self.lattice, page)), case)
                    ==> keeps_none(case, self.maps.pages@[page as int].flags & 64u8 != 0)),
    ))]
    pub(super) fn judge(&self, page: usize, query: &CompiledZoneMapQuery, same: bool) -> ZoneMapDecision {
        if !matches!(compare(self.maps.zone_map_salt.as_slice(), query.salt.as_slice()), Ordering::Equal)
            || page >= self.maps.pages.len()
        {
            return ZoneMapDecision::MayMatch;
        }
        query.judge(&self.maps.pages[page], Some((&self.lattice, page)), same)
    }
}
