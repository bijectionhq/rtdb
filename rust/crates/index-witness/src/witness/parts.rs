//! The parts of a read's footprint, and what a change to one of them leaves alone.
//!
//! A part keeps the ranges that the read took, the label epochs that it summed and the instant that it judged expiry at. The
//! answer of a held read and its live matcher share those: turning one into the other changes only how the part is judged.
//! The `answer_footprint` area sets `answer_footprint_model` to check the contracts with opaque payloads.
//! Ordinary builds and Cargo Verus use the payloads and serializers of the full crate.

#![allow(unexpected_cfgs)]

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_index::section::SectionKey;
use rtdb_text_epochs::epochs::TextEpochs;
use rtdb_value::{error::Result, timestamp::Timestamp};
#[cfg(not(answer_footprint_model))]
use serde::{Deserialize, Serialize};

use super::{MembershipRange, TotalFrame, TotalTime};
use crate::footprint::Footprint;

#[cfg(all(verus_keep_ghost, answer_footprint_model))]
use vstd::prelude::*;

/// The signed-section dependencies of one read.
#[cfg_attr(not(answer_footprint_model), derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize))]
pub struct DerivedFootprint<A> {
    pub(super) projections: Vec<ProjectionFootprint<A>>,
    pub(super) total_time: Option<TotalTime>,
    /// The instant that a place selection judged expiry at, where it is later than the cut.
    /// It stands in the filter of the recorded answer, and whoever opens the answer for a live reader sets it here.
    #[cfg_attr(not(answer_footprint_model), serde(skip))]
    pub(super) selection_live_at: Option<Timestamp>,
}

#[cfg_attr(not(answer_footprint_model), derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize))]
pub struct ProjectionFootprint<A> {
    pub sections: Arc<Sections<A>>,
    pub keys: Arc<Footprint>,
    pub epochs: Arc<TextEpochs>,
    /// The instant the read judged expiry at, where it is later than the cut.
    pub live_at: Option<Timestamp>,
}

#[cfg_attr(not(answer_footprint_model), derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize))]
pub enum Sections<A> {
    /// The ranges themselves delimit the selection of places.
    OrderedRanges(SectionKey),
    /// Each partition contributes only its own places to the combined statistics.
    Partitioned(BTreeMap<SectionKey, BTreeSet<Vec<u8>>>),
    /// The ranges and input projection are also the arithmetic domain of a summary answer.
    Summary(SectionKey, A),
    Membership(MembershipRange),
    /// The caller checks admitted row histories for these places.
    Rows { places: BTreeSet<Vec<u8>>, expiry: Option<Timestamp> },
    /// Exact vector ranges whose answer never consults a learned router or calibration.
    ExactVector(SectionKey),
}

#[cfg(all(verus_keep_ghost, answer_footprint_model))]
verus! {

impl<A> Sections<A> {
    /// The one section whose key ranges the part holds.
    pub open spec fn ranges_of(self) -> Option<SectionKey> {
        match self {
            Sections::OrderedRanges(key) | Sections::ExactVector(key) | Sections::Summary(key, _) => Some(key),
            _ => None,
        }
    }
}

impl<A> ProjectionFootprint<A> {
    /// The part that a value matcher over `section` can go on.
    pub open spec fn ranges_over(self, section: SectionKey) -> bool {
        *self.sections matches Sections::OrderedRanges(key) && key.names() == section.names()
    }

    /// The same ranges, epochs and instant.
    pub open spec fn reads_as(self, other: Self) -> bool {
        self.keys == other.keys && self.epochs == other.epochs && self.live_at == other.live_at
    }

    /// This part of an answer that is compared by its digest. Only the values of a summary are gone.
    pub open spec fn answers(self, live: Self) -> bool {
        &&& self.reads_as(live)
        &&& match *live.sections {
            Sections::Summary(key, _) => *self.sections == Sections::<A>::OrderedRanges(key),
            _ => self.sections == live.sections,
        }
    }

    /// This part, judged at `instant`. The grants of a registry were read at the cut.
    pub open spec fn judged(self, before: Self, instant: Timestamp) -> bool {
        &&& self.sections == before.sections && self.keys == before.keys && self.epochs == before.epochs
        &&& self.live_at == if *before.sections is Membership { before.live_at } else { Some(instant) }
    }
}

/// The first part whose rows came from their histories.
pub open spec fn first_rowed<A>(parts: Seq<ProjectionFootprint<A>>, i: int) -> bool {
    &&& 0 <= i < parts.len() && *parts[i].sections is Rows
    &&& forall|j: int| 0 <= j < i ==> !(*(#[trigger] parts[j]).sections is Rows)
}

pub open spec fn none_rowed<A>(parts: Seq<ProjectionFootprint<A>>) -> bool {
    forall|i: int| 0 <= i < parts.len() ==> !(*(#[trigger] parts[i]).sections is Rows)
}

pub open spec fn first_summed<A>(parts: Seq<ProjectionFootprint<A>>, i: int) -> bool {
    &&& 0 <= i < parts.len() && *parts[i].sections is Summary
    &&& forall|j: int| 0 <= j < i ==> !(*(#[trigger] parts[j]).sections is Summary)
}

pub open spec fn none_summed<A>(parts: Seq<ProjectionFootprint<A>>) -> bool {
    forall|i: int| 0 <= i < parts.len() ==> !(*(#[trigger] parts[i]).sections is Summary)
}

/// `at` is the one part that a value matcher over `section` can go on.
pub open spec fn only_ranges<A>(parts: Seq<ProjectionFootprint<A>>, section: SectionKey, at: int) -> bool {
    &&& 0 <= at < parts.len() && parts[at].ranges_over(section)
    &&& forall|i: int| 0 <= i < parts.len() && i != at ==> !(#[trigger] parts[i]).ranges_over(section)
}

/// `after` is `before` with the matcher of `summary` on its part `at`.
pub open spec fn matched_at<A>(
    before: Seq<ProjectionFootprint<A>>, after: Seq<ProjectionFootprint<A>>, at: int, section: SectionKey, summary: A,
) -> bool {
    &&& after.len() == before.len() && 0 <= at < before.len()
    &&& *after[at].sections == Sections::Summary(section, summary) && after[at].reads_as(before[at])
    &&& forall|i: int| 0 <= i < before.len() && i != at ==> #[trigger] after[i] == before[i]
}

impl<A> DerivedFootprint<A> {
    pub closed spec fn parts(self) -> Seq<ProjectionFootprint<A>> { self.projections@ }

    pub closed spec fn clock(self) -> Option<TotalTime> { self.total_time }

    pub closed spec fn selected_at(self) -> Option<Timestamp> { self.selection_live_at }

    pub open spec fn judged_at(self, before: Self, instant: Timestamp) -> bool {
        &&& self.parts().len() == before.parts().len()
        &&& forall|i: int| 0 <= i < before.parts().len() ==> (#[trigger] self.parts()[i]).judged(before.parts()[i], instant)
        &&& self.selected_at() == if before.parts().len() == 0 { Some(instant) } else { before.selected_at() }
        &&& self.clock() == before.clock()
    }
}

} // verus!

/// The first of the instants at which the parts of one section were judged. A part without one was judged at the cut, which is
/// earlier than all of them.
#[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
    out is None ==> instants@.len() == 0 || exists|i: int| 0 <= i < instants@.len() && #[trigger] instants@[i] is None,
    out matches Some(first) ==> {
        &&& instants@.contains(Some(first))
        &&& forall|i: int| 0 <= i < instants@.len() ==> (#[trigger] instants@[i] matches Some(at) && first.0 <= at.0)
    },
))]
pub(super) fn earliest(instants: &[Option<Timestamp>]) -> Option<Timestamp> {
    if instants.is_empty() { return None; }
    let mut first = instants[0]?;
    let mut i: usize = 1;
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(
        invariant
            1 <= i <= instants@.len(), instants@.contains(Some(first)),
            forall|j: int| 0 <= j < i ==> (#[trigger] instants@[j] matches Some(at) && first.0 <= at.0),
        decreases instants@.len() - i,
    ))]
    while i < instants.len() {
        let at = instants[i]?;
        #[cfg(all(verus_keep_ghost, answer_footprint_model))]
        proof! { assert(instants@[i as int] == Some(at)); }
        if at.0 < first.0 { first = at; }
        i += 1;
    }
    Some(first)
}

/// A direct answer or the exact payload whose lookup remains to be made.
pub(super) enum SectionLookup<'a> {
    Matched(bool),
    Registry(&'a MembershipRange),
    Partitions(&'a BTreeMap<SectionKey, BTreeSet<Vec<u8>>>),
}

#[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_verify)]
impl<A> Sections<A> {
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        match *self {
            Sections::OrderedRanges(key) | Sections::ExactVector(key) | Sections::Summary(key, _) =>
                out == SectionLookup::Matched(key.names() == section.names()),
            Sections::Membership(m) => out matches SectionLookup::Registry(r) && *r == m,
            Sections::Partitioned(p) => out matches SectionLookup::Partitions(map) && *map == p,
            Sections::Rows { .. } => out == SectionLookup::Matched(false),
        },
    ))]
    pub(super) fn section_lookup(&self, section: &SectionKey) -> SectionLookup<'_> {
        match self {
            Self::OrderedRanges(key) | Self::ExactVector(key) | Self::Summary(key, _) =>
                SectionLookup::Matched(key.same(section)),
            Self::Membership(membership) => SectionLookup::Registry(membership),
            Self::Partitioned(partitions) => SectionLookup::Partitions(partitions),
            Self::Rows { .. } => SectionLookup::Matched(false),
        }
    }

    /// Whether wider ranges only judge the read more often. The ranges of a summary are the domain of its arithmetic, and
    /// those of a registry name its grants.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out == !(*self is Summary || *self is Membership || *self is Rows),
    ))]
    pub fn allows_coalescing(&self) -> bool {
        matches!(self, Self::OrderedRanges(_) | Self::ExactVector(_) | Self::Partitioned(_))
    }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out == (*self matches Sections::OrderedRanges(key) && key.names() == section.names()),
    ))]
    fn orders(&self, section: &SectionKey) -> bool {
        match self {
            Self::OrderedRanges(key) => key.same(section),
            _ => false,
        }
    }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        (out is Some) == (self.ranges_of() is Some), out matches Some(key) ==> self.ranges_of() == Some(*key),
    ))]
    pub(super) fn ranged(&self) -> Option<&SectionKey> {
        match self {
            Self::OrderedRanges(key) | Self::ExactVector(key) | Self::Summary(key, _) => Some(key),
            _ => None,
        }
    }

    /// Ordered reads watch for router activation even when no router was active at the cut.
    /// Exact vector reads skip router changes even when they watch the same data ranges.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        (out is Some) == (*self is OrderedRanges),
        out matches Some(key) ==> *self == Sections::<A>::OrderedRanges(*key),
    ))]
    pub(super) fn router_section(&self) -> Option<&SectionKey> {
        match self {
            Self::OrderedRanges(key) => Some(key),
            Self::ExactVector(_) | Self::Partitioned(_) | Self::Rows { .. }
            | Self::Membership(_) | Self::Summary(..) => None,
        }
    }

    /// The rows that a commit keeps in this part without their entries. They were counted for one section, and a part over
    /// another one, or over another generation of the same index, has none of them.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out == (match (kept, self.ranges_of()) {
            (Some((section, rows)), Some(key)) => if key.names() == section.names() { rows } else { 0 },
            _ => 0,
        }),
    ))]
    pub(super) fn kept_rows(&self, kept: Option<(&SectionKey, i128)>) -> i128 {
        match (kept, self.ranged()) {
            (Some((section, rows)), Some(key)) => if key.same(section) { rows } else { 0 },
            _ => 0,
        }
    }

    /// The summary that a live reader folds each commit into. A guard, and a part without a summary, judge the candidate keys.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out matches Some(summary) ==> live && (*self matches Sections::Summary(_, held) && *summary == held),
        out is None ==> !live || !(*self is Summary),
    ))]
    pub(super) fn folded(&self, live: bool) -> Option<&A> {
        match self {
            Self::Summary(_, summary) if live => Some(summary),
            _ => None,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_verify)]
impl<A> DerivedFootprint<A> {
    /// An answer evaluated from row histories instead of a signed section.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out.parts().len() == 0, out.clock() is None, out.selected_at() is None,
    ))]
    pub fn place_selection() -> Self {
        Self { projections: Vec::new(), total_time: None, selection_live_at: None }
    }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures out == (self.parts().len() == 0)))]
    pub fn is_place_selection(&self) -> bool { self.projections.is_empty() }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out.clock() == Some(total_time), out.parts() == self.parts(), out.selected_at() == self.selected_at(),
    ))]
    pub fn with_total_time(mut self, total_time: TotalTime) -> Self {
        self.total_time = Some(total_time);
        self
    }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures out == self.clock()))]
    pub fn total_time(&self) -> Option<TotalTime> { self.total_time }

    /// A captured frame takes precedence over the section's expiry instant, even after restoration.
    /// Only a captured frame can move with valid time.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out =>
        requires self.clock() is None ==> call_requires(section_time, ()),
        ensures
            self.clock() matches Some(time) ==> out == time.frame,
            self.clock() is None ==> {
                &&& !out.moving_valid_time
                &&& (call_ensures(section_time, (), Some(out.live_at))
                    || (call_ensures(section_time, (), None::<Timestamp>) && out.live_at == cut))
            },
    ))]
    pub(super) fn evaluation_frame<F: FnOnce() -> Option<Timestamp>>(&self, cut: Timestamp, section_time: F) -> TotalFrame {
        if let Some(time) = self.total_time() { return time.frame; }
        let live_at = match section_time() {
            Some(instant) => instant,
            None => cut,
        };
        TotalFrame { live_at, moving_valid_time: false }
    }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out matches Some(i) ==> first_rowed(self.parts(), i as int),
        out is None ==> none_rowed(self.parts()),
    ))]
    fn first_rows(&self) -> Option<usize> {
        let mut i: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(
            invariant
                i <= self.projections@.len(),
                forall|j: int| 0 <= j < i ==> !(*(#[trigger] self.projections@[j]).sections is Rows),
            decreases self.projections@.len() - i,
        ))]
        while i < self.projections.len() {
            if matches!(&*self.projections[i].sections, Sections::Rows { .. }) { return Some(i); }
            i += 1;
        }
        None
    }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out matches Some(i) ==> first_summed(self.parts(), i as int),
        out is None ==> none_summed(self.parts()),
    ))]
    fn first_summary(&self) -> Option<usize> {
        let mut i: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(
            invariant
                i <= self.projections@.len(),
                forall|j: int| 0 <= j < i ==> !(*(#[trigger] self.projections@[j]).sections is Summary),
            decreases self.projections@.len() - i,
        ))]
        while i < self.projections.len() {
            if matches!(&*self.projections[i].sections, Sections::Summary(..)) { return Some(i); }
            i += 1;
        }
        None
    }

    /// The places whose row histories the read took, with the first expiry among those rows.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out is None ==> none_rowed(self.parts()),
        out matches Some(taken) ==> exists|i: int| #[trigger] first_rowed(self.parts(), i)
            && *self.parts()[i].sections == (Sections::<A>::Rows { places: *taken.0, expiry: taken.1 }),
    ))]
    pub fn row_scope(&self) -> Option<(&BTreeSet<Vec<u8>>, Option<Timestamp>)> {
        let i = self.first_rows()?;
        match &*self.projections[i].sections {
            Sections::Rows { places, expiry } => {
                #[cfg(all(verus_keep_ghost, answer_footprint_model))]
                proof! { assert(first_rowed(self.parts(), i as int)); }
                Some((places, *expiry))
            }
            _ => None,
        }
    }

    /// An answer guard compares a digest after a candidate change. It needs the ranges and clocks,
    /// while live summary inputs belong to the separate subscription witness.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out.parts().len() == self.parts().len(), none_summed(out.parts()),
        forall|i: int| 0 <= i < self.parts().len() ==> (#[trigger] out.parts()[i]).answers(self.parts()[i]),
        out.clock() == self.clock(), out.selected_at() == self.selected_at(),
    ))]
    pub fn into_answer_ranges(mut self) -> Self {
        #[cfg(all(verus_keep_ghost, answer_footprint_model))]
        proof_decl! { let ghost live = self; }
        let count = self.projections.len();
        let mut i: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(
            invariant
                i <= count, count == live.projections@.len(), self.projections@.len() == count,
                self.total_time == live.total_time, self.selection_live_at == live.selection_live_at,
                forall|j: int| 0 <= j < i ==> (#[trigger] self.projections@[j]).answers(live.projections@[j]),
                forall|j: int| i <= j < count ==> #[trigger] self.projections@[j] == live.projections@[j],
            decreases count - i,
        ))]
        while i < count {
            let projection = &mut self.projections[i];
            if let Sections::Summary(section, _) = &*projection.sections {
                projection.sections = Arc::new(Sections::OrderedRanges(section.clone()));
            }
            i += 1;
        }
        self
    }

    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out is None ==> none_summed(self.parts()),
        out matches Some(live) ==> exists|i: int| #[trigger] first_summed(self.parts(), i)
            && *self.parts()[i].sections == Sections::Summary(*live.0, *live.1),
    ))]
    pub fn live_summary(&self) -> Option<(&SectionKey, &A)> {
        let (section, summary, _) = self.summary_projection()?;
        Some((section, summary))
    }

    /// The section of the first live summary, even when other projections precede it.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out is None ==> none_summed(self.parts()),
        out matches Some(section) ==> exists|i: int| #[trigger] first_summed(self.parts(), i)
            && (*self.parts()[i].sections matches Sections::Summary(key, _) && key == *section),
    ))]
    pub fn summary_section(&self) -> Option<&SectionKey> {
        let (section, _) = self.live_summary()?;
        Some(section)
    }

    /// The clock and kept counts use the same section and ranges as the first live summary.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out is None ==> none_summed(self.parts()),
        out matches Some(live) ==> exists|i: int| #[trigger] first_summed(self.parts(), i)
            && *self.parts()[i].sections == Sections::Summary(*live.0, *live.1)
            && self.parts()[i].keys == *live.2,
    ))]
    pub(super) fn summary_projection(&self) -> Option<(&SectionKey, &A, &Arc<Footprint>)> {
        let i = self.first_summary()?;
        match &*self.projections[i].sections {
            Sections::Summary(section, summary) => {
                #[cfg(all(verus_keep_ghost, answer_footprint_model))]
                proof! { assert(first_summed(self.parts(), i as int)); }
                Some((section, summary, &self.projections[i].keys))
            }
            _ => None,
        }
    }

    /// Restore the value matcher on the exact ranges already authenticated by the held answer.
    /// It is refused where no part, or more than one, has ranges over the section.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out is Err ==> *final(self) == *old(self) && forall|at: int| !only_ranges(old(self).parts(), section, at),
        out is Ok ==> exists|at: int| #[trigger] only_ranges(old(self).parts(), section, at)
            && matched_at(old(self).parts(), final(self).parts(), at, section, summary),
        final(self).clock() == old(self).clock(), final(self).selected_at() == old(self).selected_at(),
    ))]
    pub fn restore_live_summary(&mut self, section: SectionKey, summary: A) -> Result<()> {
        let mut selected: Option<usize> = None;
        let mut i: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(
            invariant
                *self == *old(self), i <= self.projections@.len(),
                selected matches Some(at) ==> at < i && self.projections@[at as int].ranges_over(section),
                forall|j: int| 0 <= j < i && selected != Some(j as usize)
                    ==> !(#[trigger] self.projections@[j]).ranges_over(section),
            decreases self.projections@.len() - i,
        ))]
        while i < self.projections.len() {
            if self.projections[i].sections.orders(&section) {
                if selected.is_some() {
                    #[cfg(all(verus_keep_ghost, answer_footprint_model))]
                    proof! {
                        let (parts, first) = (self.parts(), selected->0 as int);
                        assert(parts[first].ranges_over(section) && parts[i as int].ranges_over(section));
                        assert forall|at: int| !only_ranges(parts, section, at) by {
                            if only_ranges(parts, section, at) { assert(at == first && at == i as int); }
                        }
                    }
                    return Err(super::refused());
                }
                selected = Some(i);
            }
            i += 1;
        }
        let Some(at) = selected else {
            #[cfg(all(verus_keep_ghost, answer_footprint_model))]
            proof! {
                assert forall|at: int| !only_ranges(self.parts(), section, at) by {
                    if 0 <= at < self.parts().len() { assert(!self.projections@[at].ranges_over(section)); }
                }
            }
            return Err(super::refused());
        };
        #[cfg(all(verus_keep_ghost, answer_footprint_model))]
        proof! {
            assert forall|j: int| 0 <= j < self.parts().len() && j != at as int
                implies !(#[trigger] self.parts()[j]).ranges_over(section) by {
                assert(selected != Some(j as usize));
                assert(!self.projections@[j].ranges_over(section));
            }
            assert(only_ranges(old(self).parts(), section, at as int));
        }
        let projection = &mut self.projections[at];
        projection.sections = Arc::new(Sections::Summary(section, summary));
        Ok(())
    }

    /// Records that the read judged the rows of its own table at `instant`, after its cut.
    /// It read the grants of a registry at the cut.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(
        ensures final(self).judged_at(*old(self), instant),
    ))]
    pub fn set_live_at(&mut self, instant: Timestamp) {
        let count = self.projections.len();
        if count == 0 { self.selection_live_at = Some(instant); }
        let mut i: usize = 0;
        #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(
            invariant
                i <= count, count == old(self).projections@.len(), self.projections@.len() == count,
                self.total_time == old(self).total_time,
                self.selection_live_at == if count == 0 { Some(instant) } else { old(self).selection_live_at },
                forall|j: int| 0 <= j < i ==> (#[trigger] self.projections@[j]).judged(old(self).projections@[j], instant),
                forall|j: int| i <= j < count ==> #[trigger] self.projections@[j] == old(self).projections@[j],
            decreases count - i,
        ))]
        while i < count {
            let projection = &mut self.projections[i];
            if !matches!(&*projection.sections, Sections::Membership(_)) { projection.live_at = Some(instant); }
            i += 1;
        }
    }

    /// This footprint of a read that judged expiry at `instant`, after its cut.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures
        out.judged_at(self, instant),
    ))]
    pub fn with_live_at(mut self, instant: Timestamp) -> Self {
        self.set_live_at(instant);
        self
    }

    /// The instant at which a read that took its rows from their histories judged expiry, where it is later than the cut.
    #[cfg_attr(all(verus_keep_ghost, answer_footprint_model), verus_spec(out => ensures ({
        ||| self.parts().len() == 0 && out == self.selected_at()
        ||| self.parts().len() > 0 && none_rowed(self.parts()) && out is None
        ||| exists|i: int| #[trigger] first_rowed(self.parts(), i) && out == self.parts()[i].live_at
    })))]
    pub fn rows_live_at(&self) -> Option<Timestamp> {
        if self.is_place_selection() { return self.selection_live_at; }
        let i = self.first_rows()?;
        #[cfg(all(verus_keep_ghost, answer_footprint_model))]
        proof! { assert(first_rowed(self.parts(), i as int)); }
        self.projections[i].live_at
    }
}
