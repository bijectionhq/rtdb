//! Which version a search by time asks for next, and which version it answers.
//!
//! A search runs over one stretch of surviving versions ([`stretch`]). Their recorded times never go down, and those that no data
//! time reaches come first. The caller reads the recorded time of the version that [`LastSeen::next`] or [`FirstReached::next`]
//! names, tells it, and takes the answer once nothing more is asked for.

#![allow(unexpected_cfgs)]
#![allow(clippy::manual_map)] // The proof takes no closure.

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::time_span::{SurvivingSpan, TimeSearch, surviving_span};
#[cfg(verus_keep_ghost)]
use super::time_span::{chained, stretch, unbroken, while_undone};
use crate::basis::RestoreLink;

/// The versions, both ends included, among which the one that a search looks for still lies.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Candidates {
    pub(super) first: u64,
    pub(super) last: u64,
}

/// The search for the last version that `asked` has seen: the state that a read as of that instant shows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct LastSeen {
    pub(super) asked: Timestamp,
    /// `asked` has seen the first of them, and none after the last.
    pub(super) left: Candidates,
}

/// The search for the first version that reaches `asked`: the lowest one that a floor at that instant leaves readable.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct FirstReached {
    pub(super) asked: Timestamp,
    /// The answer of an earlier search. It changes which versions are asked for, never the answer.
    pub(super) hint: u64,
    /// The versions of which nothing is known yet.
    pub(super) open: Option<Candidates>,
    /// The lowest version that is known to reach `asked`.
    pub(super) found: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The recorded data time of a version of the observed line, as the fact reader answers it. `None` where no batch assigned one.
pub(super) uninterp spec fn recorded(version: u64) -> Option<Timestamp>;

pub(super) open spec fn seen(time: Option<Timestamp>, asked: Timestamp) -> bool { time matches Some(at) ==> at.0 <= asked.0 }

pub(super) open spec fn reaches(time: Option<Timestamp>, asked: Timestamp) -> bool { time matches Some(at) && at.0 >= asked.0 }

/// The recorded times from `first` to `last` never go down, and none is missing after the first that is there.
pub(super) open spec fn in_order(first: u64, last: u64) -> bool {
    forall|v: u64, w: u64| first <= v <= w <= last && (#[trigger] recorded(v)) is Some
        ==> (#[trigger] recorded(w)) is Some && recorded(v)->Some_0.0 <= recorded(w)->Some_0.0
}

/// What the log and the fact reader give, and what is not proved here. The restores are those of one line, newest first, each
/// with the instant of its commit, so no synthetic birth is among them. The first position has no data time. A restore
/// marker carries the time of its cap, which is not after its own commit. Times do not go down
/// where no restore lies between.
pub(super) open spec fn clocked(head: Version, restores: Seq<RestoreLink>) -> bool {
    &&& chained(restores)
    &&& recorded(0) is None
    &&& forall|i: int| 0 <= i < restores.len() ==> match (recorded((#[trigger] restores[i]).marker.0), restores[i].marker_commit) {
        (Some(time), Some(commit)) => time.0 <= commit.0,
        _ => true,
    }
    &&& forall|first: u64, last: u64| first <= last <= head.0 && #[trigger] unbroken(head, restores, first, last) ==> in_order(first, last)
}

/// `at` is the last version from `first` to `last` that `asked` has seen.
pub(super) open spec fn last_seen(first: u64, last: u64, asked: Timestamp, at: u64) -> bool {
    &&& first <= at <= last
    &&& seen(recorded(at), asked)
    &&& forall|w: u64| at < w <= last ==> !seen(#[trigger] recorded(w), asked)
}

/// `found` is the first version from `first` to `last` that reaches `asked`, or `None` where none does.
pub(super) open spec fn first_reached(first: u64, last: u64, asked: Timestamp, found: Option<Version>) -> bool {
    match found {
        Some(at) => first <= at.0 <= last && reaches(recorded(at.0), asked)
            && forall|w: u64| first <= w < at.0 ==> !reaches(#[trigger] recorded(w), asked),
        None => forall|w: u64| first <= w <= last ==> !reaches(#[trigger] recorded(w), asked),
    }
}

impl LastSeen {
    pub(super) open spec fn sound(self, first: u64, last: u64) -> bool {
        &&& first <= self.left.first <= self.left.last <= last
        &&& seen(recorded(self.left.first), self.asked)
        &&& forall|w: u64| self.left.last < w <= last ==> !seen(#[trigger] recorded(w), self.asked)
    }
}

impl FirstReached {
    pub(super) open spec fn sound(self, first: u64, last: u64) -> bool {
        &&& self.found matches Some(at) ==> first <= at <= last && reaches(recorded(at), self.asked)
        &&& match self.open {
            Some(open) => {
                &&& first <= open.first <= open.last <= last
                &&& forall|w: u64| first <= w < open.first ==> !reaches(#[trigger] recorded(w), self.asked)
                &&& match self.found { Some(at) => at == open.last + 1, None => open.last == last }
            },
            None => match self.found {
                Some(at) => forall|w: u64| first <= w < at ==> !reaches(#[trigger] recorded(w), self.asked),
                None => forall|w: u64| first <= w <= last ==> !reaches(#[trigger] recorded(w), self.asked),
            },
        }
    }

    pub(super) open spec fn unknown(self) -> int {
        match self.open { Some(open) => open.last - open.first + 1, None => 0 }
    }

    /// The search is over before it began. `asked` lies in what a restore undid, or it is the instant of a restore. The marker is then
    /// the first version from that instant on.
    pub(super) open spec fn at_a_marker(self, head: Version, restores: Seq<RestoreLink>) -> bool {
        &&& self.open is None
        &&& self.found matches Some(at) && exists|i: int| 0 <= i < restores.len() && (#[trigger] restores[i]).marker.0 == at
            && at <= head.0 && (while_undone(restores[i], self.asked) || restores[i].marker_commit == Some(self.asked))
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Candidates {
    /// The version to ask for in a search for the last one that a time has seen. Power-of-two steps keep the probes for a fixed
    /// pin stable as the head advances. None where one candidate is left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> self.last <= self.first,
            out matches Some(at) ==> self.first < at <= self.last,
    ))]
    pub(super) fn far(self) -> Option<u64> {
        if self.last <= self.first { return None; }
        let width = self.last - self.first;
        let mut step: u64 = 1;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant 1 <= step <= width,
            decreases width - step,
        ))]
        while step <= width / 2 {
            step *= 2;
        }
        Some(self.first + step)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.first <= self.last ==> self.first <= out <= self.last))]
    pub(super) fn middle(self) -> u64 {
        if self.last <= self.first { return self.first; }
        self.first + (self.last - self.first) / 2
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.first <= version <= self.last)))]
    pub(super) fn holds(self, version: u64) -> bool {
        self.first <= version && version <= self.last
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LastSeen {
    /// A search over the versions that stood around `asked`, or the restore that undid them. `head_time` is the recorded time of
    /// `head`. A head that `asked` has seen is the answer at once.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Ok(search) ==> search.asked == asked
                && (clocked(head, restores@) && head_time == recorded(head.0) ==> exists|first: Version, last: Version|
                    #[trigger] stretch(head, restores@, asked, first, last) && search.sound(first.0, last.0)),
            out matches Err(link) ==> while_undone(link, asked)
                && exists|i: int| 0 <= i < restores@.len() && link == #[trigger] restores@[i],
    ))]
    pub(super) fn begin(
        head: Version, asked: Timestamp, head_time: Option<Timestamp>, restores: &[RestoreLink],
    ) -> Result<Self, RestoreLink> {
        let SurvivingSpan { first, last, .. } = match surviving_span(head, asked, restores, TimeSearch::LastAtOrBefore) {
            Ok(span) => span,
            Err(link) => return Err(link),
        };
        let saw_head = last.0 == head.0 && match head_time { Some(time) => time.0 <= asked.0, None => true };
        Ok(Self { asked, left: Candidates { first: if saw_head { last.0 } else { first.0 }, last: last.0 } })
    }

    /// The version whose recorded time decides the next step. None where the search is over.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> self.left.last <= self.left.first,
            out matches Some(at) ==> self.left.first < at.0 <= self.left.last,
    ))]
    pub(super) fn next(self) -> Option<Version> {
        match self.left.far() { Some(at) => Some(Version(at)), None => None }
    }

    /// What is left once the recorded time of `at` is known.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.asked == self.asked,
            self.left.first < at.0 <= self.left.last ==> out.left.last - out.left.first < self.left.last - self.left.first,
            self.left.first < at.0 <= self.left.last && time == recorded(at.0) ==> forall|first: u64, last: u64|
                #[trigger] self.sound(first, last) && in_order(first, last) ==> out.sound(first, last),
    ))]
    pub(super) fn told(self, at: Version, time: Option<Timestamp>) -> Self {
        let seen = match time { Some(time) => time.0 <= self.asked.0, None => true };
        let left = if seen {
            Candidates { first: at.0, last: self.left.last }
        } else {
            Candidates { first: self.left.first, last: if at.0 == 0 { 0 } else { at.0 - 1 } }
        };
        Self { asked: self.asked, left }
    }

    /// The answer, once [`Self::next`] asks for nothing more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self.left.last <= self.left.first ==> forall|first: u64, last: u64|
            #[trigger] self.sound(first, last) ==> last_seen(first, last, self.asked, out.0),
    ))]
    pub(super) fn answer(self) -> Version {
        Version(self.left.first)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FirstReached {
    /// A search over the versions that stood around `asked`. It is over at once where a restore answers for that instant.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.asked == asked,
            clocked(head, restores@) ==> out.at_a_marker(head, restores@) || exists|first: Version, last: Version|
                #[trigger] stretch(head, restores@, asked, first, last) && out.sound(first.0, last.0),
    ))]
    pub(super) fn begin(head: Version, asked: Timestamp, restores: &[RestoreLink], hint: Version) -> Self {
        let hint = hint.0;
        let SurvivingSpan { first, last, marker_commit } = match surviving_span(head, asked, restores, TimeSearch::FirstAtOrAfter) {
            Ok(span) => span,
            Err(link) => return Self { asked, hint, open: None, found: Some(link.marker.0) },
        };
        let at_marker = match marker_commit { Some(commit) => commit.0 == asked.0, None => false };
        if at_marker { return Self { asked, hint, open: None, found: Some(first.0) }; }
        Self { asked, hint, open: Some(Candidates { first: first.0, last: last.0 }), found: None }
    }

    /// The version whose recorded time decides the next step. None where the search is over. The hint comes first and the version
    /// before it second, so a floor that did not move costs two looks.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is None <==> self.open is None,
            out matches Some(at) ==> self.open->Some_0.first <= self.open->Some_0.last
                ==> self.open->Some_0.first <= at.0 <= self.open->Some_0.last,
    ))]
    pub(super) fn next(self) -> Option<Version> {
        let Some(open) = self.open else { return None };
        if open.holds(self.hint) { return Some(Version(self.hint)); }
        let at_hint = match self.found { Some(at) => at == self.hint, None => false };
        Some(Version(if at_hint { open.last } else { open.middle() }))
    }

    /// What is left once the recorded time of `at` is known.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.asked == self.asked,
            self.open matches Some(open) ==> open.first <= at.0 <= open.last ==> {
                &&& out.unknown() < self.unknown()
                &&& time == recorded(at.0) ==> forall|first: u64, last: u64|
                    #[trigger] self.sound(first, last) && in_order(first, last) ==> out.sound(first, last)
            },
    ))]
    pub(super) fn told(self, at: Version, time: Option<Timestamp>) -> Self {
        let Some(open) = self.open else { return self };
        let reached = match time { Some(time) => time.0 >= self.asked.0, None => false };
        if reached {
            let below = if open.first < at.0 { Some(Candidates { first: open.first, last: at.0 - 1 }) } else { None };
            return Self { asked: self.asked, hint: self.hint, open: below, found: Some(at.0) };
        }
        let above = if at.0 < open.last { Some(Candidates { first: at.0 + 1, last: open.last }) } else { None };
        Self { asked: self.asked, hint: self.hint, open: above, found: self.found }
    }

    /// The answer, once [`Self::next`] asks for nothing more. None where no version reaches the time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (match self.found { Some(at) => Some(Version(at)), None => None }),
            self.open is None ==> forall|first: u64, last: u64|
                #[trigger] self.sound(first, last) ==> first_reached(first, last, self.asked, out),
    ))]
    pub(super) fn answer(self) -> Option<Version> {
        match self.found { Some(at) => Some(Version(at)), None => None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ASKED: Timestamp = Timestamp(100);

    /// Versions up to 1 have no time. Those from `edge` on have the time `after`, and the others the time `before`.
    fn time(at: Version, edge: u64, before: i64, after: i64) -> Option<Timestamp> {
        (at.0 > 1).then_some(Timestamp(if at.0 >= edge { after } else { before }))
    }

    #[test]
    fn both_searches_find_the_edge_wherever_it_lies() {
        for last in 0..40_u64 {
            for edge in 2..=last + 1 {
                let mut search = LastSeen::begin(Version(last), ASKED, time(Version(last), edge, 100, 101), &[]).unwrap();
                while let Some(at) = search.next() { search = search.told(at, time(at, edge, 100, 101)); }
                assert_eq!(search.answer(), Version(last.min(edge - 1)));
                for hint in 0..=last + 1 {
                    let mut search = FirstReached::begin(Version(last), ASKED, &[], Version(hint));
                    while let Some(at) = search.next() { search = search.told(at, time(at, edge, 99, 100)); }
                    assert_eq!(search.answer(), (edge <= last).then_some(Version(edge)), "{last} {hint}");
                }
            }
        }
    }

    #[test]
    fn a_hint_that_still_holds_costs_two_looks() {
        let mut search = FirstReached::begin(Version(1 << 40), ASKED, &[], Version(77));
        let mut looks = Vec::new();
        while let Some(at) = search.next() {
            looks.push(at.0);
            search = search.told(at, time(at, 77, 99, 100));
        }
        assert_eq!((looks, search.answer()), (vec![77, 76], Some(Version(77))));
    }

    #[test]
    fn a_far_probe_steps_by_a_power_of_two() {
        for (last, step) in [(1, 1), (2, 2), (3, 2), (4, 4), (7, 4), (u64::MAX, 1 << 63)] {
            assert_eq!(Candidates { first: 0, last }.far(), Some(step));
        }
        assert_eq!(Candidates { first: 5, last: 5 }.far(), None);
    }

    #[test]
    fn a_restore_answers_for_its_own_instant_and_for_what_it_undid() {
        let link = RestoreLink {
            cap: Version(3), cap_time: Some(Timestamp(50)), marker: Version(9), marker_commit: Some(ASKED),
        };
        let first = |asked| FirstReached::begin(Version(12), Timestamp(asked), &[link], Version(0));
        for asked in [51, 99, 100] {
            assert_eq!((first(asked).next(), first(asked).answer()), (None, Some(Version(9))), "at {asked}");
        }
        assert_eq!(LastSeen::begin(Version(12), Timestamp(99), None, &[link]).unwrap_err(), link);
        assert_eq!(LastSeen::begin(Version(12), ASKED, None, &[link]).unwrap().answer(), Version(12));
    }
}
