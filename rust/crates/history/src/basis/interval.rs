//! The same open version interval governs read admission, change feeds
//! and the position of an undone receipt. Only the local history needs
//! a marker's commit instant. A descendant inherits just the endpoints.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An authenticated restore on a database's version line.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RestoreLink {
    pub cap: Version,
    pub cap_time: Option<Timestamp>,
    pub marker: Version,
    /// An in-place Restore frame has a commit instant. A synthetic birth boundary has none.
    pub marker_commit: Option<Timestamp>,
}

/// The position and time a change feed returns to, and the marker it crosses.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct RestoreMark {
    pub position: u64,
    pub cap: Timestamp,
    pub at: u64,
}

/// Both the cap and the marker survive this restore.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct UndoneSpan {
    pub cap: u64,
    pub marker: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn covers(span: UndoneSpan, position: u64) -> bool {
    span.cap < position < span.marker
}

pub open spec fn clear(history: Seq<UndoneSpan>, position: u64, from: int) -> bool {
    forall|i: int| from <= i < history.len() ==> !covers(#[trigger] history[i], position)
}

pub open spec fn wins(history: Seq<UndoneSpan>, position: u64, i: int) -> bool {
    &&& 0 <= i < history.len()
    &&& covers(history[i], position)
    &&& clear(history, position, i + 1)
}

pub open spec fn projects<'a, E: 'a, Project: Fn(&'a E) -> UndoneSpan>(
    records: Seq<E>, project: Project, history: Seq<UndoneSpan>,
) -> bool {
    &&& records.len() == history.len()
    &&& forall|i: int| 0 <= i < records.len() ==> #[trigger] call_requires(project, (&records[i],))
    &&& forall|i: int, reply: UndoneSpan| 0 <= i < records.len()
        && #[trigger] call_ensures(project, (&records[i],), reply) ==> reply == history[i]
}

impl RestoreLink {
    pub open spec fn collectable(self, floor: Timestamp) -> bool {
        self.marker_commit matches Some(t) && t.0 <= floor.0
    }

    pub open spec fn canonical(self) -> bool {
        self.cap_time matches Some(cap) ==> self.cap.0 > 0 && cap.0 != i64::MIN
    }

    pub open spec fn record(self, named: Option<u64>) -> bool {
        &&& self.cap.0 < self.marker.0
        &&& self.canonical()
        &&& self.marker_commit matches Some(time) && i64::MIN < time.0 < i64::MAX
        &&& self.cap_time matches Some(cap) ==> cap.0 < self.marker_commit.unwrap().0
        &&& named matches Some(at) ==> 0 < at < self.marker.0
    }

    pub open spec fn successor(prior: Option<RestoreLink>, named: Option<u64>, next: RestoreLink) -> bool {
        &&& next.record(named)
        &&& match prior {
            None => named is None,
            Some(p) => {
                &&& named == Some(p.marker.0)
                &&& p.marker_commit is Some
                &&& p.marker_commit.unwrap().0 < next.marker_commit.unwrap().0
            },
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl UndoneSpan {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.cap < self.marker),
    ))]
    pub fn valid(self) -> bool {
        self.cap < self.marker
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == covers(self, position),
    ))]
    pub fn contains(self, position: u64) -> bool {
        self.cap < position && position < self.marker
    }

    /// Whether a history cut at `cut` can lack something that this restore undid. A cut below the cap was taken from a line
    /// that the restore left as it was.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (self.cap <= cut),
            !out ==> forall|p: u64| p <= cut ==> !covers(self, p),
    ))]
    pub fn reaches(self, cut: u64) -> bool {
        self.cap <= cut
    }

    /// The least position at or beyond this bound that survives the restore.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == if covers(self, position) { self.marker } else { position },
            position <= out && !covers(self, out),
            forall|p: u64| position <= p < out ==> covers(self, p),
    ))]
    pub fn advance(self, position: u64) -> u64 {
        if self.contains(position) { self.marker } else { position }
    }

    /// Partition disjoint, oldest-first intervals at a valid restore cap.
    /// A marker equal to the cap survives. An interval beginning at the
    /// cap is subsumed. A cap strictly inside an interval is unavailable.
    /// Each invocation examines the discarded suffix and at most one
    /// surviving interval.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            projects(records@, project, history@),
            forall|i: int| 0 <= i < history@.len()
                ==> (#[trigger] history@[i]).cap < history@[i].marker,
            forall|i: int, j: int| 0 <= i < j < history@.len()
                ==> (#[trigger] history@[i]).marker <= (#[trigger] history@[j]).cap,
        ensures
            out is Some <==> clear(history@, cap, 0),
            out matches Some(keep) ==> {
                &&& keep <= records@.len()
                &&& forall|i: int| 0 <= i < keep ==> (#[trigger] history@[i]).marker <= cap
                &&& forall|i: int| keep <= i < records@.len() ==> cap <= (#[trigger] history@[i]).cap
            },
    ))]
    pub fn retained_prefix<'a, E: 'a, Project: Fn(&'a E) -> Self>(
        records: &'a [E], cap: u64, project: Project,
        #[cfg(verus_keep_ghost)] history: Ghost<Seq<UndoneSpan>>,
    ) -> Option<usize> {
        let mut keep = records.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                keep <= records@.len(),
                projects(records@, project, history@),
                forall|i: int| keep <= i < records@.len() ==> cap <= (#[trigger] history@[i]).cap,
            ensures keep == 0 || history@[keep - 1].marker <= cap,
            decreases keep,
        ))]
        while keep > 0 {
            let older = project(&records[keep - 1]);
            if older.marker <= cap { break; }
            if older.cap < cap { return None; }
            keep -= 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < keep implies (#[trigger] history@[i]).marker <= cap by {
                assert(history@[keep - 1].marker <= cap);
            }
        }
        Some(keep)
    }

    /// Search oldest-first storage backwards. No ordering or nesting
    /// premise is needed to choose the last covering entry.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires projects(records@, project, history@),
        ensures
            out is None <==> clear(history@, position, 0),
            out is Some <==> (exists|i: int| #[trigger] wins(history@, position, i)),
            forall|i: int| #[trigger] wins(history@, position, i) ==> out == Some(&records@[i]),
    ))]
    pub fn newest<'a, E: 'a, Project: Fn(&'a E) -> Self>(
        records: &'a [E], position: u64, project: Project,
        #[cfg(verus_keep_ghost)] history: Ghost<Seq<UndoneSpan>>,
    ) -> Option<&'a E> {
        let mut i = records.len();
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= records@.len(),
                projects(records@, project, history@),
                clear(history@, position, i as int),
            decreases i,
        ))]
        while i > 0 {
            i -= 1;
            let record = &records[i];
            if project(record).contains(position) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(wins(history@, position, i as int)); }
                return Some(record);
            }
        }
        None
    }
}

impl RestoreMark {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (UndoneSpan { cap: self.position, marker: self.at }),
    ))]
    pub fn span(self) -> UndoneSpan {
        UndoneSpan { cap: self.position, marker: self.at }
    }

    /// Version zero has no data instant. Neither does an explicitly
    /// untimed cap, represented by the lower timestamp endpoint.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if self.position == 0 || self.cap.0 == i64::MIN { None } else { Some(self.cap.0) },
    ))]
    pub fn cap_time_micros(self) -> Option<i64> {
        if self.position > 0 && self.cap.0 != i64::MIN { Some(self.cap.0) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.cap.0 == self.position && out.marker.0 == self.at,
            out.marker_commit == marker_commit,
            out.cap_time == if self.position == 0 || self.cap.0 == i64::MIN { None } else { Some(self.cap) },
    ))]
    pub fn link(self, marker_commit: Option<Timestamp>) -> RestoreLink {
        let cap_time = match self.cap_time_micros() { Some(t) => Some(Timestamp(t)), None => None };
        RestoreLink { cap: Version(self.position), cap_time, marker: Version(self.at), marker_commit }
    }
}

impl RestoreLink {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (UndoneSpan { cap: self.cap.0, marker: self.marker.0 }),
    ))]
    pub fn span(self) -> UndoneSpan {
        UndoneSpan { cap: self.cap.0, marker: self.marker.0 }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.position == self.cap.0 && out.at == self.marker.0,
            out.cap == match self.cap_time { Some(t) => t, None => Timestamp(i64::MIN) },
    ))]
    pub fn mark(self) -> RestoreMark {
        let cap = match self.cap_time { Some(t) => t, None => Timestamp(i64::MIN) };
        RestoreMark { position: self.cap.0, cap, at: self.marker.0 }
    }

    /// Whether the history floor stands at or above the marker. No read reaches the versions this restore undid, and once the floor
    /// is here no read reaches the root that held them either, so the store may already have collected both. A boundary without a
    /// commit instant is never below the floor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == self.collectable(floor),
    ))]
    pub fn below_floor(self, floor: Timestamp) -> bool {
        match self.marker_commit { Some(time) => time.0 <= floor.0, None => false }
    }

    /// The frame opening and the compacted history must represent the
    /// same data instant. The marker itself needs an addressable commit
    /// strictly after any cap, even when the cap has no recorded time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> self.record(named),
            out is Some ==> out == self.marker_commit,
    ))]
    pub fn checked_time(self, named: Option<u64>) -> Option<Timestamp> {
        let time = self.marker_commit?;
        if time.0 == i64::MIN || time.0 == i64::MAX { return None; }
        if self.cap.0 >= self.marker.0 { return None; }
        if let Some(cap) = self.cap_time {
            if self.cap.0 == 0 || cap.0 == i64::MIN { return None; }
            if cap.0 >= time.0 { return None; }
        }
        if let Some(at) = named {
            if at == 0 || at >= self.marker.0 { return None; }
        }
        Some(time)
    }

    /// Both online installation and checkpoint reopening check this edge. A floor at or above this marker stands above the one
    /// before it too, so a reader going back over the chain may stop at the first marker below the floor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == Self::successor(prior, named, self),
            out ==> forall|p: Self, floor: Timestamp| prior == Some(p) && self.collectable(floor)
                ==> #[trigger] p.collectable(floor),
    ))]
    pub fn follows(self, prior: Option<Self>, named: Option<u64>) -> bool {
        let Some(time) = self.checked_time(named) else { return false };
        match (prior, named) {
            (None, None) => true,
            (Some(p), Some(at)) => {
                let Some(start) = p.marker_commit else { return false };
                at == p.marker.0 && start.0 < time.0
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{RestoreMark, Timestamp, UndoneSpan};

    #[test]
    fn only_addressable_commits_order_a_restore_after_its_predecessor() {
        let marker = |at, time| RestoreMark {
            position: at - 1, at, cap: Timestamp(i64::MIN),
        }.link(Some(Timestamp(time)));
        let first = marker(1, i64::MIN + 1);
        assert!(first.follows(None, None));
        assert!(!marker(1, i64::MIN).follows(None, None));
        assert!(!marker(2, i64::MIN + 1).follows(Some(first), Some(1)));
        let final_marker = marker(2, i64::MAX - 1);
        assert!(final_marker.follows(Some(first), Some(1)));
        assert!(!marker(3, i64::MAX).follows(Some(final_marker), Some(2)));
        assert_eq!(final_marker.checked_time(Some(0)), None);
        assert_eq!(final_marker.checked_time(Some(2)), None);
    }

    #[test]
    fn a_restore_is_below_the_floor_once_the_floor_reaches_its_marker() {
        let mark = RestoreMark { position: 3, at: 9, cap: Timestamp(300) };
        let link = mark.link(Some(Timestamp(900)));
        assert!(!link.below_floor(Timestamp(300)), "the root before the marker still answers reads at the cap");
        assert!(!link.below_floor(Timestamp(899)));
        assert!(link.below_floor(Timestamp(900)));
        assert!(!mark.link(None).below_floor(Timestamp(i64::MAX)), "a boundary without an instant is never collected by time");
    }

    #[test]
    fn retained_prefix_uses_open_intervals_at_both_sides_of_a_shared_endpoint() {
        let spans = [
            UndoneSpan { cap: 2, marker: 4 },
            UndoneSpan { cap: 4, marker: 7 },
            UndoneSpan { cap: 9, marker: 10 },
        ];
        let keep = |cap| UndoneSpan::retained_prefix(&spans, cap, |span| *span);
        assert_eq!(keep(0), Some(0));
        assert_eq!(keep(2), Some(0));
        assert_eq!(keep(3), None);
        assert_eq!(keep(4), Some(1));
        assert_eq!(keep(6), None);
        assert_eq!(keep(7), Some(2));
        assert_eq!(keep(9), Some(2));
        assert_eq!(keep(10), Some(3));
    }

    #[test]
    fn nested_and_adjacent_markers_preserve_both_endpoints() {
        let spans = [
            UndoneSpan { cap: 2, marker: 4 },
            UndoneSpan { cap: 1, marker: 5 },
            UndoneSpan { cap: 5, marker: 6 },
        ];
        let newest = |position| UndoneSpan::newest(&spans, position, |span| *span);
        assert_eq!(newest(1), None);
        assert_eq!(newest(3), Some(&spans[1]));
        assert_eq!(newest(4), Some(&spans[1]));
        assert_eq!(newest(5), None);
        assert_eq!(newest(6), None);
    }

    #[test]
    fn a_genesis_cap_loses_its_instant_but_keeps_its_marker() {
        let first = RestoreMark { position: 0, cap: Timestamp(10), at: 1 }.link(Some(Timestamp(20)));
        let next = RestoreMark { position: 1, cap: Timestamp(20), at: 2 };
        assert_eq!(first.mark().cap_time_micros(), None);
        assert!(first.follows(None, None));
        assert!(next.link(Some(Timestamp(21))).follows(Some(first), Some(1)));
        assert!(!next.link(Some(Timestamp(20))).follows(Some(first), Some(1)));
        assert!(!next.link(Some(Timestamp(21))).follows(Some(first), None));
    }
}
