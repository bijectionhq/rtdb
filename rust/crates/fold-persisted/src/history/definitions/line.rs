//! Which definitions of a table a read can still resolve to, and which of its rows a drop hides from every such read.
//!
//! The lines are oldest first. A read takes the newest definition set at or before it, by its time or by its position.
//! Verus area `definition_line`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One definition of a table, as a read places itself on the line.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Line {
    pub(crate) position: u64,
    /// `None` for a definition folded before definitions carried their time. It is older than every timed one.
    pub(crate) set: Option<i64>,
    /// The version from which on this definition shows rows.
    pub(crate) generation: u64,
    pub(crate) dropped: bool,
}

/// What a read names to find its definition: an instant, or a version of the database.
#[derive(Clone, Copy)]
pub(crate) enum Asked {
    Time(i64),
    Position(u64),
}

#[cfg(verus_keep_ghost)]
verus! {

impl Line {
    pub(crate) open spec fn is_set_by(self, time: i64) -> bool { self.set matches Some(set) ==> set <= time }

    /// A read that resolves to this definition shows a row written at `version`.
    pub(crate) open spec fn shows_row(self, version: u64) -> bool { !self.dropped && self.generation <= version }

    pub(crate) open spec fn is_over(self, floor: i64) -> bool { self.set matches Some(set) && set < floor }
}

/// A read at `time` resolves to definition `k`.
pub(crate) open spec fn shown_at(lines: Seq<Line>, time: i64, k: int) -> bool {
    &&& 0 <= k < lines.len()
    &&& lines[k].is_set_by(time)
    &&& forall|j: int| k < j < lines.len() ==> !(#[trigger] lines[j]).is_set_by(time)
}

/// A read at `position` resolves to definition `k`.
pub(crate) open spec fn shown_to(lines: Seq<Line>, position: u64, k: int) -> bool {
    &&& 0 <= k < lines.len()
    &&& lines[k].position <= position
    &&& forall|j: int| k < j < lines.len() ==> position < (#[trigger] lines[j]).position
}

impl Asked {
    pub(crate) open spec fn has_reached(self, line: Line) -> bool {
        match self {
            Asked::Time(time) => line.is_set_by(time),
            Asked::Position(position) => line.position <= position,
        }
    }

    pub(crate) open spec fn resolves(self, lines: Seq<Line>, k: int) -> bool {
        match self {
            Asked::Time(time) => shown_at(lines, time, k),
            Asked::Position(position) => shown_to(lines, position, k),
        }
    }
}

pub(crate) open spec fn placed<'a, E: 'a, Place: Fn(&'a E) -> Line>(defined: Seq<E>, place: Place, lines: Seq<Line>) -> bool {
    &&& defined.len() == lines.len()
    &&& forall|i: int| 0 <= i < defined.len() ==> #[trigger] call_requires(place, (&defined[i],))
    &&& forall|i: int, line: Line| 0 <= i < defined.len()
        && #[trigger] call_ensures(place, (&defined[i],), line) ==> line == lines[i]
}

/// A version at or after `floor` lies behind every definition that was set before the floor.
pub(crate) open spec fn is_behind(lines: Seq<Line>, floor: i64, position: u64) -> bool {
    forall|j: int| 0 <= j < lines.len() && (#[trigger] lines[j]).is_over(floor) ==> lines[j].position <= position
}

/// Every read at or after `floor` resolves to definition `least` or a newer one.
pub(crate) open spec fn resolves_from(lines: Seq<Line>, floor: i64, least: int) -> bool {
    &&& forall|time: i64, k: int| floor <= time && #[trigger] shown_at(lines, time, k) ==> least <= k
    &&& forall|position: u64, k: int| is_behind(lines, floor, position) && #[trigger] shown_to(lines, position, k)
            ==> least <= k
}

/// No later definition shows older rows.
pub(crate) open spec fn rising(lines: Seq<Line>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < lines.len()
        ==> (#[trigger] lines[i]).generation <= (#[trigger] lines[j]).generation
}

/// Definition `k` shows no row below `bound`.
pub(crate) open spec fn hides(lines: Seq<Line>, k: int, bound: u64) -> bool {
    lines[k].dropped || bound <= lines[k].generation
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Line {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.is_set_by(time)))]
    pub(crate) fn set_by(self, time: i64) -> bool {
        match self.set { Some(set) => set <= time, None => true }
    }

    /// Whether every version at or after `floor` is newer than this definition. One set at the floor itself is not over:
    /// an earlier version can have the same time.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.is_over(floor)))]
    fn over(self, floor: i64) -> bool {
        match self.set { Some(set) => set < floor, None => false }
    }

    /// Whether a read at `position` has reached this definition. It resolves to no other.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == Asked::Position(position).has_reached(self),
        forall|lines: Seq<Line>, k: int| #[trigger] shown_to(lines, position, k) && lines[k] == self ==> out,
    ))]
    pub(crate) fn reached_by(self, position: u64) -> bool {
        self.position <= position
    }

    /// The version from which on a read that resolves to this definition shows rows. The last version, which no row has,
    /// while the name is dropped.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.dropped ==> out == u64::MAX,
        forall|version: u64| version < u64::MAX ==> (out <= version <==> #[trigger] self.shows_row(version)),
    ))]
    pub(crate) fn rows_from(self) -> u64 {
        if self.dropped { u64::MAX } else { self.generation }
    }

    /// Whether a read that resolves to this definition shows a row written at `version`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.shows_row(version)))]
    pub(crate) fn shows(self, version: u64) -> bool {
        !self.dropped && self.generation <= version
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Asked {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has_reached(line)))]
    fn reached(self, line: Line) -> bool {
        match self {
            Asked::Time(time) => line.set_by(time),
            Asked::Position(position) => line.reached_by(position),
        }
    }
}

/// The definition that a read resolves to: the newest one that it has reached. Of the definitions that one commit set, the
/// last one counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < defined@.len() ==> #[trigger] call_requires(place, (&defined@[i],)),
    ensures
        out matches Some(found) ==> call_requires(place, (found,)),
        forall|lines: Seq<Line>| #[trigger] placed(defined@, place, lines) ==> {
            &&& out is None ==> forall|k: int| 0 <= k < lines.len() ==> !asked.has_reached(#[trigger] lines[k])
            &&& out is Some ==> exists|k: int| #[trigger] asked.resolves(lines, k) && *out->Some_0 == defined@[k]
        },
))]
pub(crate) fn newest<'a, E: 'a, Place: Fn(&'a E) -> Line>(
    defined: &'a [E], asked: Asked, place: Place,
) -> Option<&'a E> {
    let mut at = defined.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= defined@.len(),
            forall|i: int| 0 <= i < defined@.len() ==> #[trigger] call_requires(place, (&defined@[i],)),
            forall|lines: Seq<Line>| #[trigger] placed(defined@, place, lines) ==>
                forall|j: int| at <= j < lines.len() ==> !asked.has_reached(#[trigger] lines[j]),
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        let candidate = &defined[at];
        if asked.reached(place(candidate)) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|lines: Seq<Line>| #[trigger] placed(defined@, place, lines) implies
                    exists|k: int| #[trigger] asked.resolves(lines, k) && *candidate == defined@[k] by {
                    assert(asked.resolves(lines, at as int));
                }
            }
            return Some(candidate);
        }
    }
    None
}

/// The first version whose rows a read at `position` shows. It is 0 where the read resolves to no definition, and the last
/// version, which no row has, while the name is dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < defined@.len() ==> #[trigger] call_requires(place, (&defined@[i],)),
    ensures forall|lines: Seq<Line>| #[trigger] placed(defined@, place, lines) ==> {
        &&& (forall|k: int| 0 <= k < lines.len() ==> position < (#[trigger] lines[k]).position) ==> out == 0
        &&& forall|k: int, version: u64| #[trigger] shown_to(lines, position, k) && version < u64::MAX
            ==> (out <= version <==> #[trigger] lines[k].shows_row(version))
    },
))]
pub(crate) fn shown_from<'a, E: 'a, Place: Fn(&'a E) -> Line + Copy>(
    defined: &'a [E], position: u64, place: Place,
) -> u64 {
    let asked = Asked::Position(position);
    let found = match newest(defined, asked, place) {
        Some(found) => found,
        None => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|lines: Seq<Line>| #[trigger] placed(defined@, place, lines) implies
                    forall|k: int| !#[trigger] shown_to(lines, position, k) by {
                    assert forall|k: int| !#[trigger] shown_to(lines, position, k) by {
                        if shown_to(lines, position, k) { assert(asked.has_reached(lines[k])); }
                    }
                }
            }
            return 0;
        }
    };
    let line = place(found);
    let out = line.rows_from();
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|lines: Seq<Line>| #[trigger] placed(defined@, place, lines) implies {
            &&& (forall|k: int| 0 <= k < lines.len() ==> position < (#[trigger] lines[k]).position) ==> out == 0
            &&& forall|k: int, version: u64| #[trigger] shown_to(lines, position, k) && version < u64::MAX
                ==> (out <= version <==> #[trigger] lines[k].shows_row(version))
        } by {
            let at = choose|at: int| #[trigger] asked.resolves(lines, at) && *found == defined@[at];
            assert(shown_to(lines, position, at));
            assert(call_ensures(place, (&defined@[at],), line));
            assert(line == lines[at]);
            assert forall|k: int| #[trigger] shown_to(lines, position, k) implies k == at by {
                if k < at { assert(position < lines[at].position); }
                if at < k { assert(position < lines[k].position); }
            }
        }
    }
    out
}

/// The definition that a read at `time` resolves to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(line) => exists|k: int| #[trigger] shown_at(lines@, time, k) && lines@[k] == line,
    None => forall|k: int| !#[trigger] shown_at(lines@, time, k),
}))]
pub(crate) fn shown(lines: &[Line], time: i64) -> Option<Line> {
    let mut at = lines.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= lines@.len(),
            forall|j: int| at <= j < lines@.len() ==> !(#[trigger] lines@[j]).is_set_by(time),
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        let line = lines[at];
        if line.set_by(time) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(shown_at(lines@, time, at as int)); }
            return Some(line);
        }
    }
    None
}

/// How many of the oldest definitions no read at or after `floor` resolves to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    lines@.len() > 0 ==> out < lines@.len(),
    resolves_from(lines@, floor, out as int),
))]
pub(super) fn unread(lines: &[Line], floor: i64) -> usize {
    let mut kept = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            lines@.len() > 0 ==> kept < lines@.len(),
            lines@.len() == 0 ==> kept == 0,
            kept > 0 ==> lines@[kept as int].is_over(floor),
        decreases lines@.len() - kept,
    ))]
    while kept + 1 < lines.len() && lines[kept + 1].over(floor) {
        kept += 1;
    }
    kept
}

/// The version below which no read at or after `horizon` shows a row. None where no drop is known to hide one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(bound) ==> rising(lines@) ==> {
        &&& forall|time: i64, k: int| horizon <= time && #[trigger] shown_at(lines@, time, k) ==> hides(lines@, k, bound)
        &&& forall|position: u64, k: int| is_behind(lines@, horizon, position) && #[trigger] shown_to(lines@, position, k)
                ==> hides(lines@, k, bound)
    },
))]
pub(super) fn dead_below(lines: &[Line], horizon: i64) -> Option<u64> {
    let mut at = lines.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= lines@.len(),
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        let line = lines[at];
        if line.over(horizon) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(lines@[at as int].is_over(horizon));
                assert(resolves_from(lines@, horizon, at as int));
            }
            if line.dropped && at + 1 == lines.len() { return Some(u64::MAX); }
            return if line.generation > 0 { Some(line.generation) } else { None };
        }
    }
    None
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn line(position: u64, set: Option<i64>, generation: u64, dropped: bool) -> Line { Line { position, set, generation, dropped } }

    #[test]
    fn a_definition_leaves_only_when_its_successor_was_set_before_the_floor() {
        let lines = [line(1, None, 0, false), line(2, Some(20), 0, false), line(3, Some(20), 0, false), line(4, Some(40), 0, false)];
        assert_eq!(unread(&lines, 20), 0, "version 1 can have the time of the floor");
        assert_eq!(unread(&lines, 21), 2);
        assert_eq!(unread(&lines, i64::MAX), 3, "the newest stays");
        assert_eq!(unread(&[], 5), 0);
    }

    #[test]
    fn a_version_takes_the_last_definition_of_its_commit_and_an_instant_the_last_of_all_at_it() {
        let lines = [line(2, Some(20), 0, false), line(5, Some(50), 5, true), line(5, Some(50), 5, false), line(7, Some(50), 5, false)];
        let found = |asked| newest(&lines, asked, |line| *line).map(|line| (line.position, line.dropped));
        assert_eq!(found(Asked::Position(1)), None);
        assert_eq!(found(Asked::Position(4)), Some((2, false)));
        assert_eq!(found(Asked::Position(5)), Some((5, false)), "the drop and the new definition share one commit");
        assert_eq!(found(Asked::Position(6)), Some((5, false)));
        assert_eq!(found(Asked::Time(50)), Some((7, false)));
        assert_eq!(found(Asked::Time(19)), None);
        assert_eq!(lines.map(Line::rows_from), [0, u64::MAX, 5, 5]);
        let from = |position| shown_from(&lines[..2], position, |line| *line);
        assert_eq!([1, 4, 5, 9].map(from), [0, 0, u64::MAX, u64::MAX]);
        assert_eq!(shown_from(&lines, 5, |line| *line), 5);
    }

    #[test]
    fn an_untimed_definition_is_set_by_every_time_and_over_at_none() {
        let untimed = line(1, None, 1, true);
        assert!(untimed.set_by(i64::MIN));
        assert_eq!(dead_below(&[untimed], i64::MAX), None);
    }
}
