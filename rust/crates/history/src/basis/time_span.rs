//! Which stretch of surviving versions a time falls in, or which restore undid the versions that were current then.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::basis::RestoreLink;

/// Versions with no restore between them, both ends included.
pub(super) struct SurvivingSpan {
    pub(super) first: Version,
    pub(super) last: Version,
    /// The instant of the restore marker that opens the span. None where the span opens the history.
    pub(super) marker_commit: Option<Timestamp>,
}

/// The two searches differ only where the marker and its cap have the same time.
#[derive(Clone, Copy)]
pub(super) enum TimeSearch {
    LastAtOrBefore,
    FirstAtOrAfter,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Restores of one line, newest first. An older one ends at or below the cap of a newer one, or lies whole within what the
/// newer one undid.
pub(super) open spec fn nested(restores: Seq<RestoreLink>) -> bool {
    &&& forall|i: int| 0 <= i < restores.len() ==> (#[trigger] restores[i]).cap.0 < restores[i].marker.0
    &&& forall|i: int, j: int| 0 <= i < j < restores.len() ==> {
        ||| (#[trigger] restores[j]).marker.0 <= (#[trigger] restores[i]).cap.0
        ||| restores[i].cap.0 <= restores[j].cap.0 && restores[j].marker.0 < restores[i].marker.0
    }
}

/// Restores of one line, each with the instant of its commit. Every restore that a log records has one. A synthetic birth has none
/// (`Restore::marker_commit`), so what rests on this says nothing of a line with such a restore.
pub(super) open spec fn chained(restores: Seq<RestoreLink>) -> bool {
    &&& nested(restores)
    &&& forall|i: int| 0 <= i < restores.len() ==> (#[trigger] restores[i]).marker_commit is Some
}

/// Whether a line that ends at `head` lacks `version` because of this restore.
pub(super) open spec fn undid(link: RestoreLink, head: Version, version: u64) -> bool {
    link.marker.0 <= head.0 && link.cap.0 < version < link.marker.0
}

/// Whether `asked` lies after the time of the cap and not after the restore.
pub(super) open spec fn while_undone(link: RestoreLink, asked: Timestamp) -> bool {
    &&& link.marker_commit matches Some(commit) && asked.0 <= commit.0
    &&& match link.cap_time { Some(cap) => cap.0 < asked.0, None => i64::MIN < asked.0 }
}

/// Whether `asked` is not after the time of the cap. The versions above the cap came later, and so did the restore.
pub(super) open spec fn by_cap(link: RestoreLink, asked: Timestamp) -> bool {
    match link.cap_time { Some(cap) => asked.0 <= cap.0, None => asked.0 == i64::MIN }
}

/// No restore of the line undid a version from `first` to `last`.
pub(super) open spec fn unbroken(head: Version, restores: Seq<RestoreLink>, first: u64, last: u64) -> bool {
    forall|i: int, version: u64| 0 <= i < restores.len() && first <= version <= last ==> !#[trigger] undid(restores[i], head, version)
}

/// The versions from `first` to `last` are those that stood around `asked`. The first one opens the history or is the marker of a
/// restore that had happened by then. What follows the last one was not there yet: a restore came back to it later.
pub(super) open spec fn stretch(
    head: Version, restores: Seq<RestoreLink>, asked: Timestamp, first: Version, last: Version,
) -> bool {
    &&& first.0 <= last.0 <= head.0
    &&& unbroken(head, restores, first.0, last.0)
    &&& first.0 == 0 || exists|i: int| 0 <= i < restores.len() && (#[trigger] restores[i]).marker == first
        && (restores[i].marker_commit matches Some(commit) && commit.0 <= asked.0)
    &&& last == head || exists|i: int| 0 <= i < restores.len() && (#[trigger] restores[i]).cap == last
        && restores[i].marker.0 <= head.0 && by_cap(restores[i], asked)
}

/// This restore undid `version`.
pub(super) open spec fn takes_back(link: RestoreLink, version: u64) -> bool { link.cap.0 < version < link.marker.0 }

/// One of the restores undid `version`.
pub(super) open spec fn gone(restores: Seq<RestoreLink>, version: u64) -> bool {
    exists|i: int| 0 <= i < restores.len() && takes_back(#[trigger] restores[i], version)
}

} // verus!

/// Seek the first marker at or below `bound` from `start` in newest-first order.
/// Double the distance already covered until the midpoint is closer, then bisect.
/// A short nested run costs only its own length, independent of the remaining history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= restores@.len(),
    ensures
        start <= out <= restores@.len(),
        nested(restores@) ==> forall|i: int| start <= i < out ==> (#[trigger] restores@[i]).marker.0 > bound,
        nested(restores@) ==> forall|i: int| out <= i < restores@.len() ==> (#[trigger] restores@[i]).marker.0 <= bound,
))]
fn first_not_above(restores: &[RestoreLink], start: usize, bound: u64) -> usize {
    let mut low = start;
    let mut high = restores.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= low <= high <= restores@.len(),
            nested(restores@) ==> forall|i: int| start <= i < low ==> (#[trigger] restores@[i]).marker.0 > bound,
            nested(restores@) ==> forall|i: int| high <= i < restores@.len() ==> (#[trigger] restores@[i]).marker.0 <= bound,
        decreases high - low,
    ))]
    while low < high {
        let covered = low - start;
        let half = (high - low) / 2;
        let probe = low + if covered < half { covered } else { half };
        let marker = restores[probe].marker.0;
        #[cfg(verus_keep_ghost)]
        proof! {
            if nested(restores@) {
                assert forall|i: int| 0 <= i < restores@.len() implies
                    (i < probe ==> (#[trigger] restores@[i]).marker.0 > marker)
                    && (i > probe ==> restores@[i].marker.0 < marker) by {
                    assert(restores@[probe as int].cap.0 < marker);
                    assert(restores@[i].cap.0 < restores@[i].marker.0);
                }
            }
        }
        if marker > bound { low = probe + 1; } else { high = probe; }
    }
    low
}

/// Restores come newest first, and one whose marker lies above the line that is left has undone nothing of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Ok(span) ==> {
            &&& chained(restores@) ==> stretch(head, restores@, asked, span.first, span.last)
            &&& span.marker_commit is None ==> span.first.0 == 0
            &&& span.marker_commit matches Some(commit) ==> commit.0 <= asked.0
                && exists|i: int| 0 <= i < restores@.len() && (#[trigger] restores@[i]).marker == span.first
                    && restores@[i].marker_commit == span.marker_commit
        },
        out matches Err(link) ==> {
            &&& exists|i: int| 0 <= i < restores@.len() && link == #[trigger] restores@[i]
            &&& chained(restores@) ==> link.marker.0 <= head.0
            &&& while_undone(link, asked)
        },
))]
pub(super) fn surviving_span(
    head: Version, asked: Timestamp, restores: &[RestoreLink], search: TimeSearch,
) -> Result<SurvivingSpan, RestoreLink> {
    let mut last = head;
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= restores@.len(),
            chained(restores@) ==> {
                &&& last.0 <= head.0
                &&& last.0 == head.0 || exists|p: int| 0 <= p < next && last.0 == (#[trigger] restores@[p]).cap.0
                    && restores@[p].marker.0 <= head.0 && by_cap(restores@[p], asked)
                &&& forall|k: int| 0 <= k < next && (#[trigger] restores@[k]).marker.0 <= head.0 ==> last.0 <= restores@[k].cap.0
            },
        decreases restores@.len() - next,
    ))]
    while next < restores.len() {
        let link = restores[next];
        if link.marker.0 > last.0 {
            let after = first_not_above(restores, next + 1, last.0);
            #[cfg(verus_keep_ghost)]
            proof! {
                if chained(restores@) {
                    assert forall|k: int| next <= k < after && (#[trigger] restores@[k]).marker.0 <= head.0
                        implies last.0 <= restores@[k].cap.0 by {
                        assert(restores@[k].marker.0 > last.0);
                        let p = choose|p: int| 0 <= p < next && last.0 == (#[trigger] restores@[p]).cap.0
                            && restores@[p].marker.0 <= head.0 && by_cap(restores@[p], asked);
                        assert(restores@[p].cap.0 < restores@[k].marker.0);
                    }
                }
            }
            next = after;
            continue;
        }
        next += 1;
        let Some(commit) = link.marker_commit else { continue; };
        let same_instant = match search {
            TimeSearch::LastAtOrBefore => true,
            TimeSearch::FirstAtOrAfter => match link.cap_time { Some(cap) => cap.0 != asked.0, None => true },
        };
        if asked.0 > commit.0 || (asked.0 == commit.0 && same_instant) {
            return Ok(SurvivingSpan { first: link.marker, last, marker_commit: Some(commit) });
        }
        let after_cap = match link.cap_time { Some(cap) => asked.0 > cap.0, None => asked.0 > i64::MIN };
        if after_cap { return Err(link); }
        last = link.cap;
    }
    Ok(SurvivingSpan { first: Version(0), last, marker_commit: None })
}

/// The first version from `asked` on that no restore undid. Restores come newest first. A later restore can undo the marker of an
/// earlier one, so the walk starts at the earliest marker strictly above the bound.
///
/// A floor at a bound goes there: every version that it passes over is gone already, so it drops none that can still be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        asked.0 <= out.0,
        nested(restores@) ==> !gone(restores@, out.0),
        forall|version: u64| asked.0 <= version < out.0 ==> #[trigger] gone(restores@, version),
))]
pub(super) fn first_surviving(asked: Version, restores: &[RestoreLink]) -> Version {
    let mut at = asked.0;
    let mut left = first_not_above(restores, 0, asked.0);
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left <= restores@.len(),
            asked.0 <= at,
            nested(restores@) ==> forall|k: int| left <= k < restores@.len() ==> !takes_back(#[trigger] restores@[k], at),
            forall|version: u64| asked.0 <= version < at ==> #[trigger] gone(restores@, version),
        decreases left,
    ))]
    while left > 0 {
        left -= 1;
        let link = restores[left];
        let next = link.span().advance(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|version: u64| asked.0 <= version < next implies #[trigger] gone(restores@, version) by {
                if at <= version { assert(takes_back(restores@[left as int], version)); }
            }
        }
        at = next;
    }
    Version(at)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link(cap: u64, cap_time: i64, marker: u64, commit: i64) -> RestoreLink {
        RestoreLink {
            cap: Version(cap), cap_time: Some(Timestamp(cap_time)), marker: Version(marker), marker_commit: Some(Timestamp(commit)),
        }
    }

    fn span(head: u64, asked: i64, search: TimeSearch) -> Result<(u64, u64), u64> {
        let restores = [link(9, 90, 30, 300), link(10, 100, 20, 200), link(3, 30, 5, 50)];
        surviving_span(Version(head), Timestamp(asked), &restores, search)
            .map(|span| (span.first.0, span.last.0)).map_err(|link| link.marker.0)
    }

    #[test]
    fn marker_seek_agrees_with_a_linear_walk_at_every_nested_endpoint() {
        let mut restores: Vec<_> = (11..=200).rev().map(|marker| link(10, 100, marker, marker as i64 * 10)).collect();
        restores.push(link(5, 50, 10, 100));
        for bound in (0..=201).chain([u64::MAX]) {
            for start in [0, 1, 7, restores.len() - 1, restores.len()] {
                let skipped = restores.iter().skip(start).take_while(|r| r.marker.0 > bound).count();
                assert_eq!(first_not_above(&restores, start, bound), start + skipped);
            }
            let expected = restores.iter().rev().fold(bound, |at, r| r.span().advance(at));
            assert_eq!(first_surviving(Version(bound), &restores), Version(expected));
        }
        for search in [TimeSearch::FirstAtOrAfter, TimeSearch::LastAtOrBefore] {
            let span = |head, asked| surviving_span(Version(head), Timestamp(asked), &restores, search)
                .map(|s| (s.first.0, s.last.0)).map_err(|r| r.marker.0);
            assert_eq!(span(202, 101), Err(200));
            assert_eq!(span(140, 101), Err(140));
            assert_eq!(span(140, 100), Ok((10, 10)));
            assert_eq!(span(140, 99), Err(10));
            assert_eq!(span(140, 50), Ok((0, 5)));
            assert_eq!(span(9, 99), Ok((0, 9)));
        }
    }

    #[test]
    fn a_time_falls_in_one_surviving_span_or_in_what_a_restore_undid() {
        use TimeSearch::LastAtOrBefore;
        for (asked, expected) in [
            (301, Ok((30, 40))), (300, Ok((30, 40))), (299, Err(30)), (150, Err(30)), (91, Err(30)),
            (90, Ok((5, 9))), (50, Ok((5, 9))), (49, Err(5)), (30, Ok((0, 3))), (0, Ok((0, 3))),
        ] {
            assert_eq!(span(40, asked, LastAtOrBefore), expected, "at {asked}");
        }
    }

    #[test]
    fn a_line_that_ends_before_a_restore_does_not_know_it() {
        assert_eq!(span(25, 199, TimeSearch::LastAtOrBefore), Err(20));
        assert_eq!(span(25, 299, TimeSearch::LastAtOrBefore), Ok((20, 25)));
    }

    #[test]
    fn a_marker_with_the_time_of_its_cap_is_not_the_first_at_that_time() {
        let restores = [link(4, 70, 8, 70)];
        let first = |search| surviving_span(Version(9), Timestamp(70), &restores, search).ok().map(|span| (span.first.0, span.last.0));
        assert_eq!(first(TimeSearch::LastAtOrBefore), Some((8, 9)));
        assert_eq!(first(TimeSearch::FirstAtOrAfter), Some((0, 4)));
    }
}
