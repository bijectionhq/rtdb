//! Which samples of a series read go on a page, and which address it reads next.
//!
//! The read meets the samples that a reader sees by place, series and instant. A page goes on behind the sample that its
//! cursor names, shows as many as it has room for, and says that more are left exactly where it met one more. A record goes on
//! behind the page, since its evidence covers the whole selection. A cursor that names no sample of the selection is refused.
//!
//! `verification/verus/series_page` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The place and the id of a series.
pub(super) type Named<'a> = (&'a [u8], &'a [u8]);

/// How a read goes over its selection.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Reading {
    /// It says what it met, to the end of the selection.
    pub(super) recorded: bool,
    /// It only says what it met, and shows nothing.
    pub(super) replay: bool,
    /// One sample answers each probe.
    pub(super) point: bool,
    pub(super) room: usize,
}

/// How far a page has come.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Turn {
    /// It has met the sample that its cursor names, or has no cursor.
    pub(super) found: bool,
    pub(super) shown: usize,
    pub(super) more: bool,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Then {
    NextStart,
    NextProbe,
    PageEnds,
    /// The cursor names no sample of the selection.
    Refused,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Pick {
    Stored,
    Staged,
    Neither,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Address = (Seq<u8>, Seq<u8>);

pub(super) open spec fn address(name: Named<'_>) -> Address { (name.0@, name.1@) }

/// The read comes to the series `a` ahead of `b`.
pub(super) open spec fn address_before(a: Address, b: Address) -> bool {
    lex::before(a.0, b.0) || (a.0 == b.0 && lex::before(a.1, b.1))
}

/// `beyond` samples are met behind the cursor, or it is not met yet where that is negative.
pub(super) open spec fn stands_at(turn: Turn, room: usize, beyond: int) -> bool {
    &&& turn.found == (0 <= beyond)
    &&& turn.shown as int == (if beyond < 0 { 0 } else if beyond < room { beyond } else { room as int })
    &&& turn.more == (room < beyond)
}

pub(super) open spec fn begins_with(id: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= id.len() && forall|i: int| 0 <= i < prefix.len() ==> id[i] == #[trigger] prefix[i]
}

pub(super) open spec fn reaches(from: Option<i64>, start: i64) -> bool { from matches Some(first) && first <= start }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Less ==> address_before(address(a), address(b)),
        out is Equal ==> address(a) == address(b),
        out is Greater ==> address_before(address(b), address(a)),
))]
pub(super) fn beside(a: Named<'_>, b: Named<'_>) -> Ordering {
    match lex::compare(a.0, b.0) {
        Ordering::Equal => lex::compare(a.1, b.1),
        other => other,
    }
}

/// The series that the read comes to next, of those with stored samples and those with staged edits. A stored one with staged
/// edits is read with them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Pick::Stored => stored matches Some(key) && (staged matches Some(other) ==> !address_before(address(other), address(key))),
        Pick::Staged => staged matches Some(key) && (stored matches Some(other) ==> address_before(address(key), address(other))),
        Pick::Neither => stored is None && staged is None,
    },
))]
pub(super) fn picked(stored: Option<Named<'_>>, staged: Option<Named<'_>>) -> Pick {
    match (stored, staged) {
        (Some(key), Some(other)) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                lex::order(key.0@, other.0@);
                lex::order(key.1@, other.1@);
            }
            if matches!(beside(other, key), Ordering::Less) { Pick::Staged } else { Pick::Stored }
        }
        (Some(_), None) => Pick::Stored,
        (None, Some(_)) => Pick::Staged,
        (None, None) => Pick::Neither,
    }
}

/// Whether the ids that begin with `prefix` still come, behind an `id` that does not. Otherwise the place has no more of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires !begins_with(id@, prefix@),
    ensures
        out == lex::before(id@, prefix@),
        !out ==> forall|other: Seq<u8>| #[trigger] begins_with(other, prefix@) ==> lex::before(other, id@),
))]
pub(super) fn waits(id: &[u8], prefix: &[u8]) -> bool {
    let out = matches!(lex::compare(id, prefix), Ordering::Less);
    #[cfg(verus_keep_ghost)]
    proof! {
        lex::order(id@, prefix@);
        if !out {
            if id@ == prefix@ { assert(begins_with(id@, prefix@)); }
            assert(lex::before(prefix@, id@));
            let i = choose|i: int| #[trigger] lex::shared(prefix@, id@, i) && lex::smaller(prefix@, id@, i);
            if i == prefix@.len() { assert(begins_with(id@, prefix@)); }
            assert forall|other: Seq<u8>| #[trigger] begins_with(other, prefix@) implies lex::before(other, id@) by {
                assert forall|j: int| 0 <= j < i implies other[j] == id@[j] by { assert(other[j] == prefix@[j]); }
                assert(other[i] == prefix@[i]);
                assert(lex::shared(other, id@, i));
                assert(lex::smaller(other, id@, i));
            }
        }
    }
    out
}

/// Where a probe of a page begins that has a cursor, or none where the page has the series behind it. `beside` says how the
/// series stands to that of the cursor, and `at` is the cursor's instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(from) ==> lo <= from,
        forall|start: i64| lo <= start ==>
            (#[trigger] reaches(out, start) == (stood is Greater || (stood is Equal && at <= start))),
))]
pub(super) fn from_cursor(stood: Ordering, at: i64, lo: i64) -> Option<i64> {
    match stood {
        Ordering::Less => None,
        Ordering::Equal => Some(if lo < at { at } else { lo }),
        Ordering::Greater => Some(lo),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        cursor ==> forall|room: usize| #[trigger] stands_at(out, room, -1),
        !cursor ==> forall|room: usize| #[trigger] stands_at(out, room, 0),
))]
pub(super) fn begun(cursor: bool) -> Turn { Turn { found: !cursor, shown: 0, more: false } }

/// Takes the next sample that the reader sees. `stood` says how it stands to the cursor, and `streams` that the walk itself
/// gathers the evidence. Says whether the page shows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reading.replay ==> out.0 == turn && !out.1,
        // The page shows the samples right behind its cursor, up to its room, and says that more are left where it met one more.
        !reading.replay ==> forall|beyond: int| #[trigger] stands_at(turn, reading.room, beyond) ==> {
            &&& out.1 == (0 <= beyond < reading.room)
            &&& (!(out.2 is Refused) ==>
                stands_at(out.0, reading.room, if 0 <= beyond { beyond + 1 } else if stood is Equal { 0 } else { -1 }))
        },
        (out.2 is Refused) == (!reading.replay && !turn.found && stood is Greater),
        // A record meets every sample whose evidence nothing else holds.
        out.2 is PageEnds ==> out.0.more && !reading.recorded,
        out.2 is NextProbe ==> reading.point || (out.0.more && !streams),
        out.2 is NextStart ==> !reading.point,
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(super) fn met(reading: Reading, turn: Turn, stood: Ordering, streams: bool) -> (Turn, bool, Then) {
    let next = if reading.point { Then::NextProbe } else { Then::NextStart };
    if reading.replay { return (turn, false, next); }
    if !turn.found {
        return match stood {
            Ordering::Less => (turn, false, next),
            Ordering::Equal => (Turn { found: true, shown: turn.shown, more: turn.more }, false, next),
            Ordering::Greater => (turn, false, Then::Refused),
        };
    }
    if turn.shown < reading.room { return (Turn { found: true, shown: turn.shown + 1, more: turn.more }, true, next); }
    let then = if !reading.recorded { Then::PageEnds } else if !reading.point && !streams { Then::NextProbe } else { next };
    (Turn { found: true, shown: turn.shown, more: true }, false, then)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match next {
        Then::Refused => Err(()),
        Then::PageEnds => Ok(Some(true)),
        Then::NextProbe => Ok(Some(false)),
        Then::NextStart => Ok(None),
    },
))]
pub(super) fn probe_stop(next: Then) -> Result<Option<bool>, ()> {
    match next {
        Then::Refused => Err(()),
        Then::PageEnds => Ok(Some(true)),
        Then::NextProbe => Ok(Some(false)),
        Then::NextStart => Ok(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((next is NextStart) || (point && next is NextProbe)),
))]
pub(super) fn retain_sample(next: Then, point: bool) -> bool {
    match next {
        Then::NextStart => true,
        Then::NextProbe => point,
        Then::Refused | Then::PageEnds => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if reverse { Then::NextProbe } else { Then::NextStart },
))]
pub(super) fn fold_turn(reverse: bool) -> Then {
    if reverse { Then::NextProbe } else { Then::NextStart }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (reading.point && reading.recorded),
))]
pub(super) fn point_boundary(reading: Reading) -> bool {
    reading.recorded && reading.point
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!point && descending),
))]
pub(super) fn reverse_page(point: bool, descending: bool) -> bool {
    descending && !point
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if point { None } else { digest },
))]
pub(super) fn record_range<T>(point: bool, digest: Option<T>) -> Option<T> {
    if point { None } else { digest }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (recorded, recorded && reverse),
))]
pub(super) fn fold_evidence(recorded: bool, reverse: bool) -> (bool, bool) {
    (recorded, reverse && recorded)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if turn.found { Some(turn.more) } else { None },
))]
pub(super) fn finish_page(turn: Turn) -> Option<bool> {
    if turn.found { Some(turn.more) } else { None }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum OverlayFault { Address, Closed }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ok) == (same_table && place && erased != Some(true)),
    (out == Err(OverlayFault::Address)) == (!same_table || !place),
    (out == Err(OverlayFault::Closed)) == (same_table && place && erased == Some(true)),
))]
pub(super) fn keep_overlay(same_table: bool, place: bool, erased: Option<bool>) -> Result<(), OverlayFault> {
    if !same_table || !place { return Err(OverlayFault::Address); }
    if erased.unwrap_or(false) { return Err(OverlayFault::Closed); }
    Ok(())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if replay { source } else { None },
))]
pub(super) fn cover_fold<T>(replay: bool, source: Option<T>) -> Option<T> {
    if replay { source } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn the_nearer_series_goes_first_and_a_stored_one_takes_its_edits() {
        let (a, b, c): (Named<'_>, Named<'_>, Named<'_>) = ((b"p", b"z"), (b"q", b"a"), (b"q", b"a\0"));
        assert_eq!([beside(a, b), beside(b, c), beside(b, b), beside(c, a)], [Ordering::Less, Ordering::Less, Ordering::Equal, Ordering::Greater]);
        assert_eq!([picked(Some(a), Some(b)), picked(Some(b), Some(a)), picked(Some(b), Some(b))], [Pick::Stored, Pick::Staged, Pick::Stored]);
        assert_eq!([picked(Some(a), None), picked(None, Some(a)), picked(None, None)], [Pick::Stored, Pick::Staged, Pick::Neither]);
    }

    #[test]
    fn a_prefix_waits_only_behind_a_lesser_id() {
        assert!(waits(b"a", b"b") && waits(b"", b"b") && !waits(b"c", b"b") && !waits(b"bd", b"bc"));
    }

    #[test]
    fn a_probe_begins_at_the_cursor_of_its_series() {
        assert_eq!([from_cursor(Ordering::Less, 5, 1), from_cursor(Ordering::Equal, 5, 1), from_cursor(Ordering::Equal, 5, 7),
            from_cursor(Ordering::Greater, 5, 1)], [None, Some(5), Some(7), Some(1)]);
    }

    #[test]
    fn a_page_ends_at_the_first_sample_that_it_has_no_room_for() {
        let reading = Reading { recorded: false, replay: false, point: false, room: 1 };
        let (turn, shown, then) = met(reading, begun(true), Ordering::Equal, false);
        assert_eq!((turn.found, shown, then), (true, false, Then::NextStart));
        let (turn, shown, then) = met(reading, turn, Ordering::Greater, false);
        assert_eq!((turn.shown, shown, then), (1, true, Then::NextStart));
        let (last, shown, then) = met(reading, turn, Ordering::Greater, false);
        assert_eq!((last.more, shown, then), (true, false, Then::PageEnds));
        let record = Reading { recorded: true, ..reading };
        assert_eq!(met(record, turn, Ordering::Greater, true).2, Then::NextStart);
        assert_eq!(met(record, turn, Ordering::Greater, false).2, Then::NextProbe);
        assert_eq!(met(reading, begun(true), Ordering::Greater, false).2, Then::Refused);
    }
}
