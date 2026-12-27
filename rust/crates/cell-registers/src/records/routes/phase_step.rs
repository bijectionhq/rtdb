//! What one journalled change makes of the route of a database, and which change a pool still takes.
//! Verus area `route_phase`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Phase {
    Vacant,
    BirthReserved,
    Routed,
    /// Its name goes to another database.
    Replacing,
    /// The source asked for the move.
    MoveAsked,
    /// The destination admitted it.
    MoveAdmitted,
    /// The route leads to the destination, and the order of the move is not settled.
    MovePublished,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Act {
    Claim,
    ReserveBirth,
    /// Reserves the pool that a prepared fork is in already.
    KeepBirth,
    PublishBirth,
    Replace,
    Reserve,
    Admit,
    AbortAdmitted,
    Cancel,
    /// `settled` says that nobody waits for the outcome of the move.
    Finish { settled: bool },
    Vacate,
}

/// How the generation of the route goes on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Count { First, Same, Next }

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn after(phase: Phase, act: Act) -> Option<Phase> {
    match phase {
        Phase::Vacant => match act {
            Act::Claim => Some(Phase::Routed),
            Act::ReserveBirth | Act::KeepBirth => Some(Phase::BirthReserved),
            _ => None,
        },
        Phase::BirthReserved => match act {
            Act::PublishBirth => Some(Phase::Routed),
            Act::Vacate => Some(Phase::Vacant),
            _ => None,
        },
        Phase::Routed => match act {
            Act::Replace => Some(Phase::Replacing),
            Act::Reserve => Some(Phase::MoveAsked),
            Act::Vacate => Some(Phase::Vacant),
            _ => None,
        },
        Phase::MoveAsked => match act {
            Act::Admit => Some(Phase::MoveAdmitted),
            Act::Cancel => Some(Phase::Routed),
            _ => None,
        },
        Phase::MoveAdmitted => match act {
            Act::Finish { settled } => Some(if settled { Phase::Routed } else { Phase::MovePublished }),
            Act::AbortAdmitted => Some(Phase::Routed),
            _ => None,
        },
        Phase::Replacing | Phase::MovePublished => None,
    }
}

/// Whether the act brings a database into the pool that commits it.
pub(crate) open spec fn enters(act: Act) -> bool {
    act is Claim || act is ReserveBirth || act is Replace || act is Admit
}

}

/// The phase after the act, or `None` where the act does not apply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after(phase, act)))]
pub(crate) fn phase_after(phase: Phase, act: Act) -> Option<Phase> {
    match (phase, act) {
        (Phase::Vacant, Act::Claim) => Some(Phase::Routed),
        (Phase::Vacant, Act::ReserveBirth | Act::KeepBirth) => Some(Phase::BirthReserved),
        (Phase::BirthReserved, Act::PublishBirth) => Some(Phase::Routed),
        (Phase::BirthReserved | Phase::Routed, Act::Vacate) => Some(Phase::Vacant),
        (Phase::Routed, Act::Replace) => Some(Phase::Replacing),
        (Phase::Routed, Act::Reserve) => Some(Phase::MoveAsked),
        (Phase::MoveAsked, Act::Admit) => Some(Phase::MoveAdmitted),
        (Phase::MoveAsked, Act::Cancel) => Some(Phase::Routed),
        (Phase::MoveAdmitted, Act::AbortAdmitted) => Some(Phase::Routed),
        (Phase::MoveAdmitted, Act::Finish { settled: true }) => Some(Phase::Routed),
        (Phase::MoveAdmitted, Act::Finish { settled: false }) => Some(Phase::MovePublished),
        _ => None,
    }
}

/// The generation after the act. A move that ended either way has a new one, so a client that saw the move knows the end
/// from the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Next <==> act is Finish || act is Cancel || act is AbortAdmitted,
    out is First <==> act is Claim || act is ReserveBirth || act is KeepBirth || act is PublishBirth,
))]
pub(crate) fn counted(act: Act) -> Count {
    match act {
        Act::Claim | Act::ReserveBirth | Act::KeepBirth | Act::PublishBirth => Count::First,
        Act::Finish { .. } | Act::Cancel | Act::AbortAdmitted => Count::Next,
        Act::Replace | Act::Reserve | Act::Admit | Act::Vacate => Count::Same,
    }
}

/// Whether a pool commits the act. One that closed takes nobody in, and one that retired keeps no reservation either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(closed && enters(act)) && !(retired && act is KeepBirth),
))]
pub(crate) fn pool_takes(act: Act, closed: bool, retired: bool) -> bool {
    match act {
        Act::Claim | Act::ReserveBirth | Act::Replace | Act::Admit => !closed,
        Act::KeepBirth => !retired,
        _ => true,
    }
}

/// Both helping and proposing must respect the pool restriction of a local caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> local_match is None || local_match == Some(true),
))]
pub(super) fn in_scope(local_match: Option<bool>) -> bool {
    match local_match {
        None => true,
        Some(same) => same,
    }
}

/// Check the slot before consuming the nonce in the page's set of confirmed intents.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_nonce && same_pool,
))]
pub(super) fn confirms(same_nonce: bool, same_pool: bool) -> bool {
    same_nonce && same_pool
}

/// The first position is the successor of the settled tip.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> first + offset <= u64::MAX,
    out matches Some(position) ==> position == first + offset,
))]
pub(super) fn page_position(first: u64, offset: u64) -> Option<u64> {
    if offset > u64::MAX - first { None } else { Some(first + offset) }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: route_feed
pub(super) enum Delivery { Skip, Gap, Append, Last }

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: route_feed
pub(super) enum Progress { More, Gap, Done }

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: route_feed = RTDB.Cell.RouteFeed.expired
pub(super) open spec fn expired_spec(cursor: nat, floor: nat) -> bool {
    cursor + 1 < floor
}

// lean-link: route_feed = RTDB.Cell.RouteFeed.canRead
pub(super) open spec fn starts_read_spec(cursor: nat, floor: nat, tip: nat, limit: nat) -> bool {
    !expired_spec(cursor, floor) && cursor < tip && limit > 0
}

// lean-link: route_feed = RTDB.Cell.RouteFeed.delivery
pub(super) open spec fn delivery_spec(
    cursor: nat, expected: nat, position: nat, tip: nat, emitted: nat, limit: nat,
) -> Delivery {
    if position <= cursor { Delivery::Skip }
    else if position != expected { Delivery::Gap }
    else if position == tip || emitted + 1 == limit { Delivery::Last }
    else { Delivery::Append }
}

// lean-link: route_feed = RTDB.Cell.RouteFeed.progress
pub(super) open spec fn take_entry_spec(
    cursor: nat, expected: nat, position: nat, tip: nat, emitted: nat, limit: nat,
) -> Progress {
    match delivery_spec(cursor, expected, position, tip, emitted, limit) {
        Delivery::Skip => Progress::More,
        Delivery::Append => Progress::More,
        Delivery::Last => Progress::Done,
        Delivery::Gap => Progress::Gap,
    }
}

}

/// Only the exclusive cursor's successor needs to survive retention.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == expired_spec(after as nat, floor as nat),
    out <==> after + 1 < floor,
))]
pub(super) fn cursor_expired(after: u64, floor: u64) -> bool {
    floor > 0 && after < floor - 1
}

/// An archived page can start before the cursor. Every later entry must be the one expected,
/// including an entry that would fill the page or reach the observed journal tip.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == delivery_spec(after as nat, expected as nat, position as nat, tip as nat, emitted as nat, limit as nat),
    (out is Append || out is Last) <==> after < position && position == expected,
))]
pub(super) fn deliver(after: u64, expected: u64, position: u64, tip: u64, emitted: usize, limit: usize) -> Delivery {
    if position <= after { return Delivery::Skip; }
    if position != expected { return Delivery::Gap; }
    if position == tip || (limit > 0 && emitted == limit - 1) { return Delivery::Last; }
    Delivery::Append
}

/// Keep the buffered prefix on a gap or a replay. Only a nonfinal append advances the next position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == take_entry_spec(after as nat, *old(expected) as nat, position as nat, tip as nat,
            old(changes)@.len(), limit as nat),
        match delivery_spec(after as nat, *old(expected) as nat, position as nat, tip as nat,
            old(changes)@.len(), limit as nat) {
            Delivery::Skip | Delivery::Gap => final(changes)@ == old(changes)@ && *final(expected) == *old(expected),
            Delivery::Last => final(changes)@ == old(changes)@.push(entry) && *final(expected) == *old(expected),
            Delivery::Append => final(changes)@ == old(changes)@.push(entry)
                && *final(expected) == if *old(expected) < u64::MAX { *old(expected) + 1 } else { u64::MAX as int },
        },
))]
pub(super) fn take_entry<T>(
    after: u64, expected: &mut u64, position: u64, tip: u64, limit: usize, changes: &mut Vec<T>, entry: T,
) -> Progress {
    match deliver(after, *expected, position, tip, changes.len(), limit) {
        Delivery::Skip => Progress::More,
        Delivery::Gap => Progress::Gap,
        Delivery::Last => {
            changes.push(entry);
            Progress::Done
        }
        Delivery::Append => {
            changes.push(entry);
            if *expected < u64::MAX { *expected += 1; }
            Progress::More
        }
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resume {
    Expired,
    Ahead,
    Empty,
    Read(u64),
}

/// Validate the cursor before honoring a zero limit. Only a read needs a successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Read <==> starts_read_spec(after as nat, floor as nat, tip as nat, limit as nat),
    (out is Expired) == (after + 1 < floor),
    (out is Ahead) == (floor <= after + 1 && after > tip),
    (out is Empty) == (floor <= after + 1 && after <= tip && (after == tip || limit == 0)),
    out matches Resume::Read(first) ==> floor <= first <= tip && first == after + 1 && limit > 0,
))]
pub(super) fn resume(after: u64, floor: u64, tip: u64, limit: usize) -> Resume {
    if cursor_expired(after, floor) { return Resume::Expired; }
    if after > tip { return Resume::Ahead; }
    if after == tip || limit == 0 { return Resume::Empty; }
    Resume::Read(after + 1)
}

#[cfg(test)]
#[test]
fn the_exclusive_cursor_can_resume_one_before_the_floor() {
    assert_eq!(resume(3, 5, 6, 0), Resume::Expired);
    assert_eq!(resume(4, 5, 6, 1), Resume::Read(5));
    assert_eq!(resume(4, 5, 6, 0), Resume::Empty);
    assert_eq!(resume(7, 5, 6, 0), Resume::Ahead);
    assert_eq!(resume(6, 5, 6, 1), Resume::Empty);
    assert_eq!(resume(u64::MAX - 1, u64::MAX, u64::MAX, 1), Resume::Read(u64::MAX));
    assert_eq!(resume(u64::MAX, u64::MAX, u64::MAX, 1), Resume::Empty);
}

#[cfg(test)]
#[test]
fn only_the_expected_position_can_complete_a_page() {
    assert_eq!(deliver(4, 5, 4, 6, 0, 1), Delivery::Skip);
    assert_eq!(deliver(4, 5, 6, 6, 0, 1), Delivery::Gap);
    assert_eq!(deliver(4, 5, 5, 6, 0, 1), Delivery::Last);
    assert_eq!(deliver(4, 5, 5, 6, 0, 2), Delivery::Append);
    assert_eq!(deliver(4, 6, 5, 6, 1, 2), Delivery::Gap);
    assert_eq!(deliver(4, 6, 6, 6, 1, 3), Delivery::Last);
    assert_eq!(deliver(4, 6, 6, 7, 1, 2), Delivery::Last);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_buffer_contains_exactly_the_contiguous_suffix_including_its_last_entry() {
    let mut changes = Vec::new();
    let mut expected = u64::MAX - 1;
    let after = expected - 1;
    assert_eq!(take_entry(after, &mut expected, after, u64::MAX, 2, &mut changes, 'a'), Progress::More);
    assert_eq!(take_entry(after, &mut expected, u64::MAX, u64::MAX, 2, &mut changes, 'c'), Progress::Gap);
    assert!(changes.is_empty());
    assert_eq!(expected, u64::MAX - 1);
    assert_eq!(take_entry(after, &mut expected, after + 1, u64::MAX, 2, &mut changes, 'b'), Progress::More);
    assert_eq!(expected, u64::MAX);
    assert_eq!(take_entry(after, &mut expected, u64::MAX, u64::MAX, 2, &mut changes, 'c'), Progress::Done);
    assert_eq!(changes, ['b', 'c']);
}
