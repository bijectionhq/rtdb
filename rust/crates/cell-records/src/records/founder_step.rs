//! What follows in the trust history of a cell and in the entry of a founder. Verus area `founder_entry`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the entry of the trust history at `index` belongs there: its number, the digest of the one before, and its roots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> revision == index + 1 && follows && canonical_roots))]
pub(super) fn continues_history(index: u64, revision: u64, follows: bool, canonical_roots: bool) -> bool {
    revision > 0 && revision - 1 == index && follows && canonical_roots
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: control_settlement = RTDB.Cell.Settlement.checkSuccessor
pub(super) open spec fn check_successor(expected: u64, current: u64) -> bool {
    expected != current
}

// lean-link: control_settlement = RTDB.Cell.Settlement.refreshes
pub(super) open spec fn refreshes_decision(accepted: Option<bool>) -> bool {
    accepted == Some(true)
}
}

/// A retry checks the immediate successor of the requested revision, however far trust has advanced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> check_successor(expected, current),
    out matches Some(revision) ==> revision == successor,
))]
pub(super) fn successor_to_check<T>(expected: u64, current: u64, successor: T) -> Option<T> {
    if current == expected { None } else { Some(successor) }
}

/// Only a decision accepting the old signature follows it through a rotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> refreshes_decision(accepted),
    out matches Some(signature) ==> signature == renewed,
))]
pub(super) fn renewed_signature<T>(accepted: Option<bool>, renewed: T) -> Option<T> {
    match accepted {
        Some(true) => Some(renewed),
        Some(false) | None => None,
    }
}

/// What a rotation finds at the revision that it expects to replace.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rotation {
    /// The revision is the current one. `same` says that it has the asked roots.
    Current { same: bool },
    /// Another revision followed it. `same` says that this one has the asked roots.
    Replaced { same: bool },
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rotate {
    Write,
    /// This rotation happened already.
    Answer,
    /// Another rotation came first.
    Conflict,
    /// The roots are those that already count.
    Nothing,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> found == (Rotation::Current { same: false }),
    out is Answer <==> found == (Rotation::Replaced { same: true }),
    out is Conflict <==> found == (Rotation::Replaced { same: false }),
    out is Nothing <==> found == (Rotation::Current { same: true }),
))]
pub(super) fn rotating(found: Rotation) -> Rotate {
    match found {
        Rotation::Current { same } => if same { Rotate::Nothing } else { Rotate::Write },
        Rotation::Replaced { same } => if same { Rotate::Answer } else { Rotate::Conflict },
    }
}

/// Whether the entry of a founder went back since `prior` was read. `same` says that both entries are equal, and `same_pool`
/// that they name one pool. An entry may only grow, and a revision never has two contents.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> now < prior || (now == prior && !same) || !same_pool,
))]
pub(super) fn went_back(prior: u64, now: u64, same: bool, same_pool: bool) -> bool {
    now < prior || (now == prior && !same) || !same_pool
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RaiseAction<T> {
    Replay(T),
    Fresh(FreshRaise),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum FreshRaise {
    Apply(u64),
    RevisionConflict,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: control_settlement = RTDB.Cell.Settlement.sameRaise
pub(super) open spec fn same_raise(prior: u64, bound: u64, expected: u64, requested: u64) -> bool {
    prior == expected && bound == requested
}
}

/// A retained decision takes precedence even after another raise changed the current revision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match held {
        Some((decision, prior, bound)) =>
            if same_raise(prior, bound, expected, requested) { Ok(RaiseAction::Replay(decision)) } else { Err(()) },
        None => Ok(RaiseAction::Fresh(if current == expected { FreshRaise::Apply(requested) } else { FreshRaise::RevisionConflict })),
    },
))]
pub(super) fn raise_action<T>(held: Option<(T, u64, u64)>, current: u64, expected: u64, requested: u64) -> Result<RaiseAction<T>, ()> {
    match held {
        Some((decision, prior, bound)) => {
            if prior != expected || bound != requested { Err(()) } else { Ok(RaiseAction::Replay(decision)) }
        }
        None if current == expected => Ok(RaiseAction::Fresh(FreshRaise::Apply(requested))),
        None => Ok(RaiseAction::Fresh(FreshRaise::RevisionConflict)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (watermark < issued)))]
// lean-link: control_settlement = RTDB.Cell.Settlement.liveDecision
pub(super) fn live_decision(issued: i64, watermark: i64) -> bool {
    issued > watermark
}

/// What a decision about a raise says it came to.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Raise {
    /// The entry that stood after it, and whether that declares the asked bound.
    Accepted { revision: u64, bound: bool },
    OtherRevision,
    Lowered,
}

/// Whether a recorded decision agrees with itself. `decided_at` is the revision of the entry that it saw.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match raise {
        Raise::Accepted { revision, bound } => expected == decided_at && bound
            && (revision == decided_at || revision == decided_at + 1),
        Raise::OtherRevision => expected != decided_at,
        Raise::Lowered => expected == decided_at,
    },
))]
pub(super) fn decided(raise: Raise, expected: u64, decided_at: u64) -> bool {
    match raise {
        Raise::Accepted { revision, bound } => expected == decided_at && bound && revision >= decided_at && revision - decided_at <= 1,
        Raise::OtherRevision => expected != decided_at,
        Raise::Lowered => expected == decided_at,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_decision_stays_with_its_entire_request_until_the_watermark_reaches_it() {
    let held = Some((17u8, 3, 42));
    assert!(matches!(raise_action(held, 9, 3, 42), Ok(RaiseAction::Replay(17))));
    assert!(matches!(raise_action(held, 9, 3, 43), Err(())));
    assert!(matches!(raise_action(held, 9, 9, 42), Err(())));
    assert!(matches!(raise_action::<u8>(None, 9, 3, 42), Ok(RaiseAction::Fresh(FreshRaise::RevisionConflict))));
    assert!(matches!(raise_action::<u8>(None, 9, 9, 42), Ok(RaiseAction::Fresh(FreshRaise::Apply(42)))));
    assert!(live_decision(42, 41));
    assert!(!live_decision(42, 42));
}
