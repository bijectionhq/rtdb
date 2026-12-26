//! Replay decisions shared by register and collection records.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Journal and control tags both occupy a fixed suffix of the sealed record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (width <= bytes),
    out matches Some(end) ==> end as int + width as int == bytes && end <= bytes,
))]
pub(super) fn body_end(bytes: usize, width: usize) -> Option<usize> {
    if bytes < width { None } else { Some(bytes - width) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (signed@ == actual@)))]
pub(super) fn same_digest(signed: &[u8], actual: &[u8]) -> bool {
    if signed.len() != actual.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= signed@.len(),
            signed@.len() == actual@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] signed@[i]) == actual@[i],
        decreases signed@.len() - at,
    ))]
    while at < signed.len() {
        if signed[at] != actual[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(signed@[at as int] != actual@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(signed@ =~= actual@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (action == kind && same_parent && same_witness),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.controlHeader
pub(super) fn follows(action: u8, kind: u8, same_parent: bool, same_witness: bool) -> bool {
    same_parent && same_witness && action == kind
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (trailing == 0)))]
pub(super) fn read_out(trailing: usize) -> bool {
    trailing == 0
}

/// An unwitnessed database and the earliest representable witness are distinct.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (snapshot == expected)))]
pub(super) fn witnessed_at(snapshot: Option<i64>, expected: Option<i64>) -> bool {
    match (snapshot, expected) {
        (Some(at), Some(time)) => at == time,
        (None, None) => true,
        (Some(_), None) => false,
        (None, Some(_)) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (trailing == 0 && snapshot == prior),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.registerPayload
pub(super) fn register_fits(trailing: usize, snapshot: Option<i64>, prior: Option<i64>) -> bool {
    read_out(trailing) && witnessed_at(snapshot, prior)
}

/// A pin operation cannot silently include a clock advance or a collection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_database && same_witness && prior == current),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.registerBasis
pub(super) fn basis_stands(same_database: bool, same_witness: bool, prior: u64, current: u64) -> bool {
    prior == current && same_database && same_witness
}

pub(super) enum StationaryEntry { Invalid, Unchanged, Journal }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Invalid) == !same_parent,
    (out is Unchanged) == (same_parent && same_register),
    (out is Journal) == (same_parent && !same_register),
))]
pub(super) fn stationary_entry(same_parent: bool, same_register: bool) -> StationaryEntry {
    if !same_parent { StationaryEntry::Invalid }
    else if same_register { StationaryEntry::Unchanged }
    else { StationaryEntry::Journal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if expected_parent { time } else { None }),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.advancedEntry
pub(super) fn advanced_entry(expected_parent: bool, time: Option<i64>) -> Option<i64> {
    if !expected_parent { None } else { time }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match position { Some(next) => next, None => head }),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.registerHead
pub(super) fn register_head(head: u64, position: Option<u64>) -> u64 {
    match position { None => head, Some(next) => next }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (changed > 0)))]
pub(super) fn owes_firing(changed: usize) -> bool {
    changed != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (changed > 0 && trailing == 0),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.firingPayload
pub(super) fn fires(changed: usize, trailing: usize) -> bool {
    trailing == 0 && changed != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (observed == recorded && same_clamp),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.collectionAdmitted
pub(super) fn collection_admitted(observed: u64, recorded: u64, same_clamp: bool) -> bool {
    same_clamp && recorded == observed
}

/// Reopening an older checkpoint can add retained history, never remove it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (retained <= recorded && recorded <= head),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.registerFloor
pub(super) fn register_floor(retained: u64, recorded: u64, head: u64) -> bool {
    recorded >= retained && recorded <= head
}

/// Only an older checkpoint needs the collection that preceded this register.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (retained < recorded)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.needsCollection
pub(super) fn raises_floor(retained: u64, recorded: u64) -> bool {
    recorded > retained
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (observed == recorded)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.restoredFloor
pub(super) fn floor_agrees(observed: u64, recorded: u64) -> bool {
    observed == recorded
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.collectionFits
pub(super) open spec fn collection_fits(retained: u64, recorded: u64, requested: u64, head: u64, trailing: usize) -> bool {
    trailing == 0 && retained <= recorded && recorded <= head && requested <= head
}
}

/// A request below an already raised floor must reconstruct that floor even
/// when replay starts from an older checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == collection_fits(retained, recorded, requested, head, trailing),
    out matches Some(target) ==> target == (if requested < recorded { recorded } else { requested }),
    out matches Some(target) ==> retained <= target && target <= head,
))]
pub(super) fn collection_request(
    retained: u64, recorded: u64, requested: u64, head: u64, trailing: usize,
) -> Option<u64> {
    if trailing != 0 || !register_floor(retained, recorded, head) || requested > head {
        return None;
    }
    Some(if requested < recorded { recorded } else { requested })
}

/// A clock record always advances the observed lower bound, including on replay.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match prior { None => true, Some(lower) => lower < offered }),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.advancesClock
pub(super) fn advances_clock(prior: Option<i64>, offered: i64) -> bool {
    match prior {
        Some(lower) => offered > lower,
        None => true,
    }
}

pub(super) enum RegisterMotion { Stationary, Advance, Invalid }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Stationary) == (previous == current),
    (out is Advance) == (current as int == previous as int + 1),
    (out is Invalid) == (current < previous || current as int > previous as int + 1),
))]
pub(super) fn register_motion(previous: u64, current: u64) -> RegisterMotion {
    if previous == current {
        RegisterMotion::Stationary
    } else if previous < u64::MAX && previous + 1 == current {
        RegisterMotion::Advance
    } else {
        RegisterMotion::Invalid
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn replay_recovers_prior_collection_without_rewinding_or_passing_head() {
    assert_eq!(collection_request(2, 6, 4, 9, 0), Some(6));
    assert_eq!(collection_request(6, 6, 9, 9, 0), Some(9));
    assert_eq!(collection_request(7, 6, 9, 9, 0), None);
    assert_eq!(collection_request(2, 6, 10, 9, 0), None);
    assert_eq!(collection_request(2, 10, 6, 9, 0), None);
    assert_eq!(collection_request(2, 6, 4, 9, 1), None);
    assert!(matches!(register_motion(u64::MAX, u64::MAX), RegisterMotion::Stationary));
    assert!(matches!(register_motion(u64::MAX, 0), RegisterMotion::Invalid));
    assert!(matches!(register_motion(u64::MAX - 1, u64::MAX), RegisterMotion::Advance));
    assert!(advances_clock(None, i64::MIN));
    assert!(!advances_clock(Some(i64::MAX), i64::MAX));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn replay_keeps_the_exact_clock_and_restores_a_missing_floor_only_once() {
    assert!(register_fits(0, None, None));
    assert!(register_fits(0, Some(i64::MIN), Some(i64::MIN)));
    assert!(!register_fits(1, None, None));
    assert!(!register_fits(0, Some(i64::MIN), None));
    assert!(!register_fits(0, None, Some(i64::MIN)));
    assert!(!register_fits(0, Some(1), Some(2)));
    assert!(raises_floor(0, u64::MAX));
    assert!(!raises_floor(u64::MAX, u64::MAX));
    assert!(!raises_floor(u64::MAX, 0));
    assert!(!floor_agrees(2, 3));
    assert!(!floor_agrees(4, 3));
    assert!(floor_agrees(3, 3));
    assert!(!owes_firing(0));
    assert!(owes_firing(1));
    assert_eq!(owes_firing(usize::MAX), fires(usize::MAX, 0));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn every_decision_keeps_its_predecessor_and_uses_the_entire_record() {
    assert_eq!(body_end(30, 31), None);
    assert_eq!(body_end(31, 31), Some(0));
    assert_eq!(body_end(usize::MAX, 31), Some(usize::MAX - 31));
    assert!(same_digest(&[8; 32], &[8; 32]));
    assert!(!same_digest(&[8; 31], &[8; 32]));
    let mut changed = [8; 32];
    changed[31] = 9;
    assert!(!same_digest(&[8; 32], &changed));
    assert!(follows(2, 2, true, true));
    assert!(!follows(2, 1, true, true));
    assert!(!follows(2, 2, false, true));
    assert!(!follows(2, 2, true, false));
    assert!(basis_stands(true, true, 5, 5));
    assert!(!basis_stands(false, true, 5, 5));
    assert!(!basis_stands(true, false, 5, 5));
    assert!(!basis_stands(true, true, 5, 6));
    assert!(matches!(stationary_entry(false, true), StationaryEntry::Invalid));
    assert!(matches!(stationary_entry(true, true), StationaryEntry::Unchanged));
    assert!(matches!(stationary_entry(true, false), StationaryEntry::Journal));
    assert_eq!(advanced_entry(false, Some(1)), None);
    assert_eq!(advanced_entry(true, None), None);
    assert_eq!(advanced_entry(true, Some(i64::MIN)), Some(i64::MIN));
    assert_eq!(register_head(5, None), 5);
    assert_eq!(register_head(5, Some(6)), 6);
    assert!(fires(1, 0));
    assert!(!fires(0, 0));
    assert!(!fires(1, 1));
    assert!(collection_admitted(6, 6, true));
    assert!(!collection_admitted(6, 6, false));
    assert!(!collection_admitted(5, 6, true));
}
