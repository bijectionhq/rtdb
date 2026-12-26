//! Release decisions for a keeper duty and for the walk back to a pool's last segment.
//! Logkeeper supplies the exact issue time and judges whether its signed absence settles the duty.
//! The margin argument below is mathematical only. RTDB never estimates an issue time from another segment.

#![allow(unexpected_cfgs)]

use super::release_step;
use crate::unread::accounting::{Owes, owes};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: keeper_round = RTDB.Log.KeeperRound.settle
pub(super) open spec fn recorded_release_spec(outstanding: Option<bool>, recorded: bool) -> Option<bool> {
    if outstanding == None { Some(false) }
    else if outstanding == Some(false) && recorded { Some(true) }
    else { None }
}

/// Elapsed time at the keeper, counted without a subtraction that can wrap.
pub(super) proof fn margin_ms(issued: u64, now: u64) -> (elapsed: nat)
    ensures
        now < issued ==> elapsed == 0,
        issued <= now ==> issued + elapsed == now,
{
    if now < issued { 0 } else { (now - issued) as nat }
}

/// The arithmetic premise of an absence judged with a waiting interval.
/// A deadline outside the clock range has not passed, even at the last tick.
pub(super) proof fn issued_by(issued: u64, now: u64, wait: nat) -> (passed: bool)
    ensures passed <==> issued + wait <= now,
{
    let elapsed = margin_ms(issued, now);
    issued <= now && wait <= elapsed
}

}

/// Even a one-millisecond difference identifies a different duty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (stored == observed),
))]
// lean-link: keeper_round = RTDB.Log.KeeperRound.sameIssue
pub(super) fn issued_ms(stored: u64, observed: u64) -> bool {
    stored == observed
}

/// The same port that a fresh inspection would obtain must be available to a release.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_database && same_pool && port is Some,
))]
pub(super) fn owns<T>(port: Option<T>, same_database: bool, same_pool: bool) -> bool {
    release_step::inspection(port, same_database, same_pool).is_some()
}

/// A keeper may be asked once, for the precise store named by the genesis.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (in_genesis && !repeated_keeper),
))]
// lean-link: keeper_round = RTDB.Log.KeeperRound.request
pub(super) fn request_member(in_genesis: bool, repeated_keeper: bool) -> bool {
    in_genesis && !repeated_keeper
}

/// The pairwise check sees only the common prefix. Neither an omitted reply nor a surplus one is silence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (requested == received && in_order),
))]
// lean-link: keeper_round = RTDB.Log.KeeperRound.complete
pub(super) fn complete_round(requested: usize, received: usize, in_order: bool) -> bool {
    in_order && received == requested
}

/// The canonical key is built from the cell and both identifiers in the observed payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_key && trimmed > 0 && bytes <= limit { Some(record) } else { None },
))]
pub(super) fn recorded_destruction<T>(record: T, same_key: bool, trimmed: usize, bytes: usize, limit: usize) -> Option<T> {
    if same_key && trimmed != 0 && bytes <= limit { Some(record) } else { None }
}

/// A keeper can replace its disk, and cells can reuse the same identifiers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_cell && named_keeper == keeper && named_store == store,
))]
pub(super) fn destruction_covers(same_cell: bool, named_keeper: u128, named_store: u128, keeper: u128, store: u128) -> bool {
    same_cell && keeper == named_keeper && store == named_store
}

/// No outstanding duty means the member signed for itself.
/// Only silence and a record of the exact store together authorize release on the operator's word.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == recorded_release_spec(outstanding, recorded),
        out == Some(false) <==> outstanding is None,
        out == Some(true) <==> outstanding == Some(false) && recorded,
        out is None <==> outstanding == Some(true) || (outstanding == Some(false) && !recorded),
))]
pub(super) fn recorded_release(outstanding: Option<bool>, recorded: bool) -> Option<bool> {
    match outstanding {
        None => Some(false),
        Some(answered) => match owes(answered, if recorded { Some(()) } else { None }) {
            Owes::Destroyed(()) => Some(true),
            Owes::Answering | Owes::Silent => None,
        },
    }
}

/// An outstanding store that answers at the last inspection refutes the declared loss.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if answered { Some(keeper) } else { None },
))]
// lean-link: keeper_round = RTDB.Log.KeeperRound.refutingKeeper
pub(crate) fn refuting_keeper(keeper: u128, answered: bool) -> Option<u128> {
    if !answered { return None; }
    Some(keeper)
}

/// A live head in the pool still needs its hold without a walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same_pool && !ended,
))]
pub(super) fn local_head(same_pool: bool, ended: bool) -> bool {
    same_pool && !ended
}

/// Only an empty or inherited image, including a checked parked End at its base, rules out a local chain.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cold_without_own_segment != Some(true),
))]
pub(super) fn uncheckpointed(cold_without_own_segment: Option<bool>) -> bool {
    !matches!(cold_without_own_segment, Some(true))
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Opening<T> {
    Hold,
    Corrupted,
    Follow(T),
}

/// A failed read leaves the hold intact. A successful read naming another segment is corruption.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        read is Err ==> out is Hold,
        read matches Ok((id, segment)) ==> out == if id == named { Opening::Follow(segment) } else { Opening::Corrupted },
))]
pub(super) fn opened<T, E>(named: u128, read: Result<(u128, T), E>) -> Opening<T> {
    match read {
        Err(_) => Opening::Hold,
        Ok((id, segment)) => if id == named { Opening::Follow(segment) } else { Opening::Corrupted },
    }
}

/// An inherited checkpoint belongs to the parent and ends the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_database { Some(checkpoint) } else { None },
))]
pub(super) fn checkpoint_route<T>(checkpoint: T, same_database: bool) -> Option<T> {
    if same_database { Some(checkpoint) } else { None }
}

/// The request names this database and only members of the duty. Logkeeper checks its key in the same call.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (duty_here && members),
))]
// lean-link: keeper_round = RTDB.Log.KeeperRound.scope
pub(super) fn in_scope(duty_here: bool, members: bool) -> bool {
    duty_here && members
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn release_binds_the_exact_issue_database_and_members() {
        assert_eq!(refuting_keeper(u128::MAX, true), Some(u128::MAX));
        assert_eq!(refuting_keeper(0, false), None);
        assert!(issued_ms(u64::MAX, u64::MAX));
        assert!(!issued_ms(6, 5));
        assert!(!issued_ms(5, 6));
        assert!(in_scope(true, true));
        assert!(!in_scope(false, true));
        assert!(!in_scope(true, false));
        assert!(!owns(Some(1), true, false));
        assert!(!owns(None::<u8>, true, true));
    }

    #[test]
    fn a_failed_open_keeps_the_hold_but_a_fork_stops_at_its_parent() {
        assert_eq!(opened::<u8, _>(1, Err(())), Opening::Hold);
        assert_eq!(opened::<_, ()>(1, Ok((2, 8))), Opening::Corrupted);
        assert_eq!(opened::<_, ()>(1, Ok((1, 8))), Opening::Follow(8));
        assert_eq!(checkpoint_route(2, false), None);
        assert_eq!(checkpoint_route(2, true), Some(2));
        assert!(!uncheckpointed(Some(true)));
        assert!(uncheckpointed(Some(false)));
        assert!(uncheckpointed(None));
        assert!(local_head(true, false));
        assert!(!local_head(true, true));
    }
}
