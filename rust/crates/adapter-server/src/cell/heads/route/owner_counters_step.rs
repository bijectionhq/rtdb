//! Admission, cursor binding and wake projection shared by the pool feed and owner counter recovery.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A feed can advertise wakes only where the node can also recover a missed page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> watches_pool && reads_seals))]
pub(super) fn counter_installed(watches_pool: bool, reads_seals: bool) -> bool {
    reads_seals && watches_pool
}

/// Both a feed and a recovery page disclose owners across all labels.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unrestricted && capability))]
pub(super) fn counter_reader(capability: bool, unrestricted: bool) -> bool {
    capability && unrestricted
}

/// The counter view discloses every label in the named pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> capability && unrestricted && same_pool,
))]
pub(super) fn counter_reach(capability: bool, unrestricted: bool, same_pool: bool) -> bool {
    same_pool && counter_reader(capability, unrestricted)
}

/// An absent writer (moved or gone) never stands for epoch zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> current == Some(named)))]
pub(super) fn counter_writer(current: Option<u64>, named: u64) -> bool {
    match current {
        Some(epoch) => epoch == named,
        None => false,
    }
}

/// A partial projection keeps its wakes, but leaves the database on the recovery queue.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Ok((wakes, next)) ==> out.0 == wakes && out.1 == (next is Some),
    read is Err ==> out.0@.len() == 0 && out.1,
))]
pub(super) fn counter_projection<W, E>(read: Result<(Vec<W>, Option<u32>), E>) -> (Vec<W>, bool) {
    match read {
        Ok((wakes, next)) => (wakes, next.is_some()),
        Err(_) => (Vec::new(), true),
    }
}

/// A resume is scoped by both the database incarnation and the serving writer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> encoded == Some(incarnation) && writer == serving,
    out matches Some(owner) ==> owner == after,
))]
pub(super) fn counter_resume(
    encoded: Option<[u8; 24]>, incarnation: [u8; 24], writer: u64, serving: u64, after: u32,
) -> Option<u32> {
    let Some(stated) = encoded else { return None };
    let same = stated == incarnation;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same { assert(stated =~= incarnation); }
    }
    if same && writer == serving { Some(after) } else { None }
}

/// The feed clips the database when either budget runs out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> index < 8 && wakes < 128 && visits > 0,
    out matches Some(limit) ==> 0 < limit <= visits && wakes + limit <= 128
        && (limit == visits || wakes + limit == 128),
))]
pub(super) fn wake_budget(index: usize, wakes: usize, visits: usize) -> Option<usize> {
    if index >= 8 || wakes >= 128 || visits == 0 { return None; }
    let remaining = 128 - wakes;
    Some(if visits < remaining { visits } else { remaining })
}

/// The home owner occurs once, at the beginning of a projection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> after is None && limit > 0))]
pub(super) fn visits_home(after: Option<u32>, limit: usize) -> bool {
    after.is_none() && limit != 0
}

/// A due wake always names its actual owner, even for owner zero and a deadline of zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match due {
        None => None,
        Some(at) => Some((Some(scope), Some(owner), at)),
    },
))]
pub(super) fn wake_fields<S>(scope: S, owner: u32, due: Option<i64>) -> Option<(Option<S>, Option<u32>, i64)> {
    match due {
        Some(at) => Some((Some(scope), Some(owner), at)),
        None => None,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_home_wake_preserves_zero_owner_and_signed_due_times() {
        assert_eq!(wake_fields(7, 0, None), None);
        for at in [i64::MIN, 0, i64::MAX] {
            assert_eq!(wake_fields(7, 0, Some(at)), Some((Some(7), Some(0), at)));
        }
    }

    #[test]
    fn counter_recovery_and_the_feed_require_the_same_reader_and_writer() {
        assert!(counter_installed(true, true));
        for (watch, reader) in [(false, true), (true, false), (false, false)] {
            assert!(!counter_installed(watch, reader));
        }
        for capability in [false, true] {
            for unrestricted in [false, true] {
                assert_eq!(counter_reader(capability, unrestricted), capability && unrestricted);
                assert_eq!(counter_reach(capability, unrestricted, true), counter_reader(capability, unrestricted));
                assert!(!counter_reach(capability, unrestricted, false));
            }
        }
        assert!(!counter_writer(None, 0));
        assert!(counter_writer(Some(0), 0));
        assert!(!counter_writer(Some(1), 0));
    }

    #[test]
    fn a_partial_or_failed_projection_requires_recovery() {
        assert_eq!(counter_projection::<_, ()>(Ok((vec![7], Some(0)))), (vec![7], true));
        assert_eq!(counter_projection::<_, ()>(Ok((vec![7], None))), (vec![7], false));
        assert_eq!(counter_projection::<u8, _>(Err(())), (vec![], true));
    }

    #[test]
    fn a_counter_resume_keeps_zero_and_refuses_a_moved_writer_or_database() {
        let incarnation = [3; 24];
        assert_eq!(counter_resume(Some(incarnation), incarnation, 1, 1, 0), Some(0));
        assert_eq!(counter_resume(Some(incarnation), incarnation, 1, 2, 0), None);
        assert_eq!(counter_resume(Some([4; 24]), incarnation, 1, 1, 0), None);
        assert_eq!(counter_resume(None, incarnation, 1, 1, 0), None);
        assert!(!visits_home(Some(0), 32));
    }

    #[test]
    fn wake_visits_stop_at_both_feed_limits() {
        assert_eq!(wake_budget(7, 0, 32), Some(32));
        assert_eq!(wake_budget(7, 127, 32), Some(1));
        assert_eq!(wake_budget(7, 128, 32), None);
        assert_eq!(wake_budget(8, 0, 32), None);
        assert_eq!(wake_budget(0, usize::MAX, 32), None);
    }
}
