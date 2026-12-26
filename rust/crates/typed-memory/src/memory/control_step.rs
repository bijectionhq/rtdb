//! Replay decisions shared by register and collection records.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Reopening an older checkpoint can add retained history, never remove it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (retained <= recorded && recorded <= head),
))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.registerFloor
pub(super) fn register_floor(retained: u64, recorded: u64, head: u64) -> bool {
    recorded >= retained && recorded <= head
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
    out == (prior is None || prior->0 < offered),
))]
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
