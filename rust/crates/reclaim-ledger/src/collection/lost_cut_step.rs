//! Which declared loss a lost cut is of, and what waits for it. Verus area `lost_cut`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_record = RTDB.Reclaim.LossRecord.sameName
pub(super) open spec fn same_loss_name_spec(expected: (u128, u128, u64), recorded: (u128, u128, u64)) -> bool {
    recorded == expected
}

// lean-link: loss_record = RTDB.Reclaim.LossRecord.corroborates
pub(super) open spec fn corroborates_spec(
    recorded: u64, requested: Option<u64>,
) -> bool {
    match requested {
        Some(version) => version == recorded,
        None => true,
    }
}
}

/// Compare names on the same coordinate, either two durable positions or two end versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_loss_name_spec(expected, recorded),
    out <==> (expected == recorded),
))]
pub(super) fn same_loss_name(expected: (u128, u128, u64), recorded: (u128, u128, u64)) -> bool {
    expected.0 == recorded.0 && expected.1 == recorded.1 && expected.2 == recorded.2
}

/// Every read has the proven cut. Whoever records it also read the version at the end of the lost log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> corroborates_spec(recorded, requested),
))]
pub(super) fn corroborates(recorded: u64, requested: Option<u64>) -> bool {
    match requested {
        None => true,
        Some(version) => recorded == version,
    }
}

/// A version can corroborate an exact durable cut, but cannot substitute for its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (expected == recorded && (requested is None || requested == Some(version))),
))]
pub(super) fn loss_match_step(
    expected: (u128, u128, u64), recorded: (u128, u128, u64), version: u64, requested: Option<u64>,
) -> bool {
    same_loss_name(expected, recorded) && corroborates(version, requested)
}

/// Even an incomplete pin list must fit the stored record's bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (format != expected || count > limit),
))]
pub(super) fn lost_cut_header_step(format: u8, expected: u8, count: usize, limit: usize) -> bool {
    format == expected && count <= limit
}

/// Whether nothing of a database may go yet: it was lost, and what was lost with it is not on record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (lost && !recorded)))]
pub(super) fn awaits_cut(lost: bool, recorded: bool) -> bool { lost && !recorded }

/// Whether the ids that are on record name every pin that was lost. One reading that could not name them all settles that for
/// good, and so does one that found more than the record holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (recorded && readable && named <= capacity),
))]
pub(super) fn names_every_pin(recorded: bool, readable: bool, named: usize, capacity: usize) -> bool {
    recorded && readable && named <= capacity
}

/// Joining requests can change the completeness of a bounded list even if all retained ids are unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (same_ids && recorded == complete),
))]
pub(super) fn pin_write_step(same_ids: bool, recorded: bool, complete: bool) -> bool {
    !same_ids || recorded != complete
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::pin_write_step;

    #[test]
    fn unchanged_ids_still_need_a_write_when_the_list_becomes_incomplete() {
        assert!(pin_write_step(true, true, false));
        assert!(pin_write_step(false, false, false));
        assert!(!pin_write_step(true, true, true));
        assert!(!pin_write_step(true, false, false));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(successor == lost),
))]
pub(super) fn distinct_successor(lost: u128, successor: u128) -> bool {
    lost != successor
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CutRefusal { Vanished, Mismatch }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> same == Some(true),
    out == Err(CutRefusal::Vanished) <==> same is None,
    out == Err(CutRefusal::Mismatch) <==> same == Some(false),
))]
pub(super) fn occupied_cut(same: Option<bool>) -> Result<(), CutRefusal> {
    match same {
        Some(true) => Ok(()),
        Some(false) => Err(CutRefusal::Mismatch),
        None => Err(CutRefusal::Vanished),
    }
}
