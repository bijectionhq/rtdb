//! Decisions by which an erase can be overlooked: a file that holds an erased version is passed over, a missing ledger entry is excused too early,
//! or a loss that took an erase is recorded without an alert.
//!
//! Verus area `overlooked_erase`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// An erase at `t_e` can have ended a version from `at`: it ends every version up to `t_e`, and by name single versions, the
/// newest of them from `last_named`.
pub(crate) open spec fn may_be_ended(at: int, t_e: i64, last_named: Option<i64>) -> bool {
    at <= t_e || (last_named is Some && at <= last_named->0)
}

/// The position through which nothing of a lost database can be missing: its relatives have each erase up to its mark, and
/// its successor each one up to the point that survived.
pub(crate) open spec fn known_through(erased_through: Option<u64>, durable: Option<u64>) -> int {
    let marked = if erased_through is Some { erased_through->0 as int } else { 0 };
    let survived = if durable is Some { durable->0 as int } else { 0 };
    if marked < survived { survived } else { marked }
}

}

/// Whether a file whose oldest version is from `earliest` can hold a version that an erase at `t_e` ended. `last_named` is
/// the time of the newest version that the erase names by itself. A file that does not tell its oldest version can.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (earliest is None || may_be_ended(earliest->0 as int, t_e, last_named)),
))]
pub(crate) fn reaches_back(earliest: Option<i64>, t_e: i64, last_named: Option<i64>) -> bool {
    match earliest {
        None => true,
        Some(earliest) => earliest <= t_e || match last_named {
            Some(last) => earliest <= last,
            None => false,
        },
    }
}

/// Whether a declared loss is known to have taken an erase from the relatives of the lost database: its ledger `named` one
/// past its mark, or its End knew of a masking record that neither the mark nor the point that survived reaches. All three
/// are log positions of the lost database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (named || last_masking > known_through(erased_through, durable)),
))]
pub(crate) fn took_an_erase(named: bool, last_masking: u64, erased_through: Option<u64>, durable: Option<u64>) -> bool {
    let marked = match erased_through { Some(at) => at, None => 0 };
    let survived = match durable { Some(at) => at, None => 0 };
    named || (last_masking > marked && last_masking > survived)
}

/// A lost entry can no longer supply names. Every other failure stops the recording pass with its original error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if permanent { Ok(None) } else { Err(error) },
))]
pub(crate) fn unread_entry<T, E>(permanent: bool, error: E) -> Result<Option<T>, E> {
    if permanent { Ok(None) } else { Err(error) }
}

/// The spent id outlasts the disposal record. Until then both pieces of evidence are required.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !spent && (!admitted || !closed_and_free),
))]
pub(crate) fn sweep_begun(spent: bool, admitted: bool, closed_and_free: bool) -> bool {
    spent || (admitted && closed_and_free)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_live_id_needs_both_disposal_and_closure_before_a_gap_is_excused() {
        assert!(!sweep_begun(false, true, false));
        assert!(!sweep_begun(false, false, true));
        assert!(sweep_begun(false, true, true));
        assert!(sweep_begun(true, false, false));
    }

    #[test]
    fn a_file_is_passed_over_only_if_each_of_its_versions_follows_the_erase_and_every_version_it_names() {
        assert!(reaches_back(None, 100, None));
        assert!(reaches_back(Some(100), 100, None));
        assert!(!reaches_back(Some(101), 100, None));
        assert!(reaches_back(Some(101), 100, Some(101)));
        assert!(!reaches_back(Some(102), 100, Some(101)));
    }

    #[test]
    fn a_loss_is_silent_only_if_the_mark_or_the_surviving_point_reaches_the_last_masking_record() {
        assert!(took_an_erase(true, 0, Some(9), Some(9)));
        assert!(took_an_erase(false, 5, None, None));
        assert!(took_an_erase(false, 5, Some(4), Some(3)));
        assert!(!took_an_erase(false, 5, Some(5), None));
        assert!(!took_an_erase(false, 5, None, Some(5)));
        assert!(!took_an_erase(false, 0, None, None));
    }
}
