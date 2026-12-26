//! Admission of a single held-copy step and its matching receipt.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One effect of a record that claims to have written held copies.
pub(crate) enum CopyEffect {
    Held { marked: bool },
    Auxiliary { stored: bool },
    Other { tally: bool, preparation: bool },
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: erase_admission = RTDB.Writer.EraseAdmission.counted
pub open spec fn copies_match_spec(put: u64, copies: u64) -> bool { put == copies }

// lean-link: erase_admission = RTDB.Writer.EraseAdmission.retainCopy
pub open spec fn keep_copy_spec<E>(closed: Result<bool, E>) -> Result<bool, E> {
    match closed {
        Err(reason) => Err(reason),
        Ok(erased) => if erased { Ok(false) } else { Ok(true) },
    }
}

pub open spec fn removable(stored: bool, puts_held: bool) -> bool { stored && !puts_held }

pub open spec fn removal(part: u64, named: u64, confined: bool) -> bool { part == named && confined }

pub open spec fn receipt(then_arm: bool, deadline: bool, erases: bool, adapter: bool) -> bool {
    !adapter && then_arm && deadline == erases
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if another { None } else { first },
))]
// lean-link: erase_admission = RTDB.Writer.EraseAdmission.uniqueStep
pub(crate) fn single_step<T>(first: Option<T>, another: bool) -> Option<T> {
    if another { None } else { first }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if carries_unit && put < u64::MAX { Some((put + 1) as u64) } else { None },
))]
pub(crate) fn count_copy(put: u64, carries_unit: bool) -> Option<u64> {
    if carries_unit && put < u64::MAX { Some(put + 1) } else { None }
}

/// Count only marked primary puts. An unrelated write or an overflowing count refuses the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match effect {
        CopyEffect::Held { marked } => if marked && put < u64::MAX { Some((put + 1) as u64) } else { None },
        CopyEffect::Auxiliary { stored } => if stored { Some(put) } else { None },
        CopyEffect::Other { tally, preparation } => if tally || preparation { Some(put) } else { None },
    },
))]
pub(crate) fn count_effect(put: u64, effect: CopyEffect) -> Option<u64> {
    match effect {
        CopyEffect::Held { marked } => count_copy(put, marked),
        CopyEffect::Auxiliary { stored } => if stored { Some(put) } else { None },
        CopyEffect::Other { tally, preparation } => {
            if bookkeeping(tally, preparation) { Some(put) } else { None }
        }
    }
}

/// A missing erase answer must be retried before a copy can be written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == keep_copy_spec(closed),
))]
pub(crate) fn keep_copy<E>(closed: Result<bool, E>) -> Result<bool, E> {
    match closed {
        Ok(true) => Ok(false),
        Ok(false) => Ok(true),
        Err(error) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == copies_match_spec(put, copies),
))]
pub(crate) fn copies_match(put: u64, copies: u64) -> bool {
    put == copies
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> removable(stored, puts_held),
))]
pub(crate) fn removal_write(stored: bool, puts_held: bool) -> bool {
    stored && !puts_held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (tally || preparation),
))]
pub(crate) fn bookkeeping(tally: bool, preparation: bool) -> bool {
    tally || preparation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> removal(part, named, confined),
))]
pub(crate) fn removal_matches(part: u64, named: u64, confined: bool) -> bool {
    part == named && confined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (canonical && slot && fingerprint),
))]
// lean-link: erase_admission = RTDB.Writer.EraseAdmission.sameOrder
pub(crate) fn same_order(canonical: bool, slot: bool, fingerprint: bool) -> bool {
    canonical && slot && fingerprint
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> receipt(then_arm, deadline, erases, adapter),
))]
pub(crate) fn receipt_matches(then_arm: bool, deadline: bool, erases: bool, adapter: bool) -> bool {
    then_arm && deadline == erases && !adapter
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(edits || floors || settlement),
))]
pub(crate) fn clean_metadata(edits: bool, floors: bool, settlement: bool) -> bool {
    !edits && !floors && !settlement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (admitted <= committed),
))]
pub(crate) fn in_time(admitted: i64, committed: i64) -> bool {
    admitted <= committed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_marked_put_increments_and_other_effects_must_belong_to_the_preparation() {
        use CopyEffect::*;
        assert_eq!(count_effect(4, Held { marked: true }), Some(5));
        assert_eq!(count_effect(4, Held { marked: false }), None);
        assert_eq!(count_effect(u64::MAX, Held { marked: true }), None);
        assert_eq!(count_effect(4, Auxiliary { stored: true }), Some(4));
        assert_eq!(count_effect(4, Auxiliary { stored: false }), None);
        assert_eq!(count_effect(4, Other { tally: false, preparation: true }), Some(4));
        assert_eq!(count_effect(4, Other { tally: true, preparation: false }), Some(4));
        assert_eq!(count_effect(4, Other { tally: false, preparation: false }), None);
    }

    #[test]
    fn a_copy_needs_a_clear_read() {
        assert_eq!(keep_copy::<u8>(Ok(false)), Ok(true));
        assert_eq!(keep_copy::<u8>(Ok(true)), Ok(false));
        assert_eq!(keep_copy(Err(7)), Err(7));
    }
}
