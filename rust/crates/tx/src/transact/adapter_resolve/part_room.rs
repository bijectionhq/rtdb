//! How many versions of one row a part of an erase names, and which postings of the row go with them.
//!
//! An erase that does not fit one record names its versions over several. A part that names none of them would never end the
//! erase, and one that names more than the record holds could never be written. The next part finds the versions that are left
//! by the postings of the units they carry, so a posting that goes too early leaves erased content behind. The Verus area
//! `erase_part` proves these rules over this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Read one version past the maximum affordable count so a full part can distinguish a longer history.
/// An address-space limit caps the probe even when the byte budget can hold more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires each > 0,
    ensures
        out > 0,
        out as int == if budget / each < usize::MAX { budget / each + 1 } else { usize::MAX as int },
))]
pub(super) fn history_probe(budget: u64, each: u64) -> usize {
    let count = budget / each;
    if count >= usize::MAX as u64 { usize::MAX } else { count as usize + 1 }
}

/// Charge the row once, then every named version. Saturation keeps a large first row from reopening the budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if spent + row + each * named <= u64::MAX {
            spent + row + each * named
        } else { u64::MAX as int },
))]
pub(super) fn charge_versions(spent: u64, row: u64, each: u64, named: u64) -> u64 {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= each * named) by (nonlinear_arith) requires 0 <= each, 0 <= named;
    }
    spent.saturating_add(row).saturating_add(each.saturating_mul(named))
}

/// How many of a row's `versions` versions still fit a part of `budget` bytes that took `spent`, where the row takes `row`
/// and each version `each`. `None` leaves the row to the next part. A part that took nothing yet always takes a version, and
/// only such a part splits a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires each > 0, versions > 0,
    ensures
        out is None ==> spent > 0,
        {
            let rest = if spent + row > budget { 0int } else { budget - spent - row };
            let capacity = rest / (each as int);
            if capacity >= versions {
                out == Some(versions)
            } else if spent > 0 {
                out is None
            } else {
                out matches Some(named) && named as int == (if capacity == 0 { 1int } else { capacity })
            }
        },
        out matches Some(named) ==> {
            &&& 0 < named <= versions
            &&& named < versions ==> spent == 0
            &&& spent + row + each * named <= budget || spent == 0 && named == 1
        },
))]
pub(super) fn versions_that_fit(budget: u64, spent: u64, row: u64, each: u64, versions: usize) -> Option<usize> {
    let rest = budget.saturating_sub(spent).saturating_sub(row);
    let room = rest / each;
    if room < versions as u64 {
        if spent != 0 { return None; }
        if room == 0 { return Some(1); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(each * room <= rest) by (nonlinear_arith) requires room == rest / each, each > 0;
        }
        return Some(room as usize);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(each * versions <= rest) by (nonlinear_arith) requires versions <= room, room == rest / each, each > 0;
    }
    Some(versions)
}

/// The most rows that a part reads at once.
const MOST_ROWS: usize = 4096;

/// How many rows a part reads next, after `rows` rows whose histories took `read` bytes: those that fit `limit` if each is as
/// long as those were, and only one where the part goes `singly`. Zero ends the part. A part that is still `empty` reads on past
/// the limit, because one that named nothing and ended would be followed by another that reads the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= 4096,
        (out == 0) <==> !empty && rows > 0 && read >= limit,
        rows == 0 ==> out == (if singly { 1usize } else { 64usize }),
        rows > 0 && read >= limit && empty ==> out == 1,
        singly || rows > 0 && read >= limit ==> out <= 1,
))]
pub(super) fn rows_to_read(read: u64, rows: usize, limit: u64, empty: bool, singly: bool) -> usize {
    if rows == 0 { return if singly { 1 } else { 64 }; }
    if read >= limit { return if empty { 1 } else { 0 }; }
    if singly { return 1; }
    let each = (read / rows as u64).saturating_add(1);
    let room = (limit - read) / each;
    if room == 0 { 1 } else if room > MOST_ROWS as u64 { MOST_ROWS } else { room as usize }
}

#[cfg(verus_keep_ghost)]
verus! {

/// A version from the `from`-th on carries `unit`.
pub open spec fn carried_from(carried: Seq<Vec<usize>>, from: int, unit: usize) -> bool {
    exists|at: int| #![trigger carried[at]] from <= at < carried.len() && carried[at]@.contains(unit)
}

/// Every version carries only the first `units` units.
pub open spec fn numbered(carried: Seq<Vec<usize>>, units: usize) -> bool {
    forall|at: int, unit: usize| 0 <= at < carried.len() && #[trigger] carried[at]@.contains(unit) ==> unit < units
}

}

/// Which of a row's `units` units a version still carries once a part named the `named` oldest. `carried` holds the numbers of
/// the units of the oldest versions, oldest first, and `later` those of the units of every newer one, which the part read
/// without holding the versions. The posting of any other unit goes with this part.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires named <= carried@.len(), numbered(carried@, units), forall|at: int| 0 <= at < later@.len() ==> #[trigger] later@[at] < units,
    ensures
        out@.len() == units,
        forall|unit: usize| unit < units ==> #[trigger] out@[unit as int] == (carried_from(carried@, named as int, unit) || later@.contains(unit)),
))]
pub(super) fn units_left(carried: &[Vec<usize>], later: &[usize], named: usize, units: usize) -> Vec<bool> {
    let mut left = vec![false; units];
    let mut told = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            told <= later@.len(), left@.len() == units,
            forall|at: int| 0 <= at < later@.len() ==> #[trigger] later@[at] < units,
            forall|unit: usize| unit < units ==> #[trigger] left@[unit as int] == later@.take(told as int).contains(unit),
        decreases later@.len() - told,
    ))]
    while told < later.len() {
        let unit = later[told];
        left[unit] = true;
        #[cfg(verus_keep_ghost)]
        proof! {
            let before = later@.take(told as int);
            let after = later@.take(told + 1);
            assert(after[told as int] == unit);
            assert forall|other: usize| other < units implies #[trigger] left@[other as int] == after.contains(other) by {
                if before.contains(other) {
                    let seen = choose|seen: int| 0 <= seen < before.len() && before[seen] == other;
                    assert(after[seen] == other);
                }
                if other != unit && after.contains(other) {
                    let seen = choose|seen: int| 0 <= seen < after.len() && after[seen] == other;
                    assert(before[seen] == other);
                }
            }
        }
        told += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(later@.take(later@.len() as int) =~= later@); }
    let mut at = carried.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            named <= at <= carried@.len(), left@.len() == units, numbered(carried@, units),
            forall|unit: usize| unit < units ==> #[trigger] left@[unit as int] == (carried_from(carried@, at as int, unit) || later@.contains(unit)),
        decreases at,
    ))]
    while at > named {
        at -= 1;
        let version = &carried[at];
        let mut next = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at < carried@.len(), version@ == carried@[at as int]@, next <= version@.len(),
                left@.len() == units, numbered(carried@, units),
                forall|unit: usize| unit < units ==> #[trigger] left@[unit as int]
                    == (carried_from(carried@, at + 1, unit) || version@.take(next as int).contains(unit) || later@.contains(unit)),
            decreases version@.len() - next,
        ))]
        while next < version.len() {
            let unit = version[next];
            #[cfg(verus_keep_ghost)]
            proof! { assert(carried@[at as int]@.contains(unit)); }
            left[unit] = true;
            #[cfg(verus_keep_ghost)]
            proof! {
                let before = version@.take(next as int);
                let after = version@.take(next + 1);
                assert(after[next as int] == unit);
                assert forall|other: usize| other < units implies #[trigger] left@[other as int]
                    == (carried_from(carried@, at + 1, other) || after.contains(other) || later@.contains(other)) by {
                    if before.contains(other) {
                        let seen = choose|seen: int| 0 <= seen < before.len() && before[seen] == other;
                        assert(after[seen] == other);
                    }
                    if other != unit && after.contains(other) {
                        let seen = choose|seen: int| 0 <= seen < after.len() && after[seen] == other;
                        assert(before[seen] == other);
                    }
                }
            }
            next += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(version@.take(version@.len() as int) =~= version@);
            assert forall|unit: usize| unit < units implies #[trigger] left@[unit as int]
                == (carried_from(carried@, at as int, unit) || later@.contains(unit)) by {
                if carried_from(carried@, at as int, unit) {
                    let holder = choose|holder: int| #![trigger carried@[holder]]
                        at <= holder < carried@.len() && carried@[holder]@.contains(unit);
                    if holder > at { assert(carried_from(carried@, at + 1, unit)); }
                }
                if carried_from(carried@, at + 1, unit) {
                    let holder = choose|holder: int| #![trigger carried@[holder]]
                        at + 1 <= holder < carried@.len() && carried@[holder]@.contains(unit);
                    assert(at <= holder && carried@[holder]@.contains(unit));
                }
                if version@.contains(unit) { assert(carried@[at as int]@.contains(unit)); }
            }
        }
    }
    left
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_part = RTDB.Erase.PartRead.historyLimit
pub closed spec fn history_limit_spec(changed: bool, probe: usize, full: usize) -> usize {
    if changed { full } else { probe }
}

// lean-link: erase_part = RTDB.Erase.PartRead.mayLimitHistory
pub closed spec fn may_limit_history_spec(changed: bool) -> bool {
    !changed
}

// lean-link: erase_part = RTDB.Erase.PartRead.removePosting
pub closed spec fn remove_posting_spec(remaining: Option<bool>) -> bool {
    match remaining {
        Some(carried) => !carried,
        None => false,
    }
}

// lean-link: erase_part = RTDB.Erase.PartRead.rowComplete
pub closed spec fn row_complete_spec(named: usize, loaded: usize, beyond: usize) -> bool {
    named == loaded && beyond == 0
}

}

/// A row changed by this submission must expose its entire carrier history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == history_limit_spec(changed, probe, usize::MAX),
))]
pub(super) fn history_limit(changed: bool, probe: usize) -> usize {
    if may_limit_history(changed) { probe } else { usize::MAX }
}

/// Only a names-only read of an unchanged application row can defer versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == may_limit_history_spec(changed)))]
pub(super) fn may_limit_history(changed: bool) -> bool {
    !changed
}

/// Only a known absence of later carriers permits removing the posting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == remove_posting_spec(remaining)))]
pub(super) fn remove_posting(remaining: Option<bool>) -> bool {
    matches!(remaining, Some(false))
}

/// Use only the carrier bit for this digest. An unmapped number keeps its posting.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (unit < left@.len() && !left@[unit as int]),
))]
pub(super) fn retire_numbered_posting(left: &[bool], unit: usize) -> bool {
    let remaining = if unit < left.len() { Some(left[unit]) } else { None };
    remove_posting(remaining)
}

/// A full prefix can still leave versions for the next part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == row_complete_spec(named, loaded, beyond)))]
pub(super) fn row_complete(named: usize, loaded: usize, beyond: usize) -> bool {
    beyond == 0 && named == loaded
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_carrier_number_never_retires_a_posting() {
        assert!(!retire_numbered_posting(&[], 0));
        assert!(retire_numbered_posting(&[false, true], 0));
        assert!(!retire_numbered_posting(&[false, true], 1));
        assert!(!retire_numbered_posting(&[false, true], 2));
        assert!(!remove_posting(None));
        assert!(!remove_posting(Some(true)));
        assert!(remove_posting(Some(false)));
    }

    #[test]
    fn changed_rows_read_past_the_probe() {
        let probe = history_probe(64, 32);
        assert_eq!(history_limit(false, probe), 3);
        assert_eq!(history_limit(true, probe), usize::MAX);
        assert_eq!(history_limit(false, usize::MAX), usize::MAX);
    }

    #[test]
    fn history_reads_one_past_a_full_part_and_saturates() {
        assert_eq!(history_probe(0, 32), 1);
        assert_eq!(history_probe(63, 32), 2);
        assert_eq!(history_probe(64, 32), 3);
        assert_eq!(history_probe(u64::MAX, 1), usize::MAX);
    }

    #[test]
    fn row_and_version_charges_cannot_wrap() {
        assert_eq!(charge_versions(5, 6, 32, 2), 75);
        assert_eq!(charge_versions(u64::MAX - 1, 2, 1, 1), u64::MAX);
        assert_eq!(charge_versions(0, 0, u64::MAX, 2), u64::MAX);
        assert_eq!(charge_versions(1, 2, u64::MAX - 2, 1), u64::MAX);
    }
}
