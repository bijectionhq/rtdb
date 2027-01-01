//! When a submission is one page of the writer's upkeep: it stands alone, and its entries are in one strict order.
//!
//! The same page then has one encoding, so a page that is ordered again is the same request.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// `before` answers `out` on the row `i` and the one after it.
pub(super) open spec fn step<T, F: Fn(&T, &T) -> bool>(before: F, rows: Seq<T>, i: int, out: bool) -> bool {
    call_ensures(before, (&rows[i], &rows[i + 1]), out)
}

pub(super) open spec fn asked<T, F: Fn(&T, &T) -> bool>(before: F) -> bool {
    forall|a: &T, b: &T| #[trigger] call_requires(before, (a, b))
}
}

/// Whether a submission holds one operation and nothing that guards it, chooses between arms or limits its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (operations == 1 && guards == 0 && !within)))]
// lean-link: submit_order = RTDB.Transaction.Submission.isolated
pub(super) fn is_alone(operations: usize, guards: usize, within: bool) -> bool {
    operations == 1 && guards == 0 && !within
}

/// Whether a page holds something and no more than `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (0 < entries && entries <= most)))]
// lean-link: submit_order = RTDB.Transaction.Submission.filled
pub(super) fn is_filled(entries: usize, most: usize) -> bool { entries != 0 && entries <= most }

/// Whether each row comes `before` the next one, so that none repeats.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires asked::<T, F>(*before),
    ensures
        out ==> forall|i: int| 0 <= i < rows@.len() - 1 ==> #[trigger] step(*before, rows@, i, true),
        !out ==> exists|i: int| 0 <= i < rows@.len() - 1 && #[trigger] step(*before, rows@, i, false),
))]
pub(super) fn ascends<T, F: Fn(&T, &T) -> bool>(rows: &[T], before: &F) -> bool {
    if rows.is_empty() { return true; }
    let mut next = 1;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= next <= rows@.len(),
            asked::<T, F>(*before),
            forall|i: int| 0 <= i < next - 1 ==> #[trigger] step(*before, rows@, i, true),
        decreases rows@.len() - next,
    ))]
    while next < rows.len() {
        let ordered = before(&rows[next - 1], &rows[next]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(step(*before, rows@, next - 1, ordered)); }
        if !ordered { return false; }
        next += 1;
    }
    true
}

/// Whether `keys` are in order, all after the key `after`, and none past `through`, which itself lies after `after`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires asked::<K, F>(*before),
    ensures
        out ==> {
            &&& forall|i: int| 0 <= i < keys@.len() - 1 ==> #[trigger] step(*before, keys@, i, true)
            &&& after is Some && keys@.len() > 0 ==> call_ensures(*before, (after->0, &keys@[0]), true)
            &&& after is Some && through is Some ==> call_ensures(*before, (after->0, through->0), true)
            &&& through is Some && keys@.len() > 0 ==> call_ensures(*before, (through->0, &keys@[keys@.len() - 1]), false)
        },
        !out ==> {
            ||| exists|i: int| 0 <= i < keys@.len() - 1 && #[trigger] step(*before, keys@, i, false)
            ||| after is Some && keys@.len() > 0 && call_ensures(*before, (after->0, &keys@[0]), false)
            ||| after is Some && through is Some && call_ensures(*before, (after->0, through->0), false)
            ||| through is Some && keys@.len() > 0 && call_ensures(*before, (through->0, &keys@[keys@.len() - 1]), true)
        },
))]
pub(super) fn lies_between<K, F: Fn(&K, &K) -> bool>(after: Option<&K>, keys: &[K], through: Option<&K>, before: &F) -> bool {
    if !ascends(keys, before) { return false; }
    if let Some(after) = after {
        if !keys.is_empty() && !before(after, &keys[0]) { return false; }
        if let Some(through) = through {
            if !before(after, through) { return false; }
        }
    }
    if let Some(through) = through {
        if !keys.is_empty() && before(through, &keys[keys.len() - 1]) { return false; }
    }
    true
}

/// Whether a kept receipt tells its reader nothing but where it was applied: the request is erases and nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (guards == 0 && only_erases)))]
// lean-link: submit_order = RTDB.Transaction.Submission.cutOnly
pub(super) fn tells_only_its_cut(guards: usize, only_erases: bool) -> bool {
    guards == 0 && only_erases
}

#[cfg(test)]
mod tests {
    use super::*;

    fn below(one: &u8, other: &u8) -> bool { one < other }

    /// Unrun.
    #[test]
    fn a_page_repeats_no_row_and_stands_alone() {
        assert!(ascends(&[], &below) && ascends(&[1], &below) && ascends(&[1, 2, 4], &below));
        assert!(!ascends(&[1, 1], &below) && !ascends(&[1, 3, 2], &below));
        assert!(is_alone(1, 0, false) && !is_alone(2, 0, false) && !is_alone(1, 1, false));
        assert!(!is_filled(0, 4) && is_filled(4, 4) && !is_filled(5, 4));
    }

    /// Unrun.
    #[test]
    fn a_seeding_page_lies_between_its_ends() {
        assert!(lies_between(Some(&1), &[2, 5], Some(&5), &below) && lies_between(None, &[], None, &below));
        assert!(!lies_between(Some(&2), &[2, 5], None, &below) && !lies_between(None, &[2, 5], Some(&4), &below));
        assert!(!lies_between(Some(&5), &[], Some(&5), &below));
    }

    #[test]
    fn only_unguarded_erases_disclose_just_the_cut() {
        assert!(tells_only_its_cut(0, true));
        assert!(!tells_only_its_cut(1, true));
        assert!(!tells_only_its_cut(0, false));
    }
}

/// The metadata key precedes every nominated row, including on an empty seed page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordinal <= keys@.len(),
    ensures
        out is None <==> ordinal == 0,
        out matches Some(key) ==> ordinal > 0 && *key == keys@[ordinal - 1],
))]
pub(super) fn seed_row<T>(keys: &[T], ordinal: usize) -> Option<&T> {
    if ordinal == 0 { None } else { Some(&keys[ordinal - 1]) }
}
