//! What the writer decides from facts that it holds: what its head witnesses, and which orders are plain.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A retirement hides a model from an erase only where it came after the erase.
pub open spec fn after(retired_at: u64, erased_at: u64) -> bool {
    (retired_at as int) > (erased_at as int)
}

}

/// Whether every model that an erase names has a lifecycle row. `found` counts models that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> found == named,
))]
pub(super) fn models_found(found: usize, named: usize) -> bool {
    found == named
}

/// Whether what an adapter submission applied touched no deadline and erased nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> edited == 0 && cancelled == 0 && erased == 0,
))]
pub(super) fn applied_plainly(edited: usize, cancelled: usize, erased: usize) -> bool {
    edited == 0 && cancelled == 0 && erased == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == after(retired_at, erased_at),
))]
pub(super) fn retirement_stands(retired_at: u64, erased_at: u64) -> bool {
    retired_at > erased_at
}

/// Whether readers of a live head at `held` see what was decided at `position`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> live,
    live ==> (out <==> (position as int) <= (held as int)),
))]
pub(super) fn decision_visible(live: bool, held: u64, position: u64) -> bool {
    live && held >= position
}

/// Whether an append holds the version that its grant gave it. `placed` is absent where the stream has no version there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> placed == Some(granted),
))]
pub(super) fn version_placed(placed: Option<u64>, granted: u64) -> bool {
    match placed {
        Some(version) => version == granted,
        None => false,
    }
}

/// Whether a section anchors itself. The edit of a staging root beside a batch is anchored with the batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> staging_root && beside_batch,
))]
pub(super) fn anchors_alone(staging_root: bool, beside_batch: bool) -> bool {
    !staging_root || !beside_batch
}

/// Whether an order comes from SQL and edits no catalog, whichever branch it takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !from_adapter && !then_edits && !otherwise_edits,
))]
pub(super) fn edits_only_rows(from_adapter: bool, then_edits: bool, otherwise_edits: bool) -> bool {
    !from_adapter && !then_edits && !otherwise_edits
}

/// Keep the earliest deadline seen, ignoring records that arm no deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> held is None && next is None,
    out matches Some(at) ==> (held == Some(at) || next == Some(at)) &&
        (held matches Some(before) ==> at <= before) && (next matches Some(added) ==> at <= added),
))]
pub(super) fn earliest_step(held: Option<i64>, next: Option<i64>) -> Option<i64> {
    match (held, next) {
        (Some(before), Some(added)) => Some(if added < before { added } else { before }),
        (Some(before), None) => Some(before),
        (None, added) => added,
    }
}

/// The failure that a run of passes ends with: the first one, whatever failed after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is Some ==> out == held,
    held is None ==> out == next,
))]
pub(super) fn first_failure<E>(held: Option<E>, next: Option<E>) -> Option<E> {
    match held {
        Some(first) => Some(first),
        None => next,
    }
}

/// Generation numbers can repeat across incarnations, and a matching snapshot can lapse.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_incarnation && published == requested && live,
))]
pub(super) fn snapshot_matches(same_incarnation: bool, published: u64, requested: u64, live: bool) -> bool {
    same_incarnation && published == requested && live
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (clear && unmasked is None),
))]
pub(super) fn snapshot_safe(clear: bool, unmasked: Option<u64>) -> bool {
    clear && unmasked.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (erases && unpublished_overload),
))]
pub(super) fn flush_for_erase(erases: bool, unpublished_overload: bool) -> bool {
    erases && unpublished_overload
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (home && by_key),
))]
pub(super) fn home_key_lookup(home: bool, by_key: bool) -> bool {
    home && by_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match original { Some(at) => at, None => current }),
))]
pub(super) fn pin_enrollment(original: Option<u64>, current: u64) -> u64 {
    match original { Some(at) => at, None => current }
}

/// A renewal must name the same enrollment, cursor start and expiry as the live pin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> held_at == Some(enrollment) && held_start == start && held_expiry == expiry,
))]
pub(super) fn same_pin(
    held_at: Option<u64>, held_start: Option<i64>, held_expiry: i64,
    enrollment: u64, start: Option<i64>, expiry: i64,
) -> bool {
    let same_start = match (held_start, start) {
        (Some(a), Some(b)) => a == b,
        (None, None) => true,
        (Some(_), None) | (None, Some(_)) => false,
    };
    match held_at {
        Some(at) => at == enrollment && same_start && held_expiry == expiry,
        None => false,
    }
}

#[cfg(test)]
mod admission_tests {
    use super::*;

    #[test]
    fn a_later_failure_does_not_hide_the_first() {
        assert_eq!(first_failure(Some(1), Some(2)), Some(1));
        assert_eq!(first_failure(Some(1), None), Some(1));
        assert_eq!(first_failure(None, Some(2)), Some(2));
        assert_eq!(first_failure::<u8>(None, None), None);
    }

    #[test]
    fn a_live_generation_is_local_to_its_incarnation() {
        assert!(snapshot_matches(true, 7, 7, true));
        assert!(!snapshot_matches(false, 7, 7, true));
        assert!(!snapshot_matches(true, 8, 7, true));
        assert!(!snapshot_matches(true, 7, 7, false));
    }

    #[test]
    fn a_snapshot_requires_clear_reads_and_complete_masks() {
        assert!(snapshot_safe(true, None));
        assert!(!snapshot_safe(false, None));
        assert!(!snapshot_safe(true, Some(0)));
    }

    #[test]
    fn only_a_blocked_erase_drains_and_retries() {
        assert!(flush_for_erase(true, true));
        assert!(!flush_for_erase(true, false));
        assert!(!flush_for_erase(false, true));
    }

    #[test]
    fn renewal_rejects_a_replaced_or_changed_pin() {
        assert!(same_pin(Some(4), Some(1), 9, 4, Some(1), 9));
        assert!(same_pin(Some(4), None, 9, 4, None, 9));
        assert!(!same_pin(None, None, 9, 4, None, 9));
        assert!(!same_pin(Some(5), Some(1), 9, 4, Some(1), 9));
        assert!(!same_pin(Some(4), None, 9, 4, Some(1), 9));
        assert!(!same_pin(Some(4), Some(2), 9, 4, Some(1), 9));
        assert!(!same_pin(Some(4), Some(1), 8, 4, Some(1), 9));
    }

    #[test]
    fn renewal_keeps_the_first_pin() {
        assert_eq!(pin_enrollment(Some(0), 8), 0);
        assert_eq!(pin_enrollment(None, 8), 8);
    }

    #[test]
    fn only_a_home_key_uses_the_direct_status_lookup() {
        assert!(home_key_lookup(true, true));
        assert!(!home_key_lookup(false, true));
        assert!(!home_key_lookup(true, false));
    }
}
