//! Retirement boundaries, probe exclusions and release evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn retire_checkpoint_spec(owed: bool, through: u64, checkpoint: u64) -> bool {
    !(!owed && checkpoint <= through)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retire_checkpoint_spec(owed, through, checkpoint)))]
pub(super) fn retire_checkpoint(owed: bool, through: u64, checkpoint: u64) -> bool {
    owed || through < checkpoint
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn separate_batch_spec(named: usize, added: usize, limit: usize, shared: bool) -> bool {
    shared || named as int + added as int > limit as int
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == separate_batch_spec(named, added, limit, shared)))]
pub(super) fn separate_batch(named: usize, added: usize, limit: usize, shared: bool) -> bool {
    shared || named > limit || added > limit - named
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn claim_waits_spec(recorded: bool, leased: bool, changed: bool) -> bool {
    !(!recorded && !leased && !changed)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == claim_waits_spec(recorded, leased, changed)))]
pub(super) fn claim_waits(recorded: bool, leased: bool, changed: bool) -> bool {
    recorded || leased || changed
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn transfer_keeps_record_spec(recorded: bool, owner_reads: bool, own_page: bool) -> bool {
    !(recorded && !owner_reads && !own_page)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == transfer_keeps_record_spec(recorded, owner_reads, own_page)))]
pub(super) fn transfer_keeps_record(recorded: bool, owner_reads: bool, own_page: bool) -> bool {
    !recorded || owner_reads || own_page
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn release_ring_spec(retired: bool, unopened: bool) -> bool {
    !(!retired && !unopened)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == release_ring_spec(retired, unopened)))]
pub(super) fn release_ring(retired: bool, unopened: bool) -> bool {
    retired || unopened
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn probe_upload_spec(expired: bool, disposed: bool, receipt: bool) -> bool {
    !(receipt && !expired && !disposed)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == probe_upload_spec(expired, disposed, receipt)))]
pub(super) fn probe_upload(expired: bool, disposed: bool, receipt: bool) -> bool {
    expired || disposed || !receipt
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn log_complete_spec(prepared: bool, gone: bool) -> bool {
    !(!prepared || !gone)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == log_complete_spec(prepared, gone)))]
pub(super) fn log_complete(prepared: bool, gone: bool) -> bool {
    prepared && gone
}

/// A catalog page can lose its key before its bytes are deleted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(!missing && !punctured)))]
// lean-link: erase_review = RTDB.Erase.Review.PageGone
pub(super) fn page_gone(missing: bool, punctured: bool) -> bool {
    missing || punctured
}

/// A blocked withdrawal warrants an alert only if an urgent erase has superseded objects waiting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(!late || !waiting || released)))]
// lean-link: erase_review = RTDB.Erase.Review.WarnCustody
pub(super) fn warn_custody(late: bool, waiting: bool, released: bool) -> bool {
    late && waiting && !released
}

/// The generation that the newest stored root certifies. `found` is what reading it gave: the position of a cold root, or
/// `Some(None)` for a birth root or one that does not open. Such a root is still stored, so it answers position zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> found is None,
    found matches Some(None) ==> out == Some(0u64),
    found matches Some(Some(through)) ==> out == Some(through),
))]
pub(super) fn root_generation(found: Option<Option<u64>>) -> Option<u64> {
    match found {
        None => None,
        Some(None) => Some(0),
        Some(Some(through)) => Some(through),
    }
}

/// Only malformed or damaged roots defer a parked floor read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (malformed || damaged)))]
pub(super) fn defer_parked_floor(malformed: bool, damaged: bool) -> bool {
    malformed || damaged
}

/// Whether the durable root read after a parked state is the root that the state named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (database && position && digest)))]
pub(super) fn same_parked_root(database: bool, position: bool, digest: bool) -> bool {
    database && position && digest
}

/// Whether the log of a released loss still waits for its retirement. `gone` is the answer of the retirement: a busy one
/// waits for the next pass, and any other refusal is told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    gone matches Ok(done) ==> out == Ok::<bool, E>(!done),
    gone is Err && busy ==> out == Ok::<bool, E>(true),
    gone is Err && !busy ==> out == gone,
))]
pub(super) fn lost_log_waits<E>(gone: Result<bool, E>, busy: bool) -> Result<bool, E> {
    match gone {
        Ok(done) => Ok(!done),
        Err(error) => if busy { Ok(true) } else { Err(error) },
    }
}

/// Refresh reach for any outstanding claims, then transfer only a nonempty batch of covered objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (items > 0)))]
pub(super) fn writer_transfer_work(items: usize) -> bool {
    items != 0
}

/// Even a single sampled upload needs a fresh ownership listing before closure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (probes > 0)))]
pub(super) fn needs_swap_listing(probes: usize) -> bool {
    probes != 0
}

/// A final retirement can supply page evidence even after all ordinary records drain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (records > 0 || retired > 0)))]
pub(super) fn needs_chain_names(records: usize, retired: usize) -> bool {
    !(records == 0 && retired == 0)
}

/// The backward walk and the writer claim must accept the same root evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(!known_root && !retired_page)))]
pub(super) fn landed_root(known_root: bool, retired_page: bool) -> bool {
    known_root || retired_page
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(!added && !retired)))]
pub(super) fn landed_object(added: bool, retired: bool) -> bool {
    added || retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() <==> added_back,
    !added_back ==> out == Some(retired),
))]
pub(super) fn audit_candidate<T>(added_back: bool, retired: T) -> Option<T> {
    if added_back { None } else { Some(retired) }
}

#[test]
fn the_audit_skips_objects_added_back_in_the_same_record() {
    assert_eq!(audit_candidate(true, 7), None);
    assert_eq!(audit_candidate(false, 7), Some(7));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_member == Some(false))))]
pub(super) fn relative_reads(same_member: Option<bool>) -> bool {
    matches!(same_member, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (fork_edges as int + birth_roots as int == 0)))]
pub(super) fn roots_unpinned(fork_edges: usize, birth_roots: usize) -> bool {
    fork_edges == 0 && birth_roots == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(!missing || !settled)))]
pub(super) fn retired_row_gone(missing: bool, settled: bool) -> bool {
    missing && settled
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_different_live_reader_shares_a_key() {
        assert!(!relative_reads(None));
        assert!(!relative_reads(Some(true)));
        assert!(relative_reads(Some(false)));
    }

    #[test]
    fn either_pin_blocks_the_disposed_root_sweep() {
        assert!(roots_unpinned(0, 0));
        assert!(!roots_unpinned(1, 0));
        assert!(!roots_unpinned(0, 1));
        assert!(!roots_unpinned(usize::MAX, 1));
    }

    #[test]
    fn missing_bytes_and_settled_retirement_are_both_required() {
        assert!(retired_row_gone(true, true));
        assert!(!retired_row_gone(false, true));
        assert!(!retired_row_gone(true, false));
        assert!(!retired_row_gone(false, false));
    }

    #[test]
    fn only_a_recorded_non_page_transfer_to_another_reader_releases_the_record() {
        assert!(!transfer_keeps_record(true, false, false));
        assert!(transfer_keeps_record(false, false, false));
        assert!(transfer_keeps_record(true, true, false));
        assert!(transfer_keeps_record(true, false, true));
    }

    #[test]
    fn final_retirement_alone_can_establish_a_trimmed_root() {
        assert!(!needs_chain_names(0, 0));
        assert!(needs_chain_names(1, 0));
        assert!(needs_chain_names(0, 1));
        assert!(needs_chain_names(1, 1));
        assert!(landed_root(false, true));
        assert!(landed_root(true, false));
        assert!(landed_root(true, true));
        assert!(!landed_root(false, false));
    }

    #[test]
    fn only_objects_named_by_the_landed_chain_transfer_directly() {
        assert!(landed_object(true, false));
        assert!(landed_object(false, true));
        assert!(landed_object(true, true));
        assert!(!landed_object(false, false));
    }

    #[test]
    fn swap_listing_skips_only_empty_batches() {
        assert!(!needs_swap_listing(0));
        assert!(needs_swap_listing(1));
        assert!(needs_swap_listing(usize::MAX));
    }

    #[test]
    fn writer_transfer_skips_only_empty_batches() {
        assert!(!writer_transfer_work(0));
        assert!(writer_transfer_work(1));
        assert!(writer_transfer_work(usize::MAX));
    }

    #[test]
    fn a_stored_root_that_certifies_nothing_still_answers_position_zero() {
        assert_eq!(root_generation(None), None);
        assert_eq!(root_generation(Some(None)), Some(0));
        assert_eq!(root_generation(Some(Some(7))), Some(7));
    }

    #[test]
    fn parked_floor_reads_propagate_unrelated_failures() {
        assert!(!defer_parked_floor(false, false));
        assert!(defer_parked_floor(true, false));
        assert!(defer_parked_floor(false, true));
    }

    #[test]
    fn a_parked_root_is_trimmed_only_where_every_coordinate_agrees() {
        assert!(same_parked_root(true, true, true));
        assert!(!same_parked_root(false, true, true));
        assert!(!same_parked_root(true, false, true));
        assert!(!same_parked_root(true, true, false));
    }

    #[test]
    fn only_a_busy_retirement_waits_without_an_answer() {
        assert_eq!(lost_log_waits::<()>(Ok(true), false), Ok(false));
        assert_eq!(lost_log_waits::<()>(Ok(false), false), Ok(true));
        assert_eq!(lost_log_waits(Err("busy"), true), Ok(true));
        assert_eq!(lost_log_waits(Err("damaged"), false), Err("damaged"));
    }

    #[test]
    fn a_puncture_counts_as_page_loss_before_deletion() {
        assert!(page_gone(false, true));
        assert!(page_gone(true, false));
        assert!(page_gone(true, true));
        assert!(!page_gone(false, false));
    }

    #[test]
    fn only_a_late_erase_waiting_for_custody_warns() {
        assert!(warn_custody(true, true, false));
        assert!(!warn_custody(false, true, false));
        assert!(!warn_custody(true, false, false));
        assert!(!warn_custody(true, true, true));
    }
}

/// Only the current register can delegate custody to a named image or its inventory.
#[derive(Clone, Copy)]
pub(super) enum PublicationCheck {
    Hold,
    Inventory,
    Covered,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Hold <==> epoch != expected || binding is None,
        out is Inventory <==> epoch == expected && binding == Some(false),
        out is Covered <==> epoch == expected && binding == Some(true),
))]
pub(super) fn publication_check(epoch: u64, expected: u64, binding: Option<bool>) -> PublicationCheck {
    if epoch != expected { return PublicationCheck::Hold; }
    match binding {
        None => PublicationCheck::Hold,
        Some(false) => PublicationCheck::Inventory,
        Some(true) => PublicationCheck::Covered,
    }
}

/// A damaged catalog or a vanished birth page cannot rule out a claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> damaged || birth_gone))]
pub(super) fn unread_point(damaged: bool, birth_gone: bool) -> bool {
    damaged || birth_gone
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn publication_requires_current_epoch_and_matching_image() {
    use PublicationCheck::{Covered, Hold, Inventory};
    assert!(matches!(publication_check(1, 2, Some(true)), Hold));
    assert!(matches!(publication_check(2, 2, None), Hold));
    assert!(matches!(publication_check(2, 2, Some(false)), Inventory));
    assert!(matches!(publication_check(2, 2, Some(true)), Covered));
    assert!(unread_point(false, true));
    assert!(unread_point(true, false));
    assert!(!unread_point(false, false));
}

/// A clean pass can advance only a live database with uncollected history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(ended || caught_up)))]
pub(super) fn history_pending(ended: bool, caught_up: bool) -> bool {
    !ended && !caught_up
}

/// A settled relative needs no predecessor inspection.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!settled && predecessor)))]
pub(super) fn inspect_predecessor(settled: bool, predecessor: bool) -> bool {
    predecessor && !settled
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn settled_relatives_and_ended_databases_need_no_review() {
    assert!(!inspect_predecessor(true, true));
    assert!(!inspect_predecessor(false, false));
    assert!(inspect_predecessor(false, true));
    assert!(!history_pending(true, false));
    assert!(history_pending(false, false));
    assert!(!history_pending(false, true));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() <==> used >= limit,
    match out { Some(next) => next as int == used as int + 1, None => used >= limit },
))]
pub(super) fn next_reread(used: usize, limit: usize) -> Option<usize> {
    if used < limit { Some(used + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> same_owner == Some(false)))]
pub(super) fn owner_admitted(same_owner: Option<bool>) -> bool {
    match same_owner { Some(same) => same, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> supplied == Some(false)))]
pub(super) fn released_damage(supplied: Option<bool>) -> bool {
    match supplied { Some(live) => !live, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !target || !registered))]
pub(super) fn recovery_candidate(target: bool, registered: bool) -> bool {
    target && registered
}

#[test]
fn the_last_reread_is_charged_once() {
    assert_eq!(next_reread(usize::MAX - 1, usize::MAX), Some(usize::MAX));
    assert_eq!(next_reread(usize::MAX, usize::MAX), None);
    assert_eq!(next_reread(0, 0), None);
}

#[test]
fn unknown_ownership_and_unidentified_damage_have_different_consequences() {
    assert!(owner_admitted(None));
    assert!(!owner_admitted(Some(false)));
    assert!(!released_damage(None));
    assert!(released_damage(Some(false)));
    assert!(!recovery_candidate(true, false));
    assert!(!recovery_candidate(false, true));
    assert!(recovery_candidate(true, true));
}

/// A damaged checkpoint blocks collection even on a store without recovery history.
/// None requests shipment of the selected image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(false)) <==> damaged,
    (out == Some(true)) <==> !damaged && !history,
    out.is_none() <==> !damaged && history,
))]
pub(super) fn checkpoint_ready(damaged: bool, history: bool) -> Option<bool> {
    if damaged { Some(false) } else if history { None } else { Some(true) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !recorded && !leased || !claimed,
))]
pub(super) fn initial_hold(claimed: bool, recorded: bool, leased: bool) -> bool {
    claimed && (recorded || leased)
}

#[test]
fn damaged_checkpoint_precedes_history_policy() {
    assert_eq!(checkpoint_ready(true, false), Some(false));
    assert_eq!(checkpoint_ready(true, true), Some(false));
    assert_eq!(checkpoint_ready(false, false), Some(true));
    assert_eq!(checkpoint_ready(false, true), None);
}

#[test]
fn only_claimed_objects_can_wait_for_a_record_or_lease() {
    assert!(!initial_hold(false, true, false));
    assert!(initial_hold(true, true, false));
    assert!(initial_hold(true, false, true));
    assert!(!initial_hold(true, false, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> count == 0 || count != settled || !ringed,
))]
pub(super) fn release_missing(count: usize, settled: usize, ringed: bool) -> bool {
    count > 0 && settled == count && ringed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match lower {
        Some(time) => if time >= expires { out == Some(time) } else { out.is_none() },
        None => out.is_none(),
    },
))]
pub(super) fn closure_witness(expires: u64, lower: Option<u64>) -> Option<u64> {
    match lower {
        Some(time) if expires <= time => Some(time),
        None | Some(_) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> match through { Some(last) => position <= last, None => false },
))]
pub(super) fn tail_outstanding(position: u64, through: Option<u64>) -> bool {
    match through { Some(last) => position > last, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same && (match retired { Some(last) => last < position, None => true }),
))]
pub(super) fn possibly_active(same: bool, position: u64, retired: Option<u64>) -> bool {
    same && tail_outstanding(position, retired)
}

#[test]
fn a_missing_upload_needs_every_answer_and_a_ring() {
    assert!(!release_missing(0, 0, false));
    assert!(!release_missing(2, 1, true));
    assert!(!release_missing(2, 2, false));
    assert!(release_missing(2, 2, true));
}

#[test]
fn a_closure_requires_a_lower_bound_at_or_after_expiry() {
    assert_eq!(closure_witness(8, None), None);
    assert_eq!(closure_witness(8, Some(7)), None);
    assert_eq!(closure_witness(8, Some(8)), Some(8));
    assert_eq!(closure_witness(8, Some(9)), Some(9));
}

#[test]
fn a_short_listing_only_keeps_the_issuers_unretired_positions() {
    assert!(!possibly_active(false, 8, None));
    assert!(possibly_active(true, 8, None));
    assert!(!possibly_active(true, 8, Some(8)));
    assert!(possibly_active(true, 8, Some(7)));
}

/// Only an absent object with a release witness may be omitted from owner accounting.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == Some(true)) <==> stored,
    (out == Some(false)) <==> !stored && released,
    out.is_none() <==> !stored && !released,
))]
pub(super) fn leaf_custody(stored: bool, released: bool) -> Option<bool> {
    if stored || released { Some(stored) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> expires == 0 || !lapsed))]
pub(super) fn expired_claim(expires: u64, lapsed: bool) -> bool {
    expires != 0 && lapsed
}

#[test]
fn an_absence_without_release_stops_leaf_accounting() {
    assert_eq!(leaf_custody(false, false), None);
    assert_eq!(leaf_custody(false, true), Some(false));
    assert_eq!(leaf_custody(true, false), Some(true));
    assert_eq!(leaf_custody(true, true), Some(true));
}

#[test]
fn the_unleased_sentinel_cannot_expire() {
    assert!(!expired_claim(0, true));
    assert!(!expired_claim(1, false));
    assert!(expired_claim(1, true));
}
