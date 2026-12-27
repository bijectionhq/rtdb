//! Pure Verus-verified staging custody, lease-discard, publication-key, and order-time
//! decisions for `writer/src/pipeline/writer/publication.rs`.
//!
//! `verification/verus/w11_awmhc_steps` mounts this file and `rust/crates/writer-index` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Minimum and maximum byte length of a publication idempotency key.
pub const MIN_PUBLICATION_KEY_BYTES: usize = 16;
pub const MAX_PUBLICATION_KEY_BYTES: usize = 64;

/// Whether `retire_unheld_payloads` must lazily load the root's protected payloads on this page.
#[cfg_attr(verus_keep_ghost, verus_spec(load =>
    ensures
        load == (!has_held && !page_empty),
))]
pub fn payload_page_needs_root_load(has_held: bool, page_empty: bool) -> bool {
    !has_held && !page_empty
}

/// Whether `PublicationPages` holds any buffered protected payloads awaiting `finish`.
#[cfg_attr(verus_keep_ghost, verus_spec(holds =>
    ensures
        holds == (payload_count > 0usize),
))]
pub fn publication_holds_payloads(payload_count: usize) -> bool {
    payload_count > 0
}

/// Highest writer epoch fenced strictly below `hot_epoch`, or `None` at epoch 0.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> hot_epoch == 0u64,
        out matches Some(fenced) ==> fenced + 1 == hot_epoch,
))]
pub fn fenced_epoch_below(hot_epoch: u64) -> Option<u64> {
    hot_epoch.checked_sub(1)
}

/// Whether `settle_erased_staging` has no closed units to settle.
#[cfg_attr(verus_keep_ghost, verus_spec(empty =>
    ensures
        empty == (units_len == 0usize),
))]
pub fn erased_units_empty(units_len: usize) -> bool {
    units_len == 0
}

/// Whether `discard_lapsed_parts` freed any bytes and therefore justifies retrying an exhausted Stage.
#[cfg_attr(verus_keep_ghost, verus_spec(freed =>
    ensures
        freed == (released != 0u64),
))]
pub fn discard_released_any(released: u64) -> bool {
    released != 0
}

/// Whether `discard_over_parts` returns early without touching the staging directory.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip == (leaves_lapses || !has_directory),
))]
pub fn discard_over_skipped(leaves_lapses: bool, has_directory: bool) -> bool {
    leaves_lapses || !has_directory
}

/// Whether `prepare_restore_staging_release` must call `pages.finish()` after producing an edit.
#[cfg_attr(verus_keep_ghost, verus_spec(finish =>
    ensures
        finish == has_edit,
))]
pub fn restore_edit_needs_finish(has_edit: bool) -> bool {
    has_edit
}

/// Whether `install_stage` attempts payload-key retirement after a closed-unit refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(retire =>
    ensures
        retire == is_err_erased_unit,
))]
pub fn install_stage_retire_on_erased(is_err_erased_unit: bool) -> bool {
    is_err_erased_unit
}

/// Whether a sent publish decision must retry because an unrecorded adapter refusal is transient
/// (`DescendantBindingUnread`, `BindingProbeRetired`, or `BindingProposalExpired`).
#[cfg_attr(verus_keep_ghost, verus_spec(again =>
    ensures
        again == (is_descendant_unread || is_probe_retired || is_proposal_expired),
))]
pub fn publish_retry_again(
    is_descendant_unread: bool,
    is_probe_retired: bool,
    is_proposal_expired: bool,
) -> bool {
    is_descendant_unread || is_probe_retired || is_proposal_expired
}

/// Whether `retire_staging_releases` skips retirement on this flush pass.
#[cfg_attr(verus_keep_ghost, verus_spec(skip =>
    ensures
        skip == (leaves_lapses || !has_ledger || !settled_for_flush),
))]
pub fn retire_releases_skipped(
    leaves_lapses: bool,
    has_ledger: bool,
    settled_for_flush: bool,
) -> bool {
    leaves_lapses || !has_ledger || !settled_for_flush
}

/// Whether a publication idempotency key length lies in `16..=64` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(valid =>
    ensures
        valid == (len >= MIN_PUBLICATION_KEY_BYTES && len <= MAX_PUBLICATION_KEY_BYTES),
))]
pub fn publication_key_len_valid(len: usize) -> bool {
    len >= MIN_PUBLICATION_KEY_BYTES && len <= MAX_PUBLICATION_KEY_BYTES
}

/// Whether a publication's database log id matches both the writer admission and applied head.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (id_matches_writer && id_matches_head),
))]
pub fn publication_database_matches(id_matches_writer: bool, id_matches_head: bool) -> bool {
    id_matches_writer && id_matches_head
}

/// Monotone publication decision timestamp: at least both the assigned census moment and prior order time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= assigned && out >= order_time,
        out == assigned || out == order_time,
))]
pub fn publication_order_decision_time(assigned: i64, order_time: i64) -> i64 {
    if assigned >= order_time { assigned } else { order_time }
}

/// Whether `commit_staging_root` is a no-op because the staging root did not change.
#[cfg_attr(verus_keep_ghost, verus_spec(noop =>
    ensures
        noop == same_root,
))]
pub fn commit_staging_root_noop(same_root: bool) -> bool {
    same_root
}

/// Whether `earlier_decision` rejects the retry lookup because the seat is not currently a writer.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == is_writer,
))]
pub fn earlier_decision_is_writer(is_writer: bool) -> bool {
    is_writer
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !empty))]
pub fn attach_stage_lineage(empty: bool) -> bool {
    !empty
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !empty && !unrestricted))]
pub fn check_stage_rights(empty: bool, unrestricted: bool) -> bool {
    !(empty || unrestricted)
}
