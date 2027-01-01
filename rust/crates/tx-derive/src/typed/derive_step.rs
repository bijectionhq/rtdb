//! Pure verified decision steps for index derivation, text-epoch replay, witness filtering,
//! and section publication carved from `tx-derive/src/typed/derive.rs`.
//!
//! `verification/verus/w8_tx_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of one history event during `asserted` timeline replay.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssertedEventAction {
    SkipErased,
    SkipPriorGeneration,
    ShowPut,
    HideOther,
}

/// Classification of an unheld text-statistics section key.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnheldNameKind {
    Own,
    Other,
    Undeclared,
    Unexplained,
}

/// Action for a replayed text-statistics edit at one `(name, place)`.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplayTextAction {
    RefuseConflict,
    SkipOtherBuildUncounted,
    Publish,
}

/// Classifies one history event in `asserted`: hidden erases and prior-generation puts are skipped,
/// unmasked puts show, and deletes/erases/masked puts hide.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SkipErased <==> (!is_erase && slot_is_erased),
        out is SkipPriorGeneration <==> (!(!is_erase && slot_is_erased) && is_put && predates_gen),
        out is ShowPut <==> (!(!is_erase && slot_is_erased) && is_put && !predates_gen && slot_is_none),
        out is HideOther <==> (
            !(!is_erase && slot_is_erased)
            && !(is_put && predates_gen)
            && !(is_put && !predates_gen && slot_is_none)
        ),
))]
pub fn classify_asserted_event(
    is_erase: bool,
    slot_is_erased: bool,
    slot_is_none: bool,
    is_put: bool,
    predates_gen: bool,
) -> AssertedEventAction {
    if !is_erase && slot_is_erased {
        AssertedEventAction::SkipErased
    } else if is_put && predates_gen {
        AssertedEventAction::SkipPriorGeneration
    } else if is_put && slot_is_none {
        AssertedEventAction::ShowPut
    } else {
        AssertedEventAction::HideOther
    }
}

/// Classifies an unheld text-statistics key relative to this build's known typed and SQL indexes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Own <==> is_own,
        out is Other <==> (!is_own && is_typed_other),
        out is Undeclared <==> (!is_own && !is_typed_other && is_known_or_dropped_table),
        out is Unexplained <==> (!is_own && !is_typed_other && !is_known_or_dropped_table),
))]
pub fn classify_unheld_name(
    is_own: bool,
    is_typed_other: bool,
    is_known_or_dropped_table: bool,
) -> UnheldNameKind {
    if is_own {
        UnheldNameKind::Own
    } else if is_typed_other {
        UnheldNameKind::Other
    } else if is_known_or_dropped_table {
        UnheldNameKind::Undeclared
    } else {
        UnheldNameKind::Unexplained
    }
}

/// When a write touches no typed tables, any replay text-write map must be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_replay || replay_empty),
))]
pub fn empty_typed_replay_valid(has_replay: bool, replay_empty: bool) -> bool {
    !has_replay || replay_empty
}

/// Whether a write of no typed table ends rows: it erases rows of typed tables, and a registry says which of them expire.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> (!erases_typed_rows || !has_registry),
))]
pub fn ends_rows_without_write(erases_typed_rows: bool, has_registry: bool) -> bool {
    erases_typed_rows && has_registry
}

/// Whether the counts of an erased place are rebuilt from its rows: nothing else retires the sources that the erase took.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> (corrected || held_as_partials),
))]
pub fn rebuilds_erased_place(corrected: bool, held_as_partials: bool) -> bool {
    !corrected && !held_as_partials
}

/// Whether an owner leaves an erased place uncounted: the head is placed, no row is left there, and it held no counts of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (placed && no_rows && !held),
))]
pub fn leaves_unheld_place(placed: bool, no_rows: bool, held: bool) -> bool {
    placed && no_rows && !held
}

/// Whether automatic expiry tracking runs for a table write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (table_expires && has_expiry_changes),
))]
pub fn expiry_tracking_enabled(table_expires: bool, has_expiry_changes: bool) -> bool {
    table_expires && has_expiry_changes
}

/// Whether a committed router matches a table and generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (router_gen == table_gen && same_table),
))]
pub fn router_matches_table_generation(
    router_gen: u64,
    table_gen: u64,
    same_table: bool,
) -> bool {
    router_gen == table_gen && same_table
}

/// Judges one replayed text-statistics edit against erase evidence and local epochs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RefuseConflict <==> erase_covers,
        out is SkipOtherBuildUncounted <==> (!erase_covers && !name_is_own && is_advance && !has_epochs),
        out is Publish <==> (!erase_covers && (name_is_own || !is_advance || has_epochs)),
))]
pub fn replay_text_edit_action(
    erase_covers: bool,
    name_is_own: bool,
    is_advance: bool,
    has_epochs: bool,
) -> ReplayTextAction {
    if erase_covers {
        ReplayTextAction::RefuseConflict
    } else if !name_is_own && is_advance && !has_epochs {
        ReplayTextAction::SkipOtherBuildUncounted
    } else {
        ReplayTextAction::Publish
    }
}

/// A committed witness event must carry a nonnegative transaction position strictly after `after_pos`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_position && tx_nonneg && at > after_pos),
))]
pub fn witness_event_after_valid(
    has_position: bool,
    tx_nonneg: bool,
    at: u64,
    after_pos: u64,
) -> bool {
    has_position && tx_nonneg && at > after_pos
}

/// Current text is sampled at commit time, while other sliced entries use window overlap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        current_text ==> (out == (from <= commit && commit < to)),
        !current_text ==> (out == !(to <= window_from || window_to <= from)),
))]
pub fn witness_slice_matches(
    current_text: bool, commit: i64, from: i64, to: i64, window_from: i64, window_to: i64,
) -> bool {
    if current_text {
        from <= commit && commit < to
    } else {
        from < window_to && window_from < to
    }
}

/// Whether a signed witness entry's expiry payload has already expired at `live_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_expiry && expiry <= live_at),
))]
pub fn witness_entry_expired(has_expiry: bool, expiry: i64, live_at: i64) -> bool {
    has_expiry && expiry <= live_at
}

/// Whether a stored event yields a retained image in the table's current generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_put && !predates_gen),
))]
pub fn retained_put_in_generation(is_put: bool, predates_gen: bool) -> bool {
    is_put && !predates_gen
}

/// Whether a table's definition and generation remained unchanged across a registry update.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_def && next_gen == held_gen),
))]
pub fn table_definition_unchanged(same_def: bool, next_gen: u64, held_gen: u64) -> bool {
    same_def && next_gen == held_gen
}

/// Whether a newly defined table begins maintaining non-temporal text sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!is_valid_time && !begun_empty),
))]
pub fn begun_text_table_eligible(is_valid_time: bool, begun_empty: bool) -> bool {
    !is_valid_time && !begun_empty
}

/// Whether a staged write event belongs to the post-erase row set of a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (inserted_here || row_already_present),
))]
pub fn place_after_erase_takes_event(
    inserted_here: bool,
    row_already_present: bool,
) -> bool {
    inserted_here || row_already_present
}

/// Whether a candidate registry event supersedes the currently held newest event for an IID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_existing || existing_less),
))]
pub fn event_replaces_newest(has_existing: bool, existing_less: bool) -> bool {
    !has_existing || existing_less
}

/// Whether decoded definitions still are those of the registry: the same database and generation over the same rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_database && held_gen == registry_gen && same_rows),
))]
pub fn registry_memo_current(same_database: bool, held_gen: u64, registry_gen: u64, same_rows: bool) -> bool {
    same_database && held_gen == registry_gen && same_rows
}

/// The user map supplies every shadowed name exactly once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if shadowed { None } else { Some(entry) }),
))]
pub fn visible_ledger_entry<T>(shadowed: bool, entry: T) -> Option<T> {
    if shadowed { None } else { Some(entry) }
}

/// Only puts yield an image, and only eligible puts contribute a statistics label.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> put,
    put ==> out == Some(epoch_eligible),
))]
pub fn put_image_label(put: bool, epoch_eligible: bool) -> Option<bool> {
    if put { Some(epoch_eligible) } else { None }
}

/// In the absence of an explicit posting position, prefer the row's written basis.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    written is Some ==> out == written,
    written is None ==> out == transaction,
))]
pub fn occupancy_position(written: Option<u64>, transaction: Option<u64>) -> Option<u64> {
    match written {
        Some(position) => Some(position),
        None => transaction,
    }
}

/// A batch needs the images of its rows for an index or for the ends of its rows, and for nothing else.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (indexes == 0 && !track_expiry),
))]
pub fn derives_images(indexes: usize, track_expiry: bool) -> bool {
    indexes > 0 || track_expiry
}

/// Only typed tables contribute storage keys to typed lookups and erases.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    typed ==> out == key,
    !typed ==> out is None,
))]
pub(crate) fn typed_key<T>(typed: bool, key: Option<T>) -> Option<T> {
    if typed { key } else { None }
}

/// Both active declarations and live stages maintain text statistics.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (active || staged),
))]
pub(crate) fn maintains_text(active: bool, staged: bool) -> bool {
    active || staged
}

/// A unit error invalidates even a partial posting and precedes a missing position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    unit_error is None ==> out == Ok(posting),
    unit_error is Some ==> out == Err(unit_error->0),
))]
pub(crate) fn checked_posting<T, E>(posting: Option<T>, unit_error: Option<E>) -> Result<Option<T>, E> {
    match unit_error {
        Some(error) => Err(error),
        None => Ok(posting),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_a_present_key_on_a_typed_table_survives() {
        assert_eq!(super::typed_key(true, Some(7)), Some(7));
        assert_eq!(super::typed_key(false, Some(7)), None);
        assert_eq!(super::typed_key::<u8>(true, None), None);
    }

    #[test]
    fn either_source_can_maintain_text() {
        assert!(!super::maintains_text(false, false));
        assert!(super::maintains_text(true, false));
        assert!(super::maintains_text(false, true));
        assert!(super::maintains_text(true, true));
    }

    #[test]
    fn unreadable_units_override_both_posting_outcomes() {
        for posting in [None, Some(1)] {
            assert_eq!(super::checked_posting(posting, Some(2)), Err(2));
            assert_eq!(super::checked_posting(posting, None::<u8>), Ok(posting));
        }
    }

    #[test]
    fn a_write_without_typed_tables_ends_rows_only_by_an_erase_under_a_registry() {
        assert!(super::ends_rows_without_write(true, true));
        assert!(!super::ends_rows_without_write(true, false));
        assert!(!super::ends_rows_without_write(false, true));
    }

    #[test]
    fn an_erased_place_is_rebuilt_unless_evidence_or_a_partial_retires_its_sources() {
        assert!(super::rebuilds_erased_place(false, false));
        assert!(!super::rebuilds_erased_place(true, false));
        assert!(!super::rebuilds_erased_place(false, true));
    }

    #[test]
    fn only_a_placed_owner_leaves_an_empty_place_that_it_did_not_hold() {
        assert!(super::leaves_unheld_place(true, true, false));
        assert!(!super::leaves_unheld_place(false, true, false));
        assert!(!super::leaves_unheld_place(true, false, false));
        assert!(!super::leaves_unheld_place(true, true, true));
    }

    #[test]
    fn images_are_derived_for_an_index_or_an_end() {
        assert!(!super::derives_images(0, false));
        assert!(super::derives_images(1, false));
        assert!(super::derives_images(0, true));
    }

    #[test]
    fn ledger_entries_fill_only_missing_names() {
        assert_eq!(super::visible_ledger_entry(true, 7), None);
        assert_eq!(super::visible_ledger_entry(false, 7), Some(7));
    }

    #[test]
    fn only_eligible_puts_add_labels() {
        assert_eq!(super::put_image_label(false, true), None);
        assert_eq!(super::put_image_label(false, false), None);
        assert_eq!(super::put_image_label(true, false), Some(false));
        assert_eq!(super::put_image_label(true, true), Some(true));
    }

    #[test]
    fn written_basis_precedes_transaction_even_at_zero() {
        assert_eq!(super::occupancy_position(Some(0), Some(8)), Some(0));
        assert_eq!(super::occupancy_position(None, Some(8)), Some(8));
        assert_eq!(super::occupancy_position(None, None), None);
    }

    use super::registry_memo_current;

    #[test]
    fn a_memo_of_another_database_generation_or_row_set_is_stale() {
        assert!(registry_memo_current(true, 4, 4, true));
        assert!(!registry_memo_current(false, 4, 4, true));
        assert!(!registry_memo_current(true, 3, 4, true));
        assert!(!registry_memo_current(true, 5, 4, true));
        assert!(!registry_memo_current(true, 4, 4, false));
    }
}
