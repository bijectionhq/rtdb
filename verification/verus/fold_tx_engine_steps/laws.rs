//! End-to-end laws over the pure decision modules carved out of `durable_roots`,
//! `page_reader`, `replay`, and `db_writer`.

use crate::reader_step::*;
use crate::replay_step::*;
use crate::roots_step::*;
use crate::writer_step::*;
use vstd::prelude::*;

verus! {

fn a_parked_publication_has_one_masked_prefix(
    checkpoint: bool, own: bool, published: u64, image: u64, marked: u64,
) {
    let check = parked_publication_valid(checkpoint, own, published, image);
    let at_image = root_position_valid(marked, image);
    let at_publication = root_position_valid(marked, published);
    assert(check is Valid ==> checkpoint && own && image == published && at_image == at_publication);
}

fn cut_basis_pairing_is_exclusive(root_kind: RootKindTag, basis_kind: BasisKindTag) {
    let decision = cut_basis_kind(root_kind, basis_kind);
    assert(root_kind is Own && !(basis_kind is Own) ==> decision is OwnedNeedsCut);
    assert((root_kind is Empty || root_kind is Imported) && basis_kind is Fork ==> decision is BirthBasisMismatch);
}

fn immutable_never_succeeds_loss(has_lost: bool, is_immutable: bool) {
    let lineage = empty_birth_lineage(has_lost, is_immutable);
    assert(has_lost && is_immutable ==> lineage is InvalidImmutableSuccessor);
}

fn format_probe_rejects_short_files(file_size: u64) {
    let action = format_probe_action(false, false, false, file_size);
    assert(file_size < 4 ==> action is TooShort);
    assert(file_size >= 4 ==> action is PeekMagic);
}

fn erase_marker_is_never_held(slot_kind: EraseSlotKind, op_is_delete: bool, holds_evidence: bool) {
    let held = erased_row_held(slot_kind, true, op_is_delete, holds_evidence);
    assert(!held);
}

fn restore_marker_order_partitions(marker: i64, head: i64, census: i64) {
    let order = restore_marker_order(marker, head, census);
    assert(marker <= head ==> order is TimeNotAdvanced);
    assert(head < marker && marker < census ==> order is MomentRegressed);
    assert(head < marker && census <= marker ==> order is Valid);
}

fn census_transition_is_exclusive(
    has_restore: bool, has_mask: bool, has_fork_deferred: bool, has_snapshot: bool, has_tx_batch: bool,
) {
    let transition = census_transition_kind(has_restore, has_mask, has_fork_deferred, has_snapshot, has_tx_batch);
    assert(has_restore && has_mask ==> transition is Invalid);
}

fn kept_event_requires_generation(
    same_table: bool, same_place: bool, same_iid: bool, version_ended: bool,
    same_projection: bool, table_generation: Option<u64>, event_generation: u64,
) {
    let target = kept_event_target_valid(same_table, same_place, same_iid, version_ended);
    let section = kept_event_section_valid(same_projection, table_generation, event_generation);
    assert(target && section ==> same_table && same_place && same_iid && version_ended
        && same_projection && table_generation == Some(event_generation));
}

}
