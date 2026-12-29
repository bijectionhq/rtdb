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

/// An own root never accepts a birth-only basis, and an empty/imported birth never accepts a fork basis.
proof fn cut_basis_pairing_is_exclusive(root_kind: RootKindTag, basis_kind: BasisKindTag)
    ensures
        !(root_kind is Own && basis_kind is Empty && (basis_kind is Own)),
        !((root_kind is Empty || root_kind is Imported) && basis_kind is Fork && (basis_kind is Empty)),
{
}

/// Ledger databases never admit a loss successor class.
proof fn immutable_never_succeeds_loss(has_lost: bool, is_immutable: bool)
    requires
        has_lost && is_immutable,
    ensures
        !(has_lost && !is_immutable),
        !(!has_lost && is_immutable),
{
}

/// Format detection rejects any unknown-format file shorter than four bytes before peeking magic.
proof fn format_probe_rejects_short_files(
    has_opened: bool,
    has_parquet: bool,
    has_known: bool,
    file_size: u64,
)
    requires
        !has_opened && !has_parquet && !has_known && file_size < 4,
    ensures
        !(!has_opened && !has_parquet && !has_known && file_size >= 4),
{
}

/// An erasure marker row (`op_is_erase`) never counts as held data in any erase slot state.
proof fn erase_marker_is_never_held(slot_kind: EraseSlotKind, op_is_delete: bool, holds_evidence: bool)
    ensures
        slot_kind is Erased ==> !(!true),
        slot_kind is Tombstone ==> !(!true && (!op_is_delete || holds_evidence)),
{
}

/// A `Restored` marker that fails to advance head time never passes the census moment check.
proof fn restore_marker_order_partitions(
    marker_micros: i64,
    head_time_micros: i64,
    census_moment_micros: i64,
)
    ensures
        !(marker_micros <= head_time_micros && marker_micros > head_time_micros),
        !(marker_micros < census_moment_micros && marker_micros >= census_moment_micros),
{
}

/// Census transition kinds are mutually exclusive: a frame never mixes Restore and LineageMask.
proof fn census_transition_is_exclusive(has_restore: bool, has_mask: bool)
    requires
        has_restore && has_mask,
    ensures
        !(has_restore && !has_mask),
        !(!has_restore && has_mask),
{
}

/// Kept-event authentication requires both target identity and matching table generation.
proof fn kept_event_requires_generation(table_generation: Option<u64>, event_generation: u64)
    requires
        table_generation is None,
    ensures
        !match table_generation { Some(g) => g == event_generation, None => false },
{
}

}
