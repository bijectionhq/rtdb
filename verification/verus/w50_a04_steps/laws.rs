use crate::{db_writer_w50_step, index_derive_w50_step, judgment_step, record_w50_step, replay_w50_step, witness_w50_step};
use vstd::prelude::*;

verus! {

proof fn unrooted_opening_starts_at_birth(floor: u64)
    requires !replay_w50_step::missing_basis_spec(false, false, floor),
    ensures
        floor == 1,
        replay_w50_step::unwritten_birth_spec(false, 1, floor),
        replay_w50_step::warm_start_spec(floor, None) == (Some(1u64), 1u64),
{
}

fn publication_requires_a_record(receipt: bool, settlement: bool) -> (record: bool)
    ensures record == (receipt || settlement),
{
    let validation = judgment_step::answer_validation(settlement);
    record_w50_step::requires_frame(receipt, !validation, false, false, false)
}

proof fn correction_requires_erase_and_complete_evidence(shared: bool, rows: bool, erased: bool, remaining: usize, signed: usize)
    requires
        index_derive_w50_step::joins_correction_spec(shared, rows, erased),
        record_w50_step::ordinals_complete_spec(false, remaining),
    ensures
        erased,
        remaining == 0,
        db_writer_w50_step::missing_signature_spec(true, signed, signed),
{
}

proof fn scoped_moving_totals_read_images(selection: bool, moving: bool, kept: bool)
    requires witness_w50_step::recheck_group_spec(moving, kept),
    ensures moving && kept && witness_w50_step::reads_images_spec(selection, true),
{
}

}
