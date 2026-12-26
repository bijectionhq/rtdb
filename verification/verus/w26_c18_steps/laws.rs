//! How the frame, probe and row decisions compose.

use crate::{checks_step, common_step, keyed_message_step, mark_codec_step, row_dues_step};
use crate::held_account::held_account_step;
use vstd::prelude::*;

verus! {

proof fn a_complete_frame_never_needs_more_bytes<T, E>(decoded: Result<T, E>)
    ensures mark_codec_step::answer(decoded) != Ok(None),
{
}

proof fn the_tag_only_exceeds_the_largest_length(length: u64)
    ensures keyed_message_step::can_tag(length) <==> length != u64::MAX,
{
}

proof fn a_range_keeps_both_parts(prefix: Seq<u8>, end: Seq<u8>)
    ensures
        keyed_message_step::with_end(prefix, end).take(prefix.len() as int) == prefix,
        keyed_message_step::with_end(prefix, end).skip(prefix.len() as int) == end,
{
    assert((prefix + end).take(prefix.len() as int) =~= prefix);
    assert((prefix + end).skip(prefix.len() as int) =~= end);
}

proof fn only_readiness_drains(probe: checks_step::Probe)
    ensures
        checks_step::available(probe, false),
        !checks_step::available(probe, true) <==> probe == checks_step::Probe::Ready,
        !checks_step::available(probe, true) ==> checks_step::text(probe, true) == "Draining."@,
{
}

proof fn the_waiting_subset_cannot_raise_the_oldest_age(oldest: i64, waiting: i64)
    requires waiting <= oldest,
    ensures row_dues_step::age(true, oldest, waiting) <= row_dues_step::age(false, oldest, waiting),
{
}

proof fn a_stored_scale_fits_the_column(precision: u8, declared: u8, stored: i32)
    requires common_step::shape(precision, declared, stored, 38),
    ensures 0 <= stored <= precision <= 38, declared == stored,
{
}

proof fn more_digits_keep_an_admitted_coefficient(value: i128, small: i128, large: i128)
    requires common_step::within(value, small), small <= large,
    ensures common_step::within(value, large),
{
}

proof fn every_fresh_copy_has_one_destination(taken: bool, repeated: bool, ahead: bool)
    ensures
        ({
            let fresh = held_account_step::fresh(taken, repeated);
            let existing = held_account_step::ahead_copy(fresh, ahead);
            let put = held_account_step::new_put(fresh, ahead);
            !(existing && put) && ((existing || put) <==> !taken && !repeated)
        }),
{
}

}
