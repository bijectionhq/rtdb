//! An abort consults exactly the published receipts and cannot revoke a claimed upload.
use crate::errors_w47_step::{Failure, reported};
use crate::provider_w47_step::{abort_for, fits_stage, receipt_for};
use vstd::prelude::*;

verus! {

proof fn abort_reads_only_published_receipts(marker: u8, single: bool)
    ensures
        (abort_for(Some(marker)) is ReadReceipt) <==> (receipt_for(marker, single) is Published),
        (abort_for(Some(marker)) is Revoke) ==> (receipt_for(marker, single) is Absent),
        (receipt_for(marker, single) is Pending) ==> (abort_for(Some(marker)) is Unconfirmed),
{
}

proof fn a_claim_cannot_be_cancelled_or_read_as_success(single: bool)
    ensures
        abort_for(Some(b'P')) is Unconfirmed,
        (receipt_for(b'P', single) is Pending) == single,
        !single ==> (receipt_for(b'P', single) is Absent),
{
}

proof fn fork_reserves_the_ready_marker(payload: u64, maximum: usize)
    requires payload < maximum,
    ensures
        fits_stage(payload as int, maximum as int),
        !fits_stage(maximum as int, maximum as int),
        payload + 1 <= usize::MAX,
{
}

proof fn unavailability_excludes_policy_and_request_failures(failure: Failure)
    ensures
        (reported(failure) is Unavailable) <==>
            !(failure is Denied || failure is Tls || failure is Invalid || failure is TooLarge),
        reported(Failure::Timeout) is Unavailable,
{
}

}
