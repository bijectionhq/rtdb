//! Interactions between the authority, inventory and standing decisions.

use crate::births_step::may_bind_rule;
use crate::receipt_reclamation_step::raises_watermark_rule;
use crate::restore_w50_step::owner_evidence_rule;
use crate::standing_w50_step::{blocks_end_rule, retire_replaced_rule, selects_rule};
use crate::terminal_evidence_cutover_w50_step::expiry_floor_rule;
use vstd::prelude::*;

verus! {

proof fn publication_never_reopens_a_receipt(current: Option<i64>, through: i64, issued: i64)
    requires
        raises_watermark_rule(current, through),
        issued <= expiry_floor_rule(current),
    ensures
        issued <= expiry_floor_rule(Some(through)),
        !raises_watermark_rule(Some(through), expiry_floor_rule(current)),
{
    match current {
        None => {},
        Some(_) => {},
    }
}

proof fn authority_is_specific_to_the_order(valid: bool, feed: bool, member: bool, suspension: bool, caller: bool)
    ensures
        (may_bind_rule(valid, feed, member) && owner_evidence_rule(suspension, caller) == Some(true))
            <==> (valid && feed && member && suspension && caller),
{
}

proof fn a_restored_writer_is_retired(prior: u64, replaced: u64, successor: u64)
    requires successor > retire_replaced_rule(prior, replaced),
    ensures successor > prior, successor > replaced,
{
}

proof fn matching_a_cut_does_not_lift_quarantine(version: u64, position: u64, held: u64, verified: u64)
    requires selects_rule(true, version, version, position, position, verified, held),
    ensures verified == held, blocks_end_rule(true, true), !blocks_end_rule(true, false),
{
}

}
