// What a probe of a member never reads.

use vstd::prelude::*;

use crate::family_step::*;

verus! {

fn a_parked_read_has_both_authorities(covered: Option<bool>, local: Option<bool>, recorded: u64, answered: Option<u64>) {
    if !member_gate(Evidence::Coverage(covered)) { return; }
    if !member_gate(Evidence::Route(local)) { return; }
    let by = read_by(Rest::Parked { recorded, answered });
    assert(by is Prefix ==> covered == Some(true) && local != Some(false) && answered == Some(recorded));
    assert(by == ReadBy::Prefix(Prefix::Recorded) <==> answered == Some(recorded));
}

/// FAMILY-WALK-1: a parked member that no round confirms is read by nobody.
fn an_unconfirmed_prefix_is_not_read(recorded: u64) {
    let by = read_by(Rest::Parked { recorded, answered: None });
    assert(by is Nobody);
}

}
