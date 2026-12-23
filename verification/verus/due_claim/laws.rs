//! What the end of a claim means for the due item. The work of an item that is discharged is lost if it was not done.

use vstd::prelude::*;

use crate::claim_step::*;

verus! {

/// No failure discharges an item, wherever the database is.
fn a_failed_item_is_never_discharged(after: PlaceAfter) {
    let failed = claim_end(Fired::Failed, after);
    let not_handed_over = claim_end(Fired::NotHandedOver, after);
    let given_back = claim_end(Fired::GivenBack, after);
    assert(!(failed is Discharge) && !(not_handed_over is Discharge) && !(given_back is Discharge));
}

/// The act of a database that left the pool may have run on what it left behind. Only the pool that took the due ends it here.
fn an_item_of_a_moved_database_ends_only_by_a_hand_over(fired: Fired) {
    let asked = asks_place(fired);
    let end = claim_end(fired, PlaceAfter::Away);
    assert(asked ==> !(end is Discharge));
    assert(end is Discharge ==> fired is HandedOver);
}

/// Where nobody can say whether the database is still here, no act that succeeded discharges its item.
fn an_unread_place_discharges_nothing(fired: Fired) {
    let asked = asks_place(fired);
    let end = claim_end(fired, PlaceAfter::Unread);
    assert(asked ==> !(end is Discharge));
}

/// Only a failure counts as one.
fn only_a_failure_backs_off(fired: Fired, after: PlaceAfter) {
    let end = claim_end(fired, after);
    assert(end is BackOff ==> fired is Failed || fired is NotHandedOver);
}

}
