//! A statement that names a snapshot token reads at that token's cut or not at all.

use crate::token_step::{Asks, Stands, at_admission, once_admitted};
use vstd::prelude::*;

verus! {

/// TOKEN-OF-STATEMENT-1. A token that the statement names is never passed over, neither before nor after the read is admitted.
fn a_named_token_is_obeyed_or_refused(captured: bool, held: bool) -> (ends: (Stands, Stands))
    ensures
        captured ==> ends.0 is Refused,
        !captured ==> ends.0 is Asked,
        !held ==> ends.1 is Refused,
{
    let asks = Asks::of(Some(true));
    (at_admission(asks, captured), once_admitted(asks, held))
}

}
