use crate::kept_arm::{Answered, SubmissionKind, kind_of};
use vstd::prelude::*;

verus! {
fn only_an_applied_client_submission_is_an_append(answered: Answered, maintains: bool, publishes: bool) {
    let kind = kind_of(answered, maintains, publishes);
    assert(kind is Append <==> answered is Applied && !maintains && !publishes);
    assert(kind is Full <==> answered is Full);
}
}
