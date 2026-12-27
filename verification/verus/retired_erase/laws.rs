//! An accepted restore lies above every erase whose rows nothing names any more.

use crate::retired_erase::{earliest_restore, loses_names, reachable};
use vstd::prelude::*;

verus! {

/// RETIRED-ERASE-1: `unnamed` is at or after the version `effect` at which a retired erase took effect. A restore that is accepted
/// goes to a version after it, so it undoes no erase whose rows nobody can name.
fn an_accepted_restore_undoes_no_forgotten_erase(cut: u64, unnamed: u64, Ghost(effect): Ghost<u64>) -> (accepted: bool)
    requires effect <= unnamed,
    ensures accepted ==> effect < cut,
{
    !loses_names(cut, unnamed)
}

/// RETIRED-ERASE-2: the version that a refusal names is accepted when it is asked.
fn a_named_version_is_accepted(unnamed: u64, floor: u64, head: u64) {
    if let Some(at) = earliest_restore(unnamed, floor, head) {
        let refused = loses_names(at, unnamed);
        assert(reachable(at, unnamed, floor) && !refused);
    }
}

}
