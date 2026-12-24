//! What stands before each step that destroys the uploads of an erase attempt.

use crate::{contract::{Law, Next}, upload_discard_run::*};
use vstd::prelude::*;

verus! {

/// **No key goes before the names are closed and the readers of the key are counted.**
proof fn a_key_goes_after_the_reservation_and_the_lease<K, C, O, F>(run: DiscardRun<K, C, O>, ring: K)
    requires <DiscardRun<K, C, O> as Law<Act<K, C, O>, Told<O, F>, End<F>>>::awaits(&run, Act::Retire(ring)),
    ensures reserved(), leased(),
{
}

/// **A claim goes last.** No key opens the uploads that go with it, no key is left to take, and the leases were written again
/// after the last one.
proof fn a_claim_goes_last<K, C, O, F>(run: DiscardRun<K, C, O>, uploads: Vec<O>)
    requires <DiscardRun<K, C, O> as Law<Act<K, C, O>, Told<O, F>, End<F>>>::awaits(&run, Act::Remove(uploads)),
    ensures reserved(), all_unopened(uploads@), run.rings@.len() == 0, run.shared@.len() == 0, run.took_key ==> leased_after(),
{
}

/// **An upload of an unknown swap is never destroyed**, also where another swap that landed leads to it.
fn an_unknown_swap_keeps_its_uploads(landed: bool) -> (out: Fate)
    ensures out is Kept,
{
    fate(landed, true)
}

}
