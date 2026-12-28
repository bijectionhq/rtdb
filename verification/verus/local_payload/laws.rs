//! What the callers of the payload custody may conclude from its answers.

use crate::payload_step::{Refusal, lasting, told};
use vstd::prelude::*;

verus! {

/// A key is told as gone only where the directory had none, and then the payload never opens again.
proof fn a_key_told_as_gone_was_erased<E>(opened: Result<(), (Refusal, E)>)
    requires told(opened) == Ok::<bool, E>(false),
    ensures
        opened is Err,
        opened->Err_0.0 is Erased,
        lasting(opened->Err_0.0),
{
}

/// A payload that opens has its key.
proof fn an_opened_payload_has_its_key<E>(opened: Result<(), (Refusal, E)>)
    requires opened is Ok,
    ensures told(opened) == Ok::<bool, E>(true),
{
}

/// A refusal that can pass says nothing of the key, and the caller gets the error itself.
proof fn a_passing_refusal_tells_of_no_key<E>(refusal: Refusal, error: E)
    requires !lasting(refusal),
    ensures told(Err::<(), (Refusal, E)>((refusal, error))) == Err::<bool, E>(error),
{
}

}
