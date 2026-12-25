//! What a restore may rely on that begins.

use crate::{contract::Law, mark_run::*};
use vstd::prelude::*;

verus! {

/// A restore that goes on after this has hidden the head, and a due looks after it.
proof fn a_begun_restore_is_marked<E>()
    requires
        <MarkRun as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::meets((), Ok(())),
    ensures
        marked(),
{
}

}
