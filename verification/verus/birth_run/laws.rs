//! What stands outside a segment when its keys may go.

use crate::{birth_run::*, contract::Law, own_birth::BirthCopy};
use vstd::prelude::*;

verus! {

/// The birth of a database that was born of another one is never lost with the segment that can hold it.
proof fn an_owed_birth_is_copied<E>(owes: BirthCopy)
    requires
        <BirthRun as Law<Ask, Told<E>, Result<(), Refusal<E>>>>::meets(owes, Ok(())),
        !(owes is No),
        born_of_another(),
    ensures
        copied(),
{
}

}
