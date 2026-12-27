//! Composition laws for the calls of a hosted database, the classes of a storage request and the debt of derived copies.

use crate::{storage_step as storage};
use vstd::prelude::*;

verus! {

/// No cause, stated or not, settles a request that may have applied.
proof fn no_cause_settles_an_open_effect<C>(unknown: C, fact: Option<C>, kind: C)
    ensures storage::settled(true, unknown, storage::stated(fact, kind)) == unknown,
{
}

}
