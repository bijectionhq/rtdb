//! What may be asked before the key is durable.

use crate::secret_run::{Ask, durable, may_ask};
use vstd::prelude::*;

verus! {

/// While the key is not in both regions, a run only reads or makes the key.
proof fn nothing_is_stored_under_a_key_that_is_not_durable(ask: Ask)
    requires
        may_ask(ask),
        !durable(),
    ensures
        ask is Open || ask is Key,
{
}

}
