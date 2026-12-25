//! No end of a transaction under a client key denies an earlier one.

use crate::unasked_step::{ends_as_rollback, unasked};
use rtdb_value::error::Key;
use vstd::prelude::*;

verus! {

/// KEY-DOUBT-1. A failed transaction whose end is answered as a mere rollback has no key that is open.
fn a_mere_rollback_leaves_no_key_open(told: bool, client_key: bool) -> (open: bool)
    ensures !open,
{
    ends_as_rollback(told, client_key) && matches!(unasked(client_key), Key::Uncompared)
}

}
