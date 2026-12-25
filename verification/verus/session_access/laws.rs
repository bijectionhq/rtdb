//! PostgreSQL's rule of the default access: it holds for each new transaction, and a statement outside one is one.

use crate::access_step::{Lone, Opens, lone_opens, opens, takes_writes};
use vstd::prelude::*;

verus! {

/// SESSION-ACCESS-1. A write by itself is taken where a transaction that declares no access could write.
fn a_write_alone_has_the_access_of_a_new_transaction(clock_pinned: bool, read_only: Option<bool>) -> (out: (Option<Opens>, Opens))
    ensures out.0 is None <==> out.1 is ReadOnly,
{
    (lone_opens(Lone::Writes, clock_pinned, read_only), opens(clock_pinned, read_only))
}

/// A session that is set to READ ONLY opens nothing for a write.
fn a_reader_writes_nothing_alone(clock_pinned: bool) -> (out: Option<Opens>)
    ensures out is None,
{
    lone_opens(Lone::Writes, clock_pinned, Some(true))
}

/// Nor does a transaction that such a session opens, whatever opens it, take a write.
fn a_transaction_of_a_reader_takes_no_write(clock_pinned: bool) -> (out: bool)
    ensures !out,
{
    takes_writes(opens(clock_pinned, Some(true)))
}

}
