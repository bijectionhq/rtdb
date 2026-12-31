//! A missing scan has different consequences for a relation and a vector router.

use crate::cbor_record_w43_step::end_result;
use crate::index_settlement_w43_step::router_read;
use crate::transaction_sql_w43_step::local_read;
use vstd::prelude::*;

verus! {

/// Only an inspected literal operator with no stable expression can defer to its children.
proof fn independent_chain(parent: Option<bool>, child: Option<bool>)
    ensures
        (!local_read(parent) && !local_read(child))
            <==> (parent == Some(false) && child == Some(false)),
{
}

/// A skipped expression scan is conservative, while a skipped index scan excludes a router read.
/// With an actual observation, both decisions follow its value.
proof fn skipped_and_completed_scans(observation: Option<bool>)
    ensures
        (local_read(observation) != router_read(observation)) <==> (observation is None),
        router_read(observation) ==> local_read(observation),
        (observation is None) ==> local_read(observation) && !router_read(observation),
{
    match observation {
        None => {},
        Some(true) => {},
        Some(false) => {},
    }
}

/// Even one extra byte turns a complete record into a refusal carrying the new length.
proof fn extending_a_record(remaining: usize, longer: usize)
    requires remaining < longer,
    ensures
        end_result(longer) == Err(longer),
        end_result(remaining) != end_result(longer),
{
}

}
