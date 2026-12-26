//! Composition laws for the six production decisions.

use crate::{assemble_step, cleared_step, image_holders_step, port_step, replaced_step, request_step};
use vstd::prelude::*;

verus! {

proof fn only_a_peer_can_stop_refresh<E>(error: E, moved: bool)
    ensures
        image_holders_step::after_error(error, false, moved) == image_holders_step::Refresh::Next(error),
        image_holders_step::after_error(error, true, moved) is Stop <==> moved,
{
}

proof fn recomposition_keeps_both_grants<T, G>(reply: T, first: G, second: G)
    ensures
        cleared_step::carried(reply, cleared_step::combined(seq![first], seq![second]))
            == (reply, seq![first, second]),
{
    assert(cleared_step::combined(seq![first], seq![second]) =~= seq![first, second]);
}

proof fn analytical_check_also_checks_the_same_storage<C>(checks: assemble_step::Checks<C>, config: C)
    requires assemble_step::reads(checks) == Some(config),
    ensures assemble_step::stores(checks) == Some(config),
{
}

proof fn issuance_dispatch_preserves_operation_and_key<K>(renewing: bool, key: K)
    ensures port_step::forwarded(port_step::bound(renewing, key)) == (renewing, key),
{
}

proof fn writing_another_schema_does_not_bar_a_declaration(a: Seq<char>, b: Seq<char>, table: Seq<char>)
    requires a != b,
    ensures request_step::allowed(request_step::same(a, table, b, table)),
{
}

proof fn writing_a_table_bars_reordering_its_declaration(schema: Seq<char>, table: Seq<char>)
    ensures !request_step::allowed(request_step::same(schema, table, schema, table)),
{
}

proof fn touching_windows_do_not_replace_each_other(from: i64, edge: i64, until: Option<i64>)
    ensures
        !replaced_step::intersects(from, Some(edge), edge, until),
        !replaced_step::intersects(edge, until, from, Some(edge)),
{
}

proof fn delete_overlap_is_symmetric(a: i64, b: Option<i64>, c: i64, d: Option<i64>)
    ensures replaced_step::intersects(a, b, c, d) == replaced_step::intersects(c, d, a, b),
{
}

}
