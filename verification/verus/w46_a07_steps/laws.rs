//! A covered, nonempty request witnesses a named grant.
//! Cursor inspection requires a read transaction.

use crate::execute_w46_step::admitted_inspection;
use crate::principal_w46_step::{permitted, table_role};
use vstd::prelude::*;

verus! {

spec fn covered(grant: Seq<int>, request: Seq<int>) -> bool {
    forall|i: int| 0 <= i < request.len() ==> grant.contains(#[trigger] request[i])
}

proof fn binding_witnesses_a_table_role(grant: Seq<int>, request: Seq<int>, count: usize)
    requires
        grant.len() == count,
        permitted(request.len() > 0, covered(grant, request)),
    ensures
        table_role(Some(count)),
        request.len() > 0,
        grant.contains(request[0]),
{
    assert(grant.contains(request[0]));
    let i = choose|i: int| 0 <= i < grant.len() && #[trigger] grant[i] == request[0];
    assert(i < grant.len());
}

proof fn an_empty_request_cannot_bind(grant: Seq<int>)
    ensures !permitted(false, covered(grant, Seq::empty())),
{
}

proof fn only_reading_shows_can_redeem_a_cursor(params: bool, show: bool)
    ensures
        !admitted_inspection(params, show, false),
        admitted_inspection(params, show, true) <==> (show && !params),
{
}

}
