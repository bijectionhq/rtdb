// Which records of the registers bucket a role reaches.
use crate::family::{creates_only, pool_scoped, GrantClass};
use crate::grant_types::Principal;
use crate::right_step::*;
use vstd::prelude::*;

verus! {

/// REGISTER-RIGHTS-1: a process of one pool writes no record of another pool, and none by which Control rules the cell. So a
/// node that was taken over takes over neither the other pools nor the cell.
fn a_pool_stays_within_itself(principal: Principal, class: GrantClass)
    requires !(principal is Control),
{
    let out = grant(principal, class);
    assert(rules_the_cell(class) ==> out.write is None);
    assert(pool_scoped(class) ==> (out.write matches Some((_, reach)) ==> reach is OwnPool));
}

/// REGISTER-RIGHTS-2: the bucket's own policy refuses a node to replace or delete what it may only read or create, and takes
/// none of the rights away that the node needs.
fn the_bucket_shields_what_a_node_must_not_replace(class: GrantClass) {
    let node = grant(Principal::Node, class);
    let shielded = shields(node);
    assert(creates_only(class) ==> shielded);
    assert(rules_the_cell(class) && !(class is CellControlOnly) ==> shielded);
    assert(!creates_only(class) && !rules_the_cell(class) ==> !shielded);
}

/// REGISTER-RIGHTS-3: each grant names a scope that its class has, so a policy is rendered for every role.
fn every_grant_has_a_pattern(principal: Principal, class: GrantClass) {
    let out = grant(principal, class);
    let kind = class.scope_kind();
    if let Some(reach) = out.read {
        let read = scope_of(kind, reach);
        assert(read is Some);
    }
    if let Some((_, reach)) = out.write {
        let written = scope_of(kind, reach);
        assert(written is Some);
        assert(!(principal is Control) ==> !(written == Some(RegisterScope::EveryPool)));
    }
}

/// REGISTER-RIGHTS-4: whoever writes a record can read it there, so a write without an answer can be settled.
fn a_writer_reads_what_it_writes(principal: Principal, class: GrantClass) {
    let out = grant(principal, class);
    assert(out.write matches Some((_, there)) ==> (out.read matches Some(seen) && (seen == there || seen is EveryPool)));
}

/// REGISTER-RIGHTS-5: a role lists no class of the cell that it may not read. A follower, a worker and an ingress neither read
/// nor list the trust facts.
fn nobody_lists_what_it_may_not_read(principal: Principal, class: GrantClass) {
    let own = grant(principal, class);
    let listed = may_list(own);
    assert(own.read is None ==> !listed);
    assert(class is CellTrustCreateOnly && !(principal is Control || principal is Node) ==> !listed);
}

}
