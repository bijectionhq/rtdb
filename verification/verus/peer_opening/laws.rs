// What the ingress and a reader can open.

use vstd::prelude::*;

use crate::ask_step::PoolOf;
use crate::open_step::{may_open, Holder, Opens};
use crate::opening_step::{Served, admissible_limits, reserve_connection, select_ingress};

verus! {

/// PEER-OPENING-1: the ingress opens the listener for clients and nothing else. No process shares a pool with it.
fn the_ingress_only_carries_clients(own: PoolOf, same_cell: bool, opens: Opens) {
    let opened = may_open(own, PoolOf::Ingress, same_cell, false, Holder::Ingress, opens);
    assert(opened ==> opens is Clients && own is Data && same_cell);
}

/// PEER-OPENING-2: a process that writes nothing carries no client's call to a writer.
fn a_reader_carries_no_call(own: PoolOf, from: PoolOf, same_cell: bool, same_pool: bool, opens: Opens) {
    let opened = may_open(own, from, same_cell, same_pool, Holder::Reader, opens);
    assert(opened ==> opens is OwnerTime && same_pool);
}

fn a_node_uses_a_common_protocol(pgwire: Option<u64>, grpc: Option<u64>, pg: bool, h2: bool) {
    let selected = select_ingress(pgwire, grpc, pg, h2);
    let route = selected;
    match route {
        Some(Served::Pgwire(p)) => { assert(pg && pgwire == Some(p)); }
        Some(Served::Grpc(g)) => { assert(h2 && grpc == Some(g) && (!pg || pgwire is None)); }
        None => { assert((!pg || pgwire is None) && (!h2 || grpc is None)); }
    }
    if pg && pgwire.is_some() {
        let preferred = selected.unwrap();
        assert(preferred is Pgwire);
    }
}

fn a_pool_can_fill_but_not_exceed_its_limit(total: usize, per_pool: usize, candidates: usize, permits: usize) {
    if admissible_limits(total, per_pool, candidates, permits) {
        let last = reserve_connection(per_pool - 1, per_pool);
        assert(last == Some(per_pool));
        let full = reserve_connection(per_pool, per_pool);
        assert(full is None);
    }
}

}
