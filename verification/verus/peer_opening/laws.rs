// What the ingress and a reader can open.

use vstd::prelude::*;

use crate::ask_step::PoolOf;
use crate::open_step::{may_open, Holder, Opens};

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

}
