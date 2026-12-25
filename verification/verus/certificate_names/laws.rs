use vstd::prelude::*;

use crate::names_step::*;

verus! {

/// A role that a certificate names is never lost: it stands in what was read, or the certificate is refused.
fn a_role_is_read_or_refused(uris: &[&[u8]], at: usize)
    requires
        at < uris@.len(),
        kind_of(uris@[at as int]@) == Some(Kind::Role),
{
    if let Ok(read) = read_process(uris) {
        proof { assert(carried(read, uris@[at as int]@)); }
        assert(read.role is Some);
    }
}

/// A certificate of a process with a URI that nobody knows is none, wherever the URI stands. That of a client is none if the
/// URI claims to be RTDB's, in any letter case.
fn an_unknown_uri_refuses(uris: &[&[u8]], at: usize, cell: &[u8])
    requires
        at < uris@.len(),
        kind_of(uris@[at as int]@) is None,
{
    if let Ok(read) = read_process(uris) {
        proof { assert(carried(read, uris@[at as int]@)); }
        assert(false);
    }
    if let Ok(_) = read_client(uris, cell) {
        proof { assert(names_client(uris@[at as int]@, cell@)); }
        assert(!leads_in_any_case(uris@[at as int]@, OURS@));
    }
}

/// A URI that a client's certificate carries for others gives no pool, and the certificate still needs its cell and a pool from
/// another URI. So whoever may add only names of others to a certificate adds no right.
fn a_name_of_others_gives_a_client_nothing(uris: &[&[u8]], at: usize, cell: &[u8])
    requires
        at < uris@.len(),
        kind_of(uris@[at as int]@) is None,
{
    let pool = client_pool(uris[at]);
    assert(pool is None);
    if let Ok(_) = read_client(uris, cell) {
        assert(exists|i: int| 0 <= i < uris@.len() && i != at && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientPool));
        assert(exists|i: int| 0 <= i < uris@.len() && i != at && kind_of((#[trigger] uris@[i])@) == Some(Kind::ClientCell));
    }
}

/// A certificate that names its cell once and a pool is taken, whatever names of others stand beside them.
fn names_of_others_lock_no_client_out(uris: &[&[u8]], of_cell: usize, of_pool: usize, cell: &[u8])
    requires
        of_cell < uris@.len(), of_pool < uris@.len(),
        uris@[of_cell as int]@ == CLIENT_CELL@ + cell@,
        kind_of(uris@[of_cell as int]@) == Some(Kind::ClientCell),
        kind_of(uris@[of_pool as int]@) == Some(Kind::ClientPool),
        forall|i: int| 0 <= i < uris@.len() && i != of_cell && i != of_pool ==>
            kind_of((#[trigger] uris@[i])@) is None && !leads_in_any_case(uris@[i]@, OURS@),
{
    let read = read_client(uris, cell);
    proof {
        assert forall|i: int| 0 <= i < uris@.len() implies names_client((#[trigger] uris@[i])@, cell@) by {
            if i != of_cell && i != of_pool { assert(kind_of(uris@[i]@) is None); }
        }
    }
    assert(read is Ok);
}

/// A certificate that names an operator is none of a process and none of a client, whatever else it names. So no right of one
/// stands for a right of another.
fn an_operator_is_no_process_and_no_client(uris: &[&[u8]], at: usize, cell: &[u8])
    requires
        at < uris@.len(),
        kind_of(uris@[at as int]@) == Some(Kind::Operator),
{
    if let Ok(read) = read_process(uris) {
        proof { assert(carried(read, uris@[at as int]@)); }
        assert(false);
    }
    if let Ok(_) = read_client(uris, cell) {
        proof { assert(names_client(uris@[at as int]@, cell@)); }
        assert(false);
    }
}

/// A name that only begins like another one is not that one.
fn a_beginning_is_not_the_whole(cell: &[u8], longer: &[u8], pool: &[u8])
    requires cell@.len() < longer@.len(),
{
    let admitted = admits(Admits::Cell(cell), longer, pool);
    assert(!admitted);
}

} // verus!
