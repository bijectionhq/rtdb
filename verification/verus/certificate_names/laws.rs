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

/// A certificate with a URI that nobody knows is none, wherever the URI stands.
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
        assert(false);
    }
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
