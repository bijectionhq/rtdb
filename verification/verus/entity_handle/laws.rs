use crate::big_endian;
use crate::handle::{Handle, Identity, encoded, encoded_shape, identity, whole};
use crate::signed_word::{signed_spec, signed_words};
use vstd::prelude::*;

verus! {

/// Two identities with one handle are one identity, of one kind.
proof fn a_handle_names_one_identity(a: Identity, b: Identity)
    requires whole(a), whole(b), encoded(a) == encoded(b),
    ensures a == b,
{
    encoded_shape(a);
    encoded_shape(b);
    if let (Identity::Integer(x), Identity::Integer(y)) = (a, b) {
        big_endian::value_bytes(signed_spec(x));
        big_endian::value_bytes(signed_spec(y));
        signed_words(x, y);
    }
}

/// An identity reads back from the tag and payload that it writes.
fn a_written_handle_reads_back(id: Handle<'_>)
    requires whole(identity(id)),
{
    let word = id.word();
    let (tag, payload) = id.parts(&word);
    let mut handle = Vec::new();
    handle.push(tag);
    handle.extend_from_slice(payload);
    proof! { assert(handle@ =~= encoded(identity(id))); }
    let read = Handle::split(handle.as_slice());
    assert(read is Some);
    proof! { a_handle_names_one_identity(identity(read->Some_0), identity(id)); }
    assert(identity(read->Some_0) == identity(id));
}

}
