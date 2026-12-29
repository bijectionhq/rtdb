//! Bytes sealed for one place never open as another's.
//!
//! The premises are of the cipher: an authenticated opening succeeds only with the bytes that were authenticated at the
//! sealing and with the same nonce, and two headers with one SHA-256 digest are the same header. What stands here is that
//! nothing gets lost on the way to the cipher: one string of authenticated bytes has one header, one kind of key, one mark
//! of the end and one list of parts.
//!
//! For a unit the parts are the purpose, the name of the object and the locator of its key. So the header of a damaged
//! copy can name the key of another page, but no page opens under it: not another object's, not one of another keyring, and
//! not another chunk of the same object.

use vstd::prelude::*;

use crate::{big_endian, chunk_nonce::nonce, framing::{framed_ends, framed_layout}};
use super::place::{chunk, last_mark, place};

verus! {

pub open spec fn encodable(parts: Seq<Seq<u8>>) -> bool {
    forall|at: int| 0 <= at < parts.len() ==> #[trigger] parts[at].len() <= u64::MAX
}

/// A part that is pushed on an encoded place gives the place with one more part.
pub proof fn a_pushed_part_is_the_last(parts: Seq<Seq<u8>>, part: Seq<u8>)
    ensures place(parts.push(part)) == place(parts) + framed_layout(part)
    decreases parts.len()
{
    reveal(place);
    let more = parts.push(part);
    if parts.len() == 0 {
        assert(more.drop_first() =~= Seq::<Seq<u8>>::empty());
        assert(place(more.drop_first()) =~= Seq::<u8>::empty());
        assert(place(more) =~= place(parts) + framed_layout(part));
    } else {
        assert(more.drop_first() =~= parts.drop_first().push(part));
        assert(more[0] == parts[0]);
        a_pushed_part_is_the_last(parts.drop_first(), part);
        assert(place(more) =~= place(parts) + framed_layout(part));
    }
}

/// The place of one part, as `Place::of` builds it.
pub proof fn a_place_begins_with_its_purpose(purpose: Seq<u8>)
    ensures place(seq![purpose]) == framed_layout(purpose)
{
    assert(Seq::<Seq<u8>>::empty().push(purpose) =~= seq![purpose]);
    a_pushed_part_is_the_last(Seq::empty(), purpose);
    assert(place(Seq::<Seq<u8>>::empty()) =~= Seq::<u8>::empty()) by { reveal(place); }
    assert(place(seq![purpose]) =~= framed_layout(purpose));
}

pub proof fn one_encoding_has_one_place(one: Seq<Seq<u8>>, other: Seq<Seq<u8>>)
    requires encodable(one), encodable(other), place(one) == place(other)
    ensures one == other
    decreases one.len()
{
    reveal(place);
    if one.len() == 0 || other.len() == 0 {
        if one.len() != 0 { assert(place(one).len() >= 8); }
        if other.len() != 0 { assert(place(other).len() >= 8); }
        assert(one =~= other);
    } else {
        let (rest, others) = (one.drop_first(), other.drop_first());
        assert(one[0].len() <= u64::MAX && other[0].len() <= u64::MAX);
        framed_ends(one[0], other[0], place(rest), place(others));
        assert forall|at: int| 0 <= at < rest.len() implies #[trigger] rest[at].len() <= u64::MAX by {
            assert(rest[at] == one[at + 1]);
        }
        assert forall|at: int| 0 <= at < others.len() implies #[trigger] others[at].len() <= u64::MAX by {
            assert(others[at] == other[at + 1]);
        }
        one_encoding_has_one_place(rest, others);
        assert(one =~= seq![one[0]] + rest);
        assert(other =~= seq![other[0]] + others);
    }
}

/// A chunk that authenticates as another chunk is that chunk: the same place in the same frame.
pub proof fn a_chunk_opens_only_at_its_own_place(
    header: Seq<u8>, last: bool, kind: Seq<u8>, parts: Seq<Seq<u8>>, ordinal: u64,
    header2: Seq<u8>, last2: bool, kind2: Seq<u8>, parts2: Seq<Seq<u8>>, ordinal2: u64,
)
    requires
        header.len() == 32, header2.len() == 32, kind.len() <= u64::MAX, kind2.len() <= u64::MAX,
        encodable(parts), encodable(parts2),
        chunk(header, last, kind, place(parts)) == chunk(header2, last2, kind2, place(parts2)),
        nonce(ordinal) == nonce(ordinal2),
    ensures header == header2, last == last2, kind == kind2, parts == parts2, ordinal == ordinal2
{
    let (tail, tail2) = (framed_layout(kind) + place(parts), framed_layout(kind2) + place(parts2));
    big_endian::heads(header, header2, last_mark(last) + tail, last_mark(last2) + tail2);
    big_endian::heads(last_mark(last), last_mark(last2), tail, tail2);
    assert(last_mark(last)[0] == last_mark(last2)[0]);
    framed_ends(kind, kind2, place(parts), place(parts2));
    one_encoding_has_one_place(parts, parts2);
    let zeros = seq![0u8, 0u8, 0u8, 0u8];
    big_endian::heads(zeros, zeros, big_endian::bytes(ordinal), big_endian::bytes(ordinal2));
    big_endian::value_bytes(ordinal);
    big_endian::value_bytes(ordinal2);
}

/// A page of a unit opens only for the object it was sealed for and under the key that it was sealed under.
pub proof fn a_page_opens_only_for_its_own_unit(
    purpose: Seq<u8>, object: Seq<u8>, locator: Seq<u8>, object2: Seq<u8>, locator2: Seq<u8>,
)
    requires
        purpose.len() <= u64::MAX, object.len() <= u64::MAX, object2.len() <= u64::MAX,
        locator.len() <= u64::MAX, locator2.len() <= u64::MAX,
        place(seq![purpose, object, locator]) == place(seq![purpose, object2, locator2]),
    ensures object == object2, locator == locator2
{
    let (one, other) = (seq![purpose, object, locator], seq![purpose, object2, locator2]);
    one_encoding_has_one_place(one, other);
    assert(one[1] == other[1] && one[2] == other[2]);
}

/// A context of a portable record: whether it is there, and then itself.
pub open spec fn context(given: Option<Seq<u8>>) -> Seq<Seq<u8>> {
    match given {
        Some(given) => seq![seq![1u8], given],
        None => seq![seq![0u8]],
    }
}

/// The parts that `PortableBinding` seals a session record for.
pub open spec fn portable(head: Seq<Seq<u8>>, database: Option<Seq<u8>>, principal: Option<Seq<u8>>) -> Seq<Seq<u8>> {
    head + (context(database) + context(principal))
}

/// Whatever follows a context, its end is known.
pub proof fn a_context_ends(
    given: Option<Seq<u8>>, other: Option<Seq<u8>>, rest: Seq<Seq<u8>>, others: Seq<Seq<u8>>,
)
    requires context(given) + rest == context(other) + others
    ensures given == other, rest == others
{
    let one = context(given) + rest;
    let two = context(other) + others;
    assert(one[0] == context(given)[0] && two[0] == context(other)[0]);
    assert(one[0][0] == two[0][0]);
    assert(seq![1u8][0] != seq![0u8][0]);
    assert(given is Some <==> other is Some);
    if given is Some {
        assert(one[1] == context(given)[1] && two[1] == context(other)[1]);
        assert(rest =~= one.skip(2) && others =~= two.skip(2));
    } else {
        assert(rest =~= one.skip(1) && others =~= two.skip(1));
    }
}

/// A record of one database and principal is no record of another, and one without a context is none with it.
/// `head` is the purpose, the kind of the record and the number of its key.
pub proof fn a_portable_record_has_one_context(
    head: Seq<Seq<u8>>, database: Option<Seq<u8>>, principal: Option<Seq<u8>>,
    other_head: Seq<Seq<u8>>, other_database: Option<Seq<u8>>, other_principal: Option<Seq<u8>>,
)
    requires
        head.len() == 3, other_head.len() == 3,
        encodable(portable(head, database, principal)),
        encodable(portable(other_head, other_database, other_principal)),
        place(portable(head, database, principal)) == place(portable(other_head, other_database, other_principal)),
    ensures head == other_head, database == other_database, principal == other_principal
{
    let one = portable(head, database, principal);
    let other = portable(other_head, other_database, other_principal);
    one_encoding_has_one_place(one, other);
    assert(head =~= one.take(3));
    assert(other_head =~= other.take(3));
    assert(context(database) + context(principal) =~= one.skip(3));
    assert(context(other_database) + context(other_principal) =~= other.skip(3));
    a_context_ends(database, other_database, context(principal), context(other_principal));
    a_context_ends(principal, other_principal, Seq::empty(), Seq::empty());
}

}
