// What a store relies on when it keeps a file under a name.

use crate::table_name::*;
use vstd::prelude::*;

verus! {

/// TABLE-NAME-1: the name of a trie, a group or a pack says again what it was written from.
fn an_owner_reads_back(owner: &Owner)
    requires owner_nameable(owner.says()),
{
    let mut name: Vec<u8> = Vec::new();
    push_owner(&mut name, owner);
    let read = read_owner(name.as_slice(), 0);
    proof {
        let none = Seq::<u8>::empty();
        assert(name@.skip(0) =~= owner_text(owner.says(), none));
        assert(owner_at(name@, 0, owner.says(), none));
        assert(read is Some && (read->0).0.says() == owner.says());
        assert(name@.skip((read->0).1 as int).len() == 0);
        assert((read->0).1 == name@.len());
    }
}

/// TABLE-NAME-2: two of them never share a name.
fn two_owners_have_two_names(name: &[u8], one: Ghost<Owned>, other: Ghost<Owned>)
    requires
        owner_nameable(one@), owner_nameable(other@), name@ == owner_text(one@, Seq::empty()),
        name@ == owner_text(other@, Seq::empty()),
    ensures one@ == other@,
{
    proof { assert(name@.skip(0) =~= name@); }
    let read = read_owner(name, 0);
    proof {
        assert(owner_at(name@, 0, one@, Seq::empty()));
        assert(owner_at(name@, 0, other@, Seq::empty()));
    }
}

/// TABLE-NAME-3: the name of an artefact says again its owner, its kind, its definition and its version.
fn an_artefact_reads_back(owner: &Owner, kind: &[u8], ordinal: u32, encoding: &[u8], version: i64)
    requires owner_nameable(owner.says()), component(kind@), component(encoding@),
{
    let name = write_artefact(owner, kind, ordinal, encoding, version);
    let read = read_artefact(name.as_slice());
    assert(read is Some);
    assert(read->0.owner.says() == owner.says() && read->0.ordinal == ordinal && read->0.version == version);
    assert(name@.subrange(read->0.kind.0 as int, read->0.kind.1 as int) == kind@);
    assert(name@.subrange(read->0.encoding.0 as int, read->0.encoding.1 as int) == encoding@);
}

/// TABLE-NAME-4: two artefacts never share a name.
fn two_artefacts_have_two_names(
    name: &[u8], one: Ghost<(Owned, Seq<u8>, u32, Seq<u8>, i64)>, other: Ghost<(Owned, Seq<u8>, u32, Seq<u8>, i64)>,
)
    requires
        owner_nameable(one@.0), component(one@.1), component(one@.3), owner_nameable(other@.0), component(other@.1),
        component(other@.3), name@ == artefact_text(one@.0, one@.1, one@.2, one@.3, one@.4),
        name@ == artefact_text(other@.0, other@.1, other@.2, other@.3, other@.4),
    ensures one@ == other@,
{
    let read = read_artefact(name);
}

}
