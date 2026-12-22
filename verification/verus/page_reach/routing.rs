use crate::family::{self, KeyFamily};
use vstd::{prelude::*, string::{is_ascii_spec_bytes, StringSliceAdditionalSpecFns}};

verus! {
pub(super) open spec fn catalog() -> Seq<u8> { seq![99u8, 97, 116, 97, 108, 111, 103] }

pub(super) open spec fn collection() -> Seq<u8> { seq![99u8, 111, 108, 108, 101, 99, 116, 105, 111, 110] }

proof fn labels()
    ensures
        "catalog".spec_bytes() == catalog(), "collection".spec_bytes() == collection(),
        !catalog().contains(47), !collection().contains(47),
{
    reveal_strlit("catalog");
    reveal_strlit("collection");
    is_ascii_spec_bytes("catalog");
    is_ascii_spec_bytes("collection");
    assert("catalog".spec_bytes() =~= catalog()) by {
        assert forall|i: int| 0 <= i < 7 implies "catalog".spec_bytes()[i] == #[trigger] catalog()[i] by {
            if i == 0 {} else if i == 1 {} else if i == 2 {} else if i == 3 {}
            else if i == 4 {} else if i == 5 {} else { assert(i == 6); }
        }
    }
    assert("collection".spec_bytes() =~= collection()) by {
        assert forall|i: int| 0 <= i < 10 implies "collection".spec_bytes()[i] == #[trigger] collection()[i] by {
            if i == 0 {} else if i == 1 {} else if i == 2 {} else if i == 3 {}
            else if i == 4 {} else if i == 5 {} else if i == 6 {} else if i == 7 {}
            else if i == 8 {} else { assert(i == 9); }
        }
    }
    assert(!catalog().contains(47)) by(compute);
    assert(!collection().contains(47)) by(compute);
}

pub(super) open spec fn below(prefix: Seq<u8>, raw: Seq<u8>) -> bool {
   raw.len() > prefix.len() + 1 && raw.take(prefix.len() as int + 1) == prefix.push(47)
}

proof fn directory(prefix: Seq<u8>, raw: Seq<u8>)
    requires !prefix.contains(47),
    ensures below(prefix, raw) == (family::head(raw) == prefix && family::tail(raw).len() > 0),
{
    raw.index_of_first_ensures(47);
    let n = prefix.len() as int;
    if below(prefix, raw) {
        assert(raw.take(n + 1)[n] == 47);
        assert(raw.contains(47));
        let j = raw.index_of_first(47).unwrap();
        if j < n {
            assert(raw.take(n + 1)[j] == 47);
            assert(prefix[j] == 47);
        }
        assert(j == n);
        assert(raw.take(n) =~= prefix);
    }
    if family::head(raw) == prefix && family::tail(raw).len() > 0 {
        assert(raw.index_of_first(47) == Some(n));
        assert(raw.take(n + 1) =~= prefix.push(47));
    }
}

pub(super) fn route(raw: &[u8]) -> (out: Option<KeyFamily>)
    ensures
        (out == Some(KeyFamily::CatalogPage)) == below(catalog(), raw@),
        (out == Some(KeyFamily::CollectionOfNames)) == below(collection(), raw@),
{
    let result = KeyFamily::classify(raw);
    proof {
        labels();
        directory(catalog(), raw@);
        directory(collection(), raw@);
        assert(catalog().len() != collection().len());
    }
    if let Some(key) = result {
        let space = key.space();
        let sealed = key.sealed();
        let durable = key.custody();
        let closed = key.requires_close();
        let ships = key.ships_to_recovery();
        assert(below(catalog(), raw@) ==> space is Unit && sealed && durable is Durable && closed && ships);
        assert(below(collection(), raw@) ==> space is Register && !sealed && durable is Durable && !closed && !ships);
    }
    result
}
}
