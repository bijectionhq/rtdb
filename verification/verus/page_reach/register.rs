//! A permanent directory is selected by the register owner at both ends.
//! Every qualified key is protected and reaches the durable register space.
use crate::{
    family::KeyFamily, path::{self, ObjectKey}, permanent::{self, ADMISSION, FLOOR}, routing::{self, collection},
};
use vstd::{prelude::*, string::{is_ascii_spec_bytes, StringSliceAdditionalSpecFns}};

verus! {
proof fn directories()
    ensures
        ADMISSION.spec_bytes().len() == 27, FLOOR.spec_bytes().len() == 28,
        path::name(ADMISSION.spec_bytes()), path::name(FLOOR.spec_bytes()),
        path::child(collection(), ADMISSION.spec_bytes()), path::child(collection(), FLOOR.spec_bytes()),
        ADMISSION.spec_bytes()[11] != FLOOR.spec_bytes()[11],
{
    permanent::labels();
    reveal_strlit("collection/object-admission");
    reveal_strlit("collection/held-answer-floor");
    is_ascii_spec_bytes(ADMISSION);
    is_ascii_spec_bytes(FLOOR);
    let left = ADMISSION.spec_bytes();
    let right = FLOOR.spec_bytes();
    assert(left.len() == 27 && right.len() == 28);
    assert(left.take(10) =~= collection());
    assert(right.take(10) =~= collection());
    assert(left[11] != right[11]);
    assert(left.take(4)[0] == 99);
    assert(right.take(4)[0] == 99);
    assert forall|i: int| 0 <= i < left.len() implies #[trigger] path::acceptable(left, i, true) by {}
    assert forall|i: int| 0 <= i < right.len() implies #[trigger] path::acceptable(right, i, true) by {}
}

pub(super) fn admission() -> (out: ObjectKey)
    ensures out.raw() == ADMISSION.spec_bytes(), out.raw().len() == 27,
{
    proof { directories(); }
    ObjectKey::validated(ADMISSION.to_owned()).ok().unwrap()
}

pub(super) fn entry(root: &ObjectKey, page: &ObjectKey) -> (out: ObjectKey)
    requires
        root.raw() == ADMISSION.spec_bytes() || root.raw() == FLOOR.spec_bytes(),
        root.raw().len() + page.raw().len() + 1 <= isize::MAX,
    ensures
        out.raw() == root.raw().push(47u8) + page.raw(),
        KeyFamily::family(out.raw()) == Some(KeyFamily::CollectionOfNames),
{
    let key = root.joined(page, |_| String::new()).unwrap();
    proof {
        directories();
        let n = root.raw().len() as int;
        assert(key.raw().take(n) =~= root.raw());
        assert(key.raw()[n] == 47);
        assert(key.raw().take(11) =~= collection().push(47u8));
    }
    let kind = routing::route(key.as_str().as_bytes()).unwrap();
    assert(kind is CollectionOfNames);
    let mutation = permanent::mutation(&key);
    assert(mutation.is_err());
    key
}

// A catalog page has a separate admission. The page itself reaches the
// ordinary unit path without acquiring the register's raw-write exception.
pub(super) fn catalog(key: &ObjectKey)
    requires routing::below(routing::catalog(), key.raw()),
    ensures KeyFamily::family(key.raw()) == Some(KeyFamily::CatalogPage),
{
    let kind = routing::route(key.as_str().as_bytes()).unwrap();
    proof {
        directories();
        let raw = key.raw();
        assert(raw.take(8)[1] == 97);
        let a = ADMISSION.spec_bytes();
        let b = FLOOR.spec_bytes();
        assert(a.take(10)[1] == 111 && b.take(10)[1] == 111);
        if path::child(a, raw) { assert(raw.take(27)[1] == raw[1]); }
        if path::child(b, raw) { assert(raw.take(28)[1] == raw[1]); }
    }
    let family = permanent::mutation(key).unwrap().unwrap();
    let space = family.space();
    let close = family.requires_close();
    assert(family == kind && space is Unit && close);
}

// Every eligible family can recover its exact name from its own subtree.
// Rejected names are exactly those inventory cannot admit.
fn family_round_trip(object: &ObjectKey, directory: &ObjectKey)
    requires object.raw().len() + 28 <= isize::MAX,
        object.raw() == directory.raw() || path::child(directory.raw(), object.raw()),
{
    let selected = permanent::gated(object);
    let root = admission();
    let row = entry(&root, object);
    let _ = object.as_str();
    proof {
        assert(row.raw().take(27) =~= root.raw());
        assert(row.raw()[27] == 47);
        assert(row.raw().skip(28) =~= object.raw());
    }
    let recovered = permanent::project(&row, &root, directory);
    assert((selected == Some(true)) == (recovered matches Ok(Some(_))));
    assert((selected == Some(false)) == (recovered == Ok(None)));
    assert(selected.is_none() == recovered.is_err());
    assert(recovered matches Ok(Some(k)) ==> k.raw() == object.raw());
    assert(recovered matches Err(k) ==> k.raw() == object.raw());
}

// Even equal relative names in the two families denote distinct records.
fn separation(object: &ObjectKey, witness: &ObjectKey)
    requires object.raw().len() + 28 <= isize::MAX, witness.raw().len() + 29 <= isize::MAX,
{
    proof { directories(); }
    let first = admission();
    let second = ObjectKey::validated(FLOOR.to_owned()).ok().unwrap();
    let a = entry(&first, object);
    let b = entry(&second, witness);
    assert(a.raw()[11] != b.raw()[11]);
    assert(a.raw() != b.raw());
}
}
