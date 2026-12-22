//! A permanent directory is selected by the register owner at both ends.
//! Every qualified key is protected and reaches the durable register space.
use crate::{
    path::{self, ObjectKey}, permanent::{self, ADMISSION, FLOOR}, routing::{self, collection},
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
    ensures out.raw() == root.raw().push(47u8) + page.raw(),
{
    let key = root.joined(page).unwrap();
    proof {
        directories();
        let n = root.raw().len() as int;
        assert(key.raw().take(n) =~= root.raw());
        assert(key.raw()[n] == 47);
        assert(key.raw().take(11) =~= collection().push(47u8));
    }
    let kind = routing::route(key.as_str().as_bytes()).unwrap();
    assert(kind is CollectionOfNames);
    let guarded = permanent::protected(&key);
    assert(guarded);
    key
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
