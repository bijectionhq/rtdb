#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/gc/src/catalog_candidates.rs"]
mod catalog_candidates;
#[path = "../../../rust/crates/fold-persisted/src/catalog/pages/walk.rs"]
mod tasks;
#[path = "../../../rust/crates/catalog/src/page_names/readback.rs"]
pub(crate) mod readback;
#[path = "../../../rust/crates/scalar/src/ordered_hex/fixed.rs"]
pub mod fixed;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
#[path = "../../../rust/crates/scalar/src/comparison.rs"]
pub mod comparison;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
pub mod ordered_hex { pub use crate::fixed; }
#[path = "../../../rust/crates/catalog/src/page_names/address.rs"]
mod address;
#[path = "../../../rust/crates/storage-encoding/src/object/path.rs"]
pub mod key_path;
pub mod object { pub use crate::key_path as path; }
#[path = "../../../rust/crates/blob/src/key/path.rs"]
mod path;
pub use path::ObjectKey;
#[path = "../../../rust/crates/blob/src/key/space.rs"]
mod space;
pub use space::FamilySpace;
#[path = "../../../rust/crates/blob/src/object/listing.rs"]
mod listing;
#[path = "../../../rust/crates/blob/src/object/gathering.rs"]
mod pages;
mod gathering;
#[path = "../../../rust/crates/unit-store/src/unit_name/family.rs"]
mod family;
mod unit_name { pub(crate) use crate::family::KeyFamily; }
mod routing;
extern crate self as rtdb_blob;
pub mod key { pub use crate::path::ObjectKey; }
#[path = "../../../rust/crates/unit-store/src/retirement/permanent.rs"]
mod permanent;
mod register;
mod pagination;
mod mounted;
mod names;
mod owned;
mod retry;
mod schedule;
mod visits;

use std::collections::BTreeSet;
use catalog_candidates::member;
use comparison::same;
use vstd::{laws_cmp::obeys_cmp, prelude::*, std_specs::btree::btree_set_inv};
verus! {
// The page source can contain any number of roots and repeated keys.
// An unreadable page prevents every key from reaching the probe stage.
spec fn untouched<K: Ord, E>(rows: Seq<Result<K, E>>, q: K) -> bool {
    forall|i: int| 0 <= i < rows.len() ==> (#[trigger] rows[i] matches Ok(k) && !same(q, k))
}

proof fn one_more<K: Ord, E>(rows: Seq<Result<K, E>>, i: int, q: K)
    requires 0 <= i < rows.len(),
    ensures
        untouched(rows.take(i + 1), q) ==
            (untouched(rows.take(i), q) && (rows[i] matches Ok(k) && !same(q, k))),
{
    assert(rows.take(i + 1)[i] == rows[i]);
    assert forall|j: int| 0 <= j < i implies #[trigger] rows.take(i + 1)[j] == rows.take(i)[j] by {}
}

fn walk<K: Ord, E>(listed: Vec<K>, accounted: &BTreeSet<K>, pages: &[Result<K, E>])
    -> (out: BTreeSet<K>)
    requires obeys_cmp::<K>(), btree_set_inv(accounted),
    ensures
        btree_set_inv(&out), out@.len() <= listed@.len(),
        forall|q: K| #[trigger] member(out@, q) == (member(listed@.to_set(), q) &&
            !member(accounted@, q) && untouched(pages@, q)),
{
    let mut keys = catalog_candidates::unaccounted(listed, accounted);
    let mut more = !keys.is_empty();
    let mut i: usize = 0;
    while i < pages.len() && more
        invariant
            obeys_cmp::<K>(), i <= pages.len(), !more ==> keys@.is_empty(),
            btree_set_inv(&keys), keys@.len() <= listed@.len(),
            forall|q: K| #[trigger] member(keys@, q) == (member(listed@.to_set(), q) &&
                !member(accounted@, q) && untouched(pages@.take(i as int), q)),
        decreases pages.len() - i,
    {
        let ghost before = keys;
        more = match catalog_candidates::protect(&mut keys, pages[i].as_ref()) {
            Ok(rest) => rest,
            Err(_) => false,
        };
        assert forall|q: K| #[trigger] member(keys@, q) == (member(listed@.to_set(), q) &&
            !member(accounted@, q) && untouched(pages@.take(i + 1), q)) by {
            one_more(pages@, i as int, q);
            assert(member(before@, q) == (member(listed@.to_set(), q) &&
                !member(accounted@, q) && untouched(pages@.take(i as int), q)));
        }
        i += 1;
    }
    assert forall|q: K| #[trigger] member(keys@, q) == (member(listed@.to_set(), q) &&
        !member(accounted@, q) && untouched(pages@, q)) by {
        if i < pages.len() {
            assert(!member(keys@, q));
            if untouched(pages@, q) {
                assert forall|j: int| 0 <= j < i implies (#[trigger] pages@.take(i as int)[j] matches Ok(k) &&
                    !same(q, k)) by { assert(pages@[j] == pages@.take(i as int)[j]); }
            }
        } else {
            assert(pages@.take(i as int) =~= pages@);
        }
    }
    keys
}

fn main() {}
}
