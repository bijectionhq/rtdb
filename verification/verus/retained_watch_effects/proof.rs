#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/fold-persisted/src/meta/store_rows/effect_key.rs"]
mod effect_key;

use effect_key::select;
use vstd::prelude::*;

verus! {

fn exact_store_projection_preserves_the_binary_id_and_relation() {
    proof {
        reveal_strlit("store");
        reveal_strlit("entries");
        reveal_strlit("other");
    }
    let key: &[u8] = &[0u8, 255, 0];
    let matching = select("store", "entries", Some(key));
    let other_schema = select("other", "entries", Some(key));
    let other_relation = select("store", "other", Some(key));
    let nonbinary = select("store", "entries", None);
    assert(matching == Some(key));
    assert(other_schema.is_none() && other_relation.is_none() && nonbinary.is_none());
}

}
