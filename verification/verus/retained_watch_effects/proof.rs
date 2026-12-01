#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/db/src/replay/effect_prefix.rs"]
mod effect_prefix;
#[path = "../../../rust/crates/index/src/branches/store/effect_key.rs"]
mod effect_key;

use effect_key::{StoreEffectScope, select};
use effect_prefix::aligned;
use vstd::prelude::*;

#[verus_spec]
fn checkpoint_keeps_every_group_at_the_first_retained_position() {
    let positions: &[u64] = &[8u64, 10, 10, 12, u64::MAX];
    let read = #[verus_spec(out => ensures out == *position)] |position: &u64| -> u64 { *position };
    proof_decl! { let ghost view = positions@; }
    proof! {
        assert(view =~= seq![8u64, 10, 10, 12, u64::MAX]);
        assert(aligned(view, view, read));
    };
    proof_with! { Ghost(view) }
    let first = effect_prefix::evicted_prefix(positions, 10, read);
    proof! { assert(first == 1); };
    proof_with! { Ghost(view) }
    let last = effect_prefix::evicted_prefix(positions, u64::MAX, read);
    proof! { assert(last == 4); };
}

verus! {

fn exact_root_projection_keeps_the_binary_id_and_excludes_other_routes() {
    proof {
        reveal_strlit("main");
        reveal_strlit("branch");
        reveal_strlit("store");
        reveal_strlit("entries");
        reveal_strlit("other");
    }
    let key: &[u8] = &[0u8, 255, 0];
    let root_write = select(StoreEffectScope::Write("main"), "main", "store", "entries", Some(key));
    let root_erase = select(StoreEffectScope::Erase(Some("main")), "main", "store", "entries", Some(key));
    let global_erase = select(StoreEffectScope::Erase(None), "main", "store", "entries", Some(key));
    let branch_write = select(StoreEffectScope::Write("branch"), "main", "store", "entries", Some(key));
    let branch_erase = select(StoreEffectScope::Erase(Some("branch")), "main", "store", "entries", Some(key));
    let other_table = select(StoreEffectScope::Erase(None), "main", "store", "other", Some(key));
    let nonbinary = select(StoreEffectScope::Write("main"), "main", "store", "entries", None);
    assert(root_write == Some(key) && root_erase == root_write && global_erase == root_write);
    assert(branch_write.is_none() && branch_erase.is_none() && other_table.is_none() && nonbinary.is_none());
}

}
