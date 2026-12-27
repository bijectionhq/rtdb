//! Compare the complete retry slot before publication and after recovery.
//! The caller opens the ledger word and supplies the selected namespace.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Both key words include the lifetime class and the whole supplied
/// payload. An absent namespace is distinct from every named namespace.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (key@ == recorded@ && namespace == owner),
))]
pub fn same_slot(
    key: &[u8], namespace: Option<[u8; 32]>, recorded: &[u8], owner: Option<[u8; 32]>,
) -> bool {
    let same = key == recorded;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(key@ =~= recorded@); } }
    same && namespace == owner
}

#[test]
fn an_unscoped_slot_is_distinct_from_an_all_zero_namespace() {
    let mut key = [1u8; 17];
    key[0] = 0;
    let mut other = key;
    other[16] = 2;
    let named = Some([0; 32]);
    assert!(same_slot(&key, None, &key, None));
    assert!(same_slot(&key, named, &key, named));
    assert!(!same_slot(&key, None, &key, named));
    assert!(!same_slot(&key, named, &key, None));
    assert!(!same_slot(&key, named, &other, named));
}
