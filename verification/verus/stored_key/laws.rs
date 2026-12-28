//! The bytes of a live key and the tombstone are never the same.

use crate::stored_key::{StoredKey, live, live_tag, read, tombstone_bytes};
use rtdb_storage_encoding::format_tag::terminated;
use vstd::prelude::*;

verus! {

/// Two tags that end in their only NUL byte. `stored_key.rs` checks this of the shipped ones where it declares them.
spec fn told_apart() -> bool {
    terminated(live_tag()) && terminated(tombstone_bytes()) && live_tag() != tombstone_bytes()
}

proof fn no_live_key_is_the_tombstone(wrapped: Seq<u8>)
    requires told_apart(),
    ensures live_tag() + wrapped != tombstone_bytes(),
{
    let stored = live_tag() + wrapped;
    let at = live_tag().len() - 1;
    if stored == tombstone_bytes() {
        assert(stored[at] == live_tag()[at]);
        assert(at == tombstone_bytes().len() - 1);
        assert(stored =~= live_tag());
    }
}

/// What a slot stores for a key reads as that very key.
fn a_stored_key_reads_as_itself(wrapped: &[u8])
    requires told_apart(),
{
    let bytes = live(wrapped);
    proof { no_live_key_is_the_tombstone(wrapped@); }
    match read(&bytes) {
        StoredKey::Live(back) => {
            assert(back@ =~= bytes@.skip(live_tag().len() as int));
            assert(back@ =~= wrapped@);
        }
        StoredKey::Tombstone => { assert(false); }
        StoredKey::Foreign => { assert(bytes@.take(live_tag().len() as int) =~= live_tag()); assert(false); }
    }
}

}
