// RING-END-1..5: a keyring is destroyed only when nothing that it opens is needed.
//
// The places are those of one process (`rtdb_blob::ReadSince`). `listed` is the moment at which the list of claims was true of
// the uploader, and `sampled` the moment of the revision that the inventory read.
use crate::{ring_end::*, ReadSince};
use vstd::prelude::*;

/// RING-END-1. A keyring that ends has no other claim and no name whose object is stored or unread.
fn an_ended_keyring_has_no_reason_left(claims: RingClaims, inventory: ReadSince, names: &[NameEvidence], at: Ghost<int>) {
    if let Ok(_ended) = RingEnded::decide(claims, inventory, names) {
        proof! {
            assert(!claims.others_stand());
            assert(0 <= at@ < names@.len() ==> needs_no_key(names@[at@]));
            assert(0 <= at@ < names@.len() ==> !(names@[at@] is Stored) && !(names@[at@] is Unread));
        }
    }
}

/// RING-END-2. An upload that had given its claim up when the claims were listed was named before the inventory was read. So it
/// is one of the names that were judged.
#[verus_spec(requires
    named@ <= released@, released@ <= listed@, listed@ <= claims.answered_at(), inventory.place() <= sampled@,
)]
fn an_upload_without_a_claim_is_among_the_names(
    claims: RingClaims, inventory: ReadSince, names: &[NameEvidence],
    named: Ghost<int>, released: Ghost<int>, listed: Ghost<int>, sampled: Ghost<int>,
) {
    if let Ok(_ended) = RingEnded::decide(claims, inventory, names) {
        proof! { assert(named@ < sampled@); }
    }
}

/// RING-END-3. A keyring that stays says why, and the reason is true of what was read.
fn a_kept_keyring_names_what_it_waits_for(claims: RingClaims, inventory: ReadSince, names: &[NameEvidence]) {
    if let Err(kept) = RingEnded::decide(claims, inventory, names) {
        proof! {
            assert(is_reason(kept, claims, inventory, names@));
            assert(kept is Claimed ==> claims.others_stand());
            assert(!ring_ended(claims, inventory, names@));
        }
    }
}

/// RING-END-4. The keyring stays for an object that the store lost, while it opens the object and somebody needs it or nobody
/// could say.
#[verus_spec(requires at < names@.len(), !(needed is Absent))]
fn a_lost_object_that_is_needed_keeps_the_keyring(
    claims: RingClaims, inventory: ReadSince, names: &[NameEvidence], at: usize, needed: Look, closed: bool,
) {
    let evidence = NameEvidence::judge(Look::Absent, true, needed, closed);
    proof! { assert(!needs_no_key(evidence)); }
    if let Ok(_ended) = RingEnded::decide(claims, inventory, names) {
        proof! {
            assert(needs_no_key(names@[at as int]));
            assert(names@[at as int] != evidence);
        }
    }
}

/// RING-END-5. The keyring stays while it opens an object whose name takes an upload. The revision does not show such an upload.
#[verus_spec(requires at < names@.len())]
fn a_name_that_takes_an_upload_keeps_the_keyring(
    claims: RingClaims, inventory: ReadSince, names: &[NameEvidence], at: usize, stored: Look, needed: Look,
) {
    let evidence = NameEvidence::judge(stored, true, needed, false);
    proof! { assert(!needs_no_key(evidence)); }
    if let Ok(_ended) = RingEnded::decide(claims, inventory, names) {
        proof! {
            assert(needs_no_key(names@[at as int]));
            assert(names@[at as int] != evidence);
        }
    }
}
