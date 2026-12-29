#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/keys/src/key_state.rs"]
mod production;
#[path = "../../../rust/crates/dr-recovery/src/family_head/recovery/settlement.rs"]
mod settlement;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/seal/src/chunk_nonce.rs"]
mod chunk_nonce;

use production::{CreateKey, DestroyKey, KeyState};
use vstd::prelude::*;

verus! {

fn destroyed_generation_cannot_be_provisioned_again() {
    let decision = production::create(KeyState::Destroyed);
    assert(decision == CreateKey::RefuseDestroyed);
}

fn destruction_before_key_creation_still_tombstones_the_slot() {
    let decision = production::destroy(KeyState::Absent);
    assert(decision == DestroyKey::WriteTombstone);
}

fn an_unread_recovery_slot_is_never_destroyed(serving: KeyState) {
    let generation = production::regional(serving, None);
    assert(generation != production::RegionalKey::Destroyed);
}

/// A create that found the recovery region's tombstone never answers that both regions hold the generation.
fn a_tombstone_never_mirrors_a_generation(same: bool) {
    let decision = production::mirror(KeyState::Destroyed, same);
    assert(decision == production::MirrorKey::RefuseDestroyed);
}

fn creation_projection_matches_production(state: KeyState) {
    let decision = production::create(state);
    let observed = match decision {
        CreateKey::Provision => 0u8,
        CreateKey::AlreadyLive => 1u8,
        CreateKey::RefuseDestroyed => 2u8,
    };
    assert(observed as nat == production::creation_tag(production::state_tag(state)));
}

fn destruction_projection_matches_production(state: KeyState) {
    let decision = production::destroy(state);
    let observed = match decision {
        DestroyKey::WriteTombstone => 0u8,
        DestroyKey::AlreadyDestroyed => 1u8,
    };
    assert(observed as nat == production::destruction_tag(production::state_tag(state)));
}

/// Two chunks under one key share no nonce.
proof fn distinct_ordinals_have_distinct_nonces(one: u64, other: u64)
    requires one != other,
    ensures chunk_nonce::nonce(one) != chunk_nonce::nonce(other),
{
    if chunk_nonce::nonce(one) == chunk_nonce::nonce(other) {
        assert(chunk_nonce::nonce(one).skip(4) =~= big_endian::bytes(one));
        assert(chunk_nonce::nonce(other).skip(4) =~= big_endian::bytes(other));
        big_endian::value_bytes(one);
        big_endian::value_bytes(other);
        assert(false);
    }
}

/// The sealing loop's draws, taken from any point of a frame.
fn a_frame_draws_no_nonce_twice(nonces: &mut chunk_nonce::ChunkNonces) {
    let ghost first = nonces.drawn();
    let one = nonces.draw();
    let other = nonces.draw();
    if let (Some(one), Some(other)) = (one, other) {
        proof { distinct_ordinals_have_distinct_nonces(first, (first + 1) as u64); }
        assert(one@ != other@);
    }
}

/// The bound admits a frame: its first two chunks get their nonces.
fn a_new_frame_draws_its_first_nonces() {
    let mut nonces = chunk_nonce::ChunkNonces::new();
    let one = nonces.draw();
    let other = nonces.draw();
    assert(one is Some && other is Some);
}

}
