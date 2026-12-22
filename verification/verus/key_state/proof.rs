#[path = "../../../rust/crates/keys/src/key_state.rs"]
mod production;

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

}
