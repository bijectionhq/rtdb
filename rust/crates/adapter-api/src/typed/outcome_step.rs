//! Which identities an armed deadline of an applied reply may state.
//!
//! `verification/verus/w23_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// An identity names an event if one of its bytes is not zero.
pub open spec fn named(id: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < id.len() && #[trigger] id[i] != 0
}
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum EventError {
    Generation,
    Width,
    Nil,
}

/// Check the repeated bytes before the width and the nil sentinel, in refusal order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(EventError::Generation) <==> generation@ != event@,
        out == Err(EventError::Width) <==> (generation@ == event@ && event@.len() != 16),
        out == Err(EventError::Nil) <==> (generation@ == event@ && event@.len() == 16 && !named(event@)),
        out is Ok <==> (generation@ == event@ && event@.len() == 16 && named(event@)),
        out matches Ok(id) ==> id@ == event@,
))]
pub(super) fn read_event(generation: &[u8], event: &[u8]) -> Result<[u8; 16], EventError> {
    if !repeats_event(generation, event) { return Err(EventError::Generation); }
    if event.len() != 16 { return Err(EventError::Width); }
    if !names_event(event) { return Err(EventError::Nil); }
    let mut id = [0u8; 16];
    id.copy_from_slice(event);
    Ok(id)
}

/// Whether the edit generation repeats the event id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> generation@ =~= event@))]
pub(super) fn repeats_event(generation: &[u8], event: &[u8]) -> bool {
    if generation.len() != event.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= generation@.len(), generation@.len() == event@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] generation@[i] == event@[i],
        decreases generation@.len() - at,
    ))]
    while at < generation.len() {
        if generation[at] != event[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(generation@[at as int] != event@[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

/// Whether an event id is not the nil one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> named(id@)))]
pub(super) fn names_event(id: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= id@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] id@[i] == 0,
        decreases id@.len() - at,
    ))]
    while at < id.len() {
        if id[at] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(id@[at as int] != 0); }
            return true;
        }
        at += 1;
    }
    false
}
