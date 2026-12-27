//! Which addresses and places a change interest may name, and which tables it is on.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an address names a deadline of a typed row: a valid role, and a key within `most` bytes that is not empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!role || key == 0 || key > most || !typed)))]
pub(super) fn names_deadline(role: bool, key: usize, most: usize, typed: bool) -> bool {
    role && key > 0 && key <= most && typed
}

/// Whether a family prefix of `len` bytes can begin a place. The empty one begins every place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> len <= most))]
pub(super) fn begins_place(len: usize, most: usize) -> bool {
    len <= most
}

/// Whether an interest is on a table, which has the same name only in the same schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!same_schema || !same_name)))]
pub(super) fn is_on(same_schema: bool, same_name: bool) -> bool {
    same_schema && same_name
}

/// Whether a commit does nothing with interests: it edits and tells none, and the registry stands as it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!no_slots || new_registry)))]
pub(super) fn does_nothing(no_slots: bool, new_registry: bool) -> bool {
    no_slots && !new_registry
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn an_address_needs_a_role_and_a_bounded_key_of_a_typed_table() {
        assert!(names_deadline(true, 1, 4, true) && names_deadline(true, 4, 4, true));
        for refused in [(false, 1, true), (true, 0, true), (true, 5, true), (true, 1, false)] {
            assert!(!names_deadline(refused.0, refused.1, 4, refused.2), "{refused:?}");
        }
    }
}
