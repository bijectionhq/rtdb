//! Who writes a table, by what its name says.
//!
//! `verification/verus/w40_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The engine writes its own schemas alone, but for the typed storage of `rtdb`. A retired schema has no other writer.
pub(super) open spec fn engine_only(engine: bool, own: bool, typed_storage: bool, retired: bool) -> bool {
    retired || (engine && !(own && typed_storage))
}

pub(super) open spec fn typed(own: bool, application: bool) -> bool { own || application }

pub(super) open spec fn untyped_allowed(engine_only: bool, typed_schema: bool) -> bool {
    !(engine_only || typed_schema)
}

}

/// Whether only the engine writes a table. `own` says that it lies in the schema of the typed engine, and `typed_storage` that
/// its name is one of typed storage there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> engine_only(engine, own, typed_storage, retired)))]
pub(super) fn is_engine_only(engine: bool, own: bool, typed_storage: bool, retired: bool) -> bool {
    (engine && !(own && typed_storage)) || retired
}

/// Whether a schema holds typed tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> typed(own, application)))]
pub(super) fn is_typed(own: bool, application: bool) -> bool {
    own || application
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == untyped_allowed(engine_only, typed_schema)))]
pub(super) fn admits_untyped(engine_only: bool, typed_schema: bool) -> bool {
    !engine_only && !typed_schema
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if schema + 1 + name <= capacity { Some((schema + 1 + name) as usize) } else { None }),
))]
pub(crate) fn inline_length(schema: usize, name: usize, capacity: usize) -> Option<usize> {
    if schema < capacity && name < capacity - schema {
        Some(schema + 1 + name)
    } else {
        None
    }
}
