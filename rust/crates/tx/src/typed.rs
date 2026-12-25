//! Typed tables (`dev/doc/typed-tables.adoc`): declared columns over the system columns `_id`, `_place`, `_units` and
//! native valid time, with the predicates, queries and stored form the typed data verbs share.

pub mod cells;
pub mod derive;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod derive_step;
pub mod hold_places;
pub mod placer;
pub mod routers;
pub mod router_maintenance;
