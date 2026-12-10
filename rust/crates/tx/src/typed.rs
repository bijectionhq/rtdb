//! Typed tables (`dev/doc/typed-tables.adoc`): declared columns over the system columns `_id`, `_place`, `_units` and
//! native valid time, with the predicates, queries and stored form the typed data verbs share.

pub mod cells;
pub mod derive;
pub mod filter;
pub mod index;
pub mod model;
pub mod query;
pub mod ranked_sections;
pub mod router_places;
pub mod routers;
pub mod router_maintenance;
pub mod text;
pub mod total;
pub mod witness;
