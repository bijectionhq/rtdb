//! Passive typed tables, signed indexes and query execution.

#![forbid(unsafe_code)]

pub mod derive;
pub mod duty;
pub mod errors;
pub mod filter;
pub mod index;
pub mod model;
pub mod query;
pub mod ranked_sections;
pub mod seek;
pub mod text;
pub mod total;
pub mod witness;
pub mod read;
pub mod erase;
pub mod judge;
pub mod submit;
pub mod interest;
pub mod memory;
pub mod reservation;

pub use model::RouterScheme;
pub mod purge;
pub mod changes;
