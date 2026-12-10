//! Passive typed tables, signed indexes and query execution.

#![forbid(unsafe_code)]

pub mod derive;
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
