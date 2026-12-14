#![recursion_limit = "256"]

//! SQL access claims and readers over captured signed bitemporal index sections.

mod errors;

pub mod ordered;
pub mod search;
pub mod spatial;
pub mod vector;
