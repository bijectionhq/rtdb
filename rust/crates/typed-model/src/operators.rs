//! Passive plans and operators over admitted declarations, rows and answers.
//! The caller supplies every read, cut and byte allowance.

pub mod algebra;
pub mod maintained;
pub mod optimizer;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod planning;
pub mod query;
pub mod seek;
