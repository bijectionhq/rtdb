//! What a database's birth signs besides its lineage: the statement of its creator and the salted digest of its audience.
//! `rtdb-history` puts them into the signed birth, and a certified recovery image carries them to another region.

#![allow(unexpected_cfgs)]

mod audience;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod statement;
mod statement_text;

pub use audience::Audience;
pub use statement::{AdmittedDigest, AdmittedTerms, AudienceDigest, AudienceSalt, AudienceSeed, BirthStatement, BirthTerms};
