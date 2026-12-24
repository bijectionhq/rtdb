//! The stored form of the birth record of a database, behind its format.

#![allow(unexpected_cfgs)]

use rtdb_value::codec::CanonicalCodec;

/// The founder of the fork family, and whether the database roots that family in this storage domain.
#[derive(CanonicalCodec)]
pub enum FamilyBirth {
    #[codec(tag = 0)]
    Member([u8; 16]),
    #[codec(tag = 1)]
    Root([u8; 16]),
}
