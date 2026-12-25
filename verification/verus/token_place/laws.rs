//! A read token belongs to one database, one key generation and one purpose.
//!
//! The digest of a purpose's name stands for the name: that two purposes have two digests is a premise of SHA-256. That
//! only the cell's key makes a record is a premise of the cipher; its place is authenticated once more by the seal (area
//! `sealed_place`).

use vstd::prelude::*;

use crate::{big_endian, token_place::token};

verus! {

/// The same bytes are never the tokens of two databases, generations or purposes.
pub proof fn a_token_has_one_place(
    database: Seq<u8>, generation: u64, purpose: Seq<u8>, record: Seq<u8>,
    other_database: Seq<u8>, other_generation: u64, other_purpose: Seq<u8>, other_record: Seq<u8>,
)
    requires
        database.len() == 16, other_database.len() == 16,
        purpose.len() == 32, other_purpose.len() == 32,
        token(database, generation, purpose, record)
            == token(other_database, other_generation, other_purpose, other_record),
    ensures
        database == other_database, generation == other_generation,
        purpose == other_purpose, record == other_record,
{
    let rest = purpose + record;
    let others = other_purpose + other_record;
    big_endian::heads(database, other_database, big_endian::bytes(generation) + rest,
        big_endian::bytes(other_generation) + others);
    big_endian::ends(generation, other_generation, rest, others);
    big_endian::heads(purpose, other_purpose, record, other_record);
}

} // verus!
