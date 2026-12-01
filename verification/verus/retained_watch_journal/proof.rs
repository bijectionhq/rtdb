#[path = "../../../rust/crates/crypt/src/aad.rs"]
mod aad;
#[path = "../../../rust/crates/db/src/commissioning/entry.rs"]
mod entry;
#[path = "../../../rust/crates/db/src/journal/record_frame.rs"]
mod record_frame;

use aad::{big_endian, journal_binding};
use vstd::prelude::*;

verus! {

proof fn words_with_identical_bytes_are_equal(a: u64, b: u64)
    requires big_endian(a) == big_endian(b),
    ensures a == b,
{
    assert(a == b) by (bit_vector)
        requires
            (a >> 56u64) as u8 == (b >> 56u64) as u8,
            (a >> 48u64) as u8 == (b >> 48u64) as u8,
            (a >> 40u64) as u8 == (b >> 40u64) as u8,
            (a >> 32u64) as u8 == (b >> 32u64) as u8,
            (a >> 24u64) as u8 == (b >> 24u64) as u8,
            (a >> 16u64) as u8 == (b >> 16u64) as u8,
            (a >> 8u64) as u8 == (b >> 8u64) as u8,
            a as u8 == b as u8;
}

proof fn identical_journal_bindings_name_the_same_coordinate(
    db: Seq<u8>, generation: u64, lsn: u64,
    other_db: Seq<u8>, other_generation: u64, other_lsn: u64,
)
    requires
        db.len() == 16, other_db.len() == 16,
        journal_binding(db, generation, lsn) == journal_binding(other_db, other_generation, other_lsn),
    ensures db == other_db, generation == other_generation, lsn == other_lsn,
{
    let left = journal_binding(db, generation, lsn);
    let right = journal_binding(other_db, other_generation, other_lsn);
    assert(left.subrange(6, 22) =~= db);
    assert(right.subrange(6, 22) =~= other_db);
    assert(left.subrange(22, 30) =~= big_endian(generation));
    assert(right.subrange(22, 30) =~= big_endian(other_generation));
    assert(left.subrange(31, 39) =~= big_endian(lsn));
    assert(right.subrange(31, 39) =~= big_endian(other_lsn));
    words_with_identical_bytes_are_equal(generation, other_generation);
    words_with_identical_bytes_are_equal(lsn, other_lsn);
}

fn production_journal_aad_contains_the_complete_coordinate(database: &[u8; 16], generation: u64, lsn: u64) {
    let mut bytes = aad::prefix(database, generation);
    aad::bind_journal(&mut bytes, lsn);
    assert(bytes@ =~= journal_binding(database@, generation, lsn));
}

fn a_commissioned_entry_forwards_the_entire_record_at_the_exact_scope() {
    let scope = [17u8; 32];
    let another = [99u8; 32];
    let payload: &[u8] = &[33u8, 44, 55];
    let mut plaintext = vec![2u8, 0, 0, 0, 0, 0, 0, 0, 8];
    plaintext.extend_from_slice(&scope);
    plaintext.extend_from_slice(payload);
    proof {
        let frame = plaintext@;
        assert(frame =~= seq![2u8, 0, 0, 0, 0, 0, 0, 0, 8] + scope@ + payload@);
        assert(frame.subrange(9, 41) =~= scope@);
        assert(scope@[0] == 17 && another@[0] == 99);
        assert(frame.subrange(9, 41) != another@);
        assert(frame.skip(41) =~= payload@);
        assert(
            (0u64 << 56u64) | (0u64 << 48u64) | (0u64 << 40u64) | (0u64 << 32u64)
                | (0u64 << 24u64) | (0u64 << 16u64) | (0u64 << 8u64) | 8u64 == 8
        ) by (bit_vector);
        assert(entry::encoded_epoch(frame) == 8);
    }
    let decrypted = entry::split(Some(scope), &plaintext);
    let foreign = entry::split(Some(another), &plaintext);
    assert(foreign matches Err(entry::EntryError::Scope));
    assert(decrypted matches Ok((epoch, record)) && epoch == 8 && record@ == payload@);
    if let Ok((_, record)) = decrypted {
        let frame = record_frame::split(record);
        assert(frame matches record_frame::Frame::Plain(bytes) && bytes@ == payload@);
    }
}

}
