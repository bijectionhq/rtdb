#[path = "../../../rust/crates/trust/src/receipt_namespace/f2/preimage.rs"]
mod production;

use production::{big_endian, preimage};
use vstd::prelude::*;

verus! {
    proof fn epoch_bytes_are_injective(left: u64, right: u64)
        requires big_endian(left) == big_endian(right),
        ensures left == right,
    {
        assert(left == right) by (bit_vector)
            requires
                (left >> 56u64) as u8 == (right >> 56u64) as u8,
                (left >> 48u64) as u8 == (right >> 48u64) as u8,
                (left >> 40u64) as u8 == (right >> 40u64) as u8,
                (left >> 32u64) as u8 == (right >> 32u64) as u8,
                (left >> 24u64) as u8 == (right >> 24u64) as u8,
                (left >> 16u64) as u8 == (right >> 16u64) as u8,
                (left >> 8u64) as u8 == (right >> 8u64) as u8,
                left as u8 == right as u8;
    }

    proof fn equal_candidate_bytes_have_equal_coordinates(
        epoch: u64, realm: Seq<u8>, source: Seq<u8>, actor: Seq<u8>, database: Seq<u8>, raw: Seq<u8>, birth: Seq<u8>,
        other_epoch: u64, other_realm: Seq<u8>, other_source: Seq<u8>, other_actor: Seq<u8>, other_db: Seq<u8>,
        other_raw: Seq<u8>, other_birth: Seq<u8>,
    )
        requires
            realm.len() == 32, source.len() == 32, actor.len() == 32, database.len() == 16, raw.len() == 32,
            other_realm.len() == 32, other_source.len() == 32, other_actor.len() == 32,
            other_db.len() == 16, other_raw.len() == 32,
            preimage(epoch, realm, source, actor, database, raw, birth)
                == preimage(other_epoch, other_realm, other_source, other_actor, other_db, other_raw, other_birth),
        ensures
            epoch == other_epoch, realm == other_realm, source == other_source, actor == other_actor,
            database == other_db, raw == other_raw, birth == other_birth,
    {
        let left = preimage(epoch, realm, source, actor, database, raw, birth);
        let right = preimage(other_epoch, other_realm, other_source, other_actor, other_db, other_raw, other_birth);
        assert(left.subrange(21, 29) =~= big_endian(epoch));
        assert(right.subrange(21, 29) =~= big_endian(other_epoch));
        assert(left.subrange(29, 61) =~= realm);
        assert(right.subrange(29, 61) =~= other_realm);
        assert(left.subrange(61, 93) =~= source);
        assert(right.subrange(61, 93) =~= other_source);
        assert(left.subrange(93, 125) =~= actor);
        assert(right.subrange(93, 125) =~= other_actor);
        assert(left.subrange(125, 141) =~= database);
        assert(right.subrange(125, 141) =~= other_db);
        assert(left.subrange(141, 173) =~= raw);
        assert(right.subrange(141, 173) =~= other_raw);
        assert(left.skip(173) =~= birth);
        assert(right.skip(173) =~= other_birth);
        epoch_bytes_are_injective(epoch, other_epoch);
    }
}

fn main() {}
