#[path = "../../../rust/crates/keys/src/storage/crypt/aad.rs"]
mod production;

use production::{associated_prefix, big_endian, service_associated_prefix};
use vstd::prelude::*;

verus! {

pub open spec fn context_suffix(domain: u8, suffix: Seq<u8>) -> Seq<u8> {
    seq![domain] + suffix
}

spec fn bound(database: Seq<u8>, generation: u64, domain: u8, suffix: Seq<u8>) -> Seq<u8> {
    associated_prefix(database, generation) + context_suffix(domain, suffix)
}

proof fn word_bytes_injective(left: u64, right: u64)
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

proof fn identical_bindings_have_identical_coordinates(
    database: Seq<u8>, generation: u64, domain: u8, suffix: Seq<u8>,
    other_db: Seq<u8>, other_generation: u64, other_domain: u8, other_suffix: Seq<u8>,
)
    requires
        database.len() == 16, other_db.len() == 16,
        bound(database, generation, domain, suffix) == bound(other_db, other_generation, other_domain, other_suffix),
    ensures database == other_db, generation == other_generation, domain == other_domain, suffix == other_suffix,
{
    let left = bound(database, generation, domain, suffix);
    let right = bound(other_db, other_generation, other_domain, other_suffix);
    assert(left.subrange(6, 22) =~= database);
    assert(right.subrange(6, 22) =~= other_db);
    assert(left.subrange(22, 30) =~= big_endian(generation));
    assert(right.subrange(22, 30) =~= big_endian(other_generation));
    assert(left[30] == domain && right[30] == other_domain);
    assert(left.skip(31) =~= suffix);
    assert(right.skip(31) =~= other_suffix);
    word_bytes_injective(generation, other_generation);
}

proof fn identical_service_prefixes_have_identical_domains_and_generations(
    domain: Seq<u8>, generation: u64, other_domain: Seq<u8>, other_generation: u64,
)
    requires
        domain.len() == 32, other_domain.len() == 32,
        service_associated_prefix(domain, generation)
            == service_associated_prefix(other_domain, other_generation),
    ensures domain == other_domain, generation == other_generation,
{
    let left = service_associated_prefix(domain, generation);
    let right = service_associated_prefix(other_domain, other_generation);
    assert(left.subrange(6, 38) =~= domain);
    assert(right.subrange(6, 38) =~= other_domain);
    assert(left.subrange(38, 46) =~= big_endian(generation));
    assert(right.subrange(38, 46) =~= big_endian(other_generation));
    word_bytes_injective(generation, other_generation);
}

fn source_aad_authenticates_the_position(database: &[u8; 16], generation: u64, position: u64) {
    let mut bytes = production::prefix(database, generation);
    production::bind_position(&mut bytes, 7, position);
    assert(bytes@ =~= bound(database@, generation, 7, big_endian(position)));
}

fn kafka_aad_authenticates_term_and_sequence(database: &[u8; 16], generation: u64, term: u64, sequence: u64) {
    let mut bytes = production::prefix(database, generation);
    production::bind_coordinate(&mut bytes, 8, term, sequence);
    assert(bytes@ =~= bound(database@, generation, 8, big_endian(term) + big_endian(sequence)));
}

fn crash_aad_authenticates_the_complete_object_digest(database: &[u8; 16], generation: u64, digest: &[u8; 32]) {
    let mut bytes = production::prefix(database, generation);
    production::bind_identity(&mut bytes, 9, digest);
    assert(bytes@ =~= bound(database@, generation, 9, digest@));
}

}
