// What the stored identities of rows and places rely on (`rtdb_crypto::row_iid`, `rtdb_keys::lineage`).
use crate::keyed_message::*;
use vstd::prelude::*;

verus! {

/// Two rows of one lineage have two messages, whatever their names and keys hold.
pub proof fn two_rows_have_two_messages(
    domain: Seq<u8>, schema: Seq<u8>, table: Seq<u8>, tag: u8, payload: Seq<u8>,
    schema2: Seq<u8>, table2: Seq<u8>, tag2: u8, payload2: Seq<u8>,
)
    requires
        row_message(domain, schema, table, tag, payload) == row_message(domain, schema2, table2, tag2, payload2),
        schema.len() <= u64::MAX, table.len() <= u64::MAX, schema2.len() <= u64::MAX, table2.len() <= u64::MAX,
    ensures schema == schema2, table == table2, tag == tag2, payload == payload2,
{
    let rest = framed(table) + tagged(tag, payload);
    let rest2 = framed(table2) + tagged(tag2, payload2);
    behind_domain(domain, framed(schema) + rest, framed(schema2) + rest2);
    framed_apart(schema, rest, schema2, rest2);
    framed_apart(table, tagged(tag, payload), table2, tagged(tag2, payload2));
    tagged_apart(tag, payload, tag2, payload2);
}

/// So do two places.
pub proof fn two_places_have_two_messages(
    domain: Seq<u8>, group: Seq<u8>, tag: u8, payload: Seq<u8>, group2: Seq<u8>, tag2: u8, payload2: Seq<u8>,
)
    requires
        place_message(domain, group, tag, payload) == place_message(domain, group2, tag2, payload2),
        group.len() <= u64::MAX, group2.len() <= u64::MAX,
    ensures group == group2, tag == tag2, payload == payload2,
{
    behind_domain(domain, framed(group) + tagged(tag, payload), framed(group2) + tagged(tag2, payload2));
    framed_apart(group, tagged(tag, payload), group2, tagged(tag2, payload2));
    tagged_apart(tag, payload, tag2, payload2);
}

/// So do two key ranges: the end of one never reads as the start of another.
pub proof fn two_ranges_have_two_payloads(start: Seq<u8>, end: Seq<u8>, start2: Seq<u8>, end2: Seq<u8>)
    requires range_payload(start, end) == range_payload(start2, end2), start.len() <= u64::MAX, start2.len() <= u64::MAX,
    ensures start == start2, end == end2,
{
    framed_apart(start, end, start2, end2);
}

/// So do two values, of one column or of two.
pub proof fn two_values_have_two_messages(
    domain: Seq<u8>, schema: Seq<u8>, table: Seq<u8>, name: Seq<u8>, value: Seq<u8>,
    schema2: Seq<u8>, table2: Seq<u8>, name2: Seq<u8>, value2: Seq<u8>,
)
    requires
        value_message(domain, schema, table, name, value) == value_message(domain, schema2, table2, name2, value2),
        schema.len() <= u64::MAX, table.len() <= u64::MAX, name.len() <= u64::MAX, value.len() <= u64::MAX,
        schema2.len() <= u64::MAX, table2.len() <= u64::MAX, name2.len() <= u64::MAX, value2.len() <= u64::MAX,
    ensures schema == schema2, table == table2, name == name2, value == value2,
{
    let (last, last2) = (framed(name) + framed(value), framed(name2) + framed(value2));
    let (rest, rest2) = (framed(table) + last, framed(table2) + last2);
    behind_domain(domain, framed(schema) + rest, framed(schema2) + rest2);
    framed_apart(schema, rest, schema2, rest2);
    framed_apart(table, last, table2, last2);
    framed_apart(name, framed(value), name2, framed(value2));
    assert(framed(value) + Seq::<u8>::empty() =~= framed(value2) + Seq::<u8>::empty());
    framed_apart(value, Seq::empty(), value2, Seq::empty());
}

/// Rows of two tables share a digest only where the keyed digest itself collides.
/// The provider premise applies to every partition of a message into the eight row slices.
pub fn a_shared_row_digest_is_a_collision<F: Fn([&[u8]; 8]) -> [u8; 32] + Copy>(
    sign: F, domain: &[u8], schema: &[u8], table: &[u8], other: &[u8], tag: u8, payload: &[u8],
    Ghost(digest): Ghost<spec_fn(Seq<u8>) -> Seq<u8>>,
) -> (out: ([u8; 32], [u8; 32]))
    requires
        table@ != other@,
        forall|parts: [&[u8]; 8]| #[trigger] call_requires(sign, (parts,)),
        forall|parts: [&[u8]; 8], mac: [u8; 32]| #[trigger] call_ensures(sign, (parts,), mac)
            ==> mac@ == digest(row_input(parts)),
    ensures
        row_message(domain@, schema@, table@, tag, payload@) != row_message(domain@, schema@, other@, tag, payload@),
        out.0@ == out.1@ ==> digest(row_message(domain@, schema@, table@, tag, payload@))
            == digest(row_message(domain@, schema@, other@, tag, payload@)),
{
    let one = row_with(sign, domain, schema, table, tag, payload);
    let two = row_with(sign, domain, schema, other, tag, payload);
    proof {
        let left = row_message(domain@, schema@, table@, tag, payload@);
        let right = row_message(domain@, schema@, other@, tag, payload@);
        assert(schema.len() <= u64::MAX && table.len() <= u64::MAX && other.len() <= u64::MAX);
        if left == right {
            two_rows_have_two_messages(domain@, schema@, table@, tag, payload@, schema@, other@, tag, payload@);
        }
        assert(left != right);
        assert(one@ == digest(left));
        assert(two@ == digest(right));
    }
    (one, two)
}

}
