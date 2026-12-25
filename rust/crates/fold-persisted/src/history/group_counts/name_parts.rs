//! The two names in front of the id of a count row: the schema and the table whose rows it counts. A row that was read as
//! another table's would let a count constraint judge by a foreign count.

#![allow(unexpected_cfgs)]

use rtdb_value::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A part behind its length, as `CountedGroup::id` writes it.
pub(super) open spec fn framed(part: Seq<u8>) -> Seq<u8> { big_endian::bytes(part.len() as u64) + part }

/// The names and what follows them, as they stand in an id.
pub(super) open spec fn named(schema: Seq<u8>, table: Seq<u8>, rest: Seq<u8>) -> Seq<u8> { framed(schema) + (framed(table) + rest) }

/// Where a part ends is known, so two parts in front of one string are one part.
proof fn one_part(a: Seq<u8>, x: Seq<u8>, b: Seq<u8>, y: Seq<u8>)
    requires framed(a) + x == framed(b) + y, a.len() <= u64::MAX, b.len() <= u64::MAX,
    ensures a == b, x == y,
{
    let (n, m) = (a.len() as u64, b.len() as u64);
    assert(framed(a) + x =~= big_endian::bytes(n) + (a + x));
    assert(framed(b) + y =~= big_endian::bytes(m) + (b + y));
    big_endian::ends(n, m, a + x, b + y);
    big_endian::heads(a, b, x, y);
}

/// A string with a part in front says the length of the part, and holds as many bytes.
proof fn a_part_fits(id: Seq<u8>, part: Seq<u8>, rest: Seq<u8>)
    requires id == framed(part) + rest, part.len() <= u64::MAX,
    ensures id.len() >= 8, big_endian::value(id) == part.len(), part.len() <= id.len() - 8,
{
    let head = big_endian::bytes(part.len() as u64);
    assert(head.len() == 8);
    assert forall|k: int| 0 <= k < 8 implies #[trigger] id[k] == head[k] by {}
    big_endian::value_bytes(part.len() as u64);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some((part, rest)) => id@ == framed(part@) + rest@,
    None => id@.len() < 8 || big_endian::value(id@) > id@.len() - 8,
}))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the ranges in bounds.")]
fn first_part(id: &[u8]) -> Option<(&[u8], &[u8])> {
    let (length, after) = match big_endian::split(id) { Some(read) => read, None => return None };
    if length > after.len() as u64 { return None; }
    let end = length as usize;
    let (part, rest) = (&after[0..end], &after[end..after.len()]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(after@ =~= part@ + rest@);
        assert(id@ =~= framed(part@) + rest@);
    }
    Some((part, rest))
}

/// The schema and the table in front of `id`: exactly what was written there, and None where no two parts stand there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((schema, table)) ==> exists|rest: Seq<u8>| id@ == #[trigger] named(schema@, table@, rest),
    forall|schema: Seq<u8>, table: Seq<u8>, rest: Seq<u8>|
        schema.len() <= u64::MAX && table.len() <= u64::MAX && id@ == #[trigger] named(schema, table, rest)
            ==> (out matches Some((a, b)) && a@ == schema && b@ == table),
))]
pub(super) fn schema_and_table(id: &[u8]) -> Option<(&[u8], &[u8])> {
    let first = first_part(id);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|schema: Seq<u8>, table: Seq<u8>, rest: Seq<u8>|
            schema.len() <= u64::MAX && table.len() <= u64::MAX && id@ == #[trigger] named(schema, table, rest)
                implies (first matches Some((a, after)) && a@ == schema && after@ == framed(table) + rest) by {
            a_part_fits(id@, schema, framed(table) + rest);
            if let Some((a, after)) = first { one_part(a@, after@, schema, framed(table) + rest); }
        }
    }
    let (schema, after) = match first { Some(read) => read, None => return None };
    let second = first_part(after);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|name: Seq<u8>, table: Seq<u8>, rest: Seq<u8>|
            name.len() <= u64::MAX && table.len() <= u64::MAX && id@ == #[trigger] named(name, table, rest)
                implies (second matches Some((b, _left)) && b@ == table) by {
            a_part_fits(after@, table, rest);
            if let Some((b, left)) = second { one_part(b@, left@, table, rest); }
        }
        if let Some((table, rest)) = second { assert(id@ == named(schema@, table@, rest@)); }
    }
    match second { Some((table, _)) => Some((schema, table)), None => None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_count_row_names_the_table_that_was_written() {
        let id = [&[0, 0, 0, 0, 0, 0, 0, 1][..], b"s", &[0, 0, 0, 0, 0, 0, 0, 2], b"ab", b"rest"].concat();
        assert_eq!(schema_and_table(&id), Some((&b"s"[..], &b"ab"[..])));
        assert_eq!(schema_and_table(&id[..18]), None);
        assert_eq!(schema_and_table(&[255; 8]), None);
    }
}
