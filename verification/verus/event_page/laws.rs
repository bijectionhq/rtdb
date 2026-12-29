//! What a page's columns say of an event, read back.

use super::big_endian::{self, value_bytes};
use super::legs::{leg, rank_grows, tag_of, Leg, Legs, Unplaced};
use crate::sequence::rank;
use super::position_bytes::{self, position_spec};
use vstd::prelude::*;

verus! {

/// EVENT-PAGE-1: the columns written for a page name each row's own operation, and refuse a put without a layout.
fn a_page_names_each_rows_operation(rows: Vec<Leg>, has_put: bool) -> (out: Result<Vec<Option<Leg>>, Unplaced>)
    ensures
        out matches Ok(read) ==> read@.len() == rows@.len()
            && forall|i: int| 0 <= i < rows@.len() ==> #[trigger] read@[i] == Some(rows@[i]),
{
    let mut legs = Legs::new(has_put, rows.len());
    let mut i = 0;
    proof { assert(rows@.take(0) =~= Seq::<Leg>::empty()); }
    while i < rows.len()
        invariant i <= rows@.len(), legs.has_put() == has_put, legs.holds(rows@.take(i as int)),
        decreases rows@.len() - i,
    {
        proof { assert(rows@.take(i as int).push(rows@[i as int]) =~= rows@.take(i + 1)); }
        match legs.place(rows[i]) {
            Ok(()) => {}
            Err(refused) => return Err(refused),
        }
        i += 1;
    }
    proof { assert(rows@.take(i as int) =~= rows@); }
    let ghost placed = legs;
    let (tags, _offsets, _deletes, _erases, _redacted) = legs.columns();
    let mut read: Vec<Option<Leg>> = Vec::new();
    let mut i = 0;
    while i < tags.len()
        invariant
            i <= tags@.len(),
            tags@ == placed.tags(),
            placed.has_put() == has_put,
            placed.holds(rows@),
            read@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] read@[j] == Some(rows@[j]),
        decreases tags@.len() - i,
    {
        proof { assert(tag_of(rows@[i as int], has_put) == Some(tags@[i as int])); }
        read.push(leg(tags[i], has_put));
        i += 1;
    }
    Ok(read)
}

/// EVENT-PAGE-2: a put reads its own document. The put leg holds one document for each put in page order, so a row's
/// offset is the place of its document, and two puts never share one.
proof fn a_put_reads_its_own_document(legs: Legs, rows: Seq<Leg>, i: int, j: int)
    requires
        legs.holds(rows),
        0 <= i < j < rows.len(),
        rows[i] == Leg::Put,
        rows[j] == Leg::Put,
    ensures
        legs.offsets()[i] == rank(rows, Leg::Put, i),
        0 <= legs.offsets()[i] < legs.offsets()[j] < legs.length(Leg::Put),
{
    reveal(rank);
    rank_grows(rows, Leg::Put, i + 1, j);
    rank_grows(rows, Leg::Put, j + 1, rows.len() as int);
}

/// EVENT-PAGE-3: a position reads back as it was written.
fn a_position_reads_back(transaction: i64, ordinal: u64) -> (out: (i64, u64))
    ensures out == (transaction, ordinal),
{
    let bytes = position_bytes::encode(transaction, ordinal);
    let read = position_bytes::decode(bytes);
    proof {
        let (a, b) = (transaction, read.0);
        let written = position_spec(a, ordinal);
        let decoded = position_spec(b, read.1);
        assert(written == decoded);
        assert(big_endian::bytes(a as u64) =~= written.take(8));
        assert(big_endian::bytes(b as u64) =~= decoded.take(8));
        assert(big_endian::bytes(ordinal) =~= written.skip(8));
        assert(big_endian::bytes(read.1) =~= decoded.skip(8));
        value_bytes(a as u64);
        value_bytes(b as u64);
        value_bytes(ordinal);
        value_bytes(read.1);
        assert((a as u64) == (b as u64) ==> a == b) by (bit_vector);
    }
    read
}

}
