//! The rows of batches lie in the order of their positions.

use crate::batch_key::{decode, encode, row};
use crate::id::TableRef;
use crate::receipts::{RECEIPTS_NAME, RECEIPTS_SCHEMA, is_receipts, survives_restore};
use crate::table_class::matches_name;
use vstd::prelude::*;

verus! {

/// Receipt masking and in-place restore agree on the fully qualified receipt name.
fn receipt_dependencies_survive_restore(table: &TableRef) {
    let receipt = matches_name(table, RECEIPTS_SCHEMA, RECEIPTS_NAME);
    let retained = survives_restore(table);
    assert(receipt == is_receipts(*table));
    assert(receipt == retained);
}

/// `a` comes before `b`: they agree up to a byte that is less in `a`.
spec fn before(a: Seq<u8>, b: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < a.len() && #[trigger] a[i] < b[i] && forall|j: int| 0 <= j < i ==> #[trigger] a[j] == b[j]
}

/// BATCH-KEY-1: the row of an earlier batch comes first, so the last row at or below that of a position is its predecessor's.
proof fn rows_lie_in_the_order_of_positions(a: u64, b: u64)
    requires a < b,
    ensures before(row(a), row(b)),
{
    let (x, y) = (row(a), row(b));
    assert(((a >> 56u64) as u8) < ((b >> 56u64) as u8) || (((a >> 56u64) as u8) == ((b >> 56u64) as u8)
        && (((a >> 48u64) as u8) < ((b >> 48u64) as u8) || (((a >> 48u64) as u8) == ((b >> 48u64) as u8)
        && (((a >> 40u64) as u8) < ((b >> 40u64) as u8) || (((a >> 40u64) as u8) == ((b >> 40u64) as u8)
        && (((a >> 32u64) as u8) < ((b >> 32u64) as u8) || (((a >> 32u64) as u8) == ((b >> 32u64) as u8)
        && (((a >> 24u64) as u8) < ((b >> 24u64) as u8) || (((a >> 24u64) as u8) == ((b >> 24u64) as u8)
        && (((a >> 16u64) as u8) < ((b >> 16u64) as u8) || (((a >> 16u64) as u8) == ((b >> 16u64) as u8)
        && (((a >> 8u64) as u8) < ((b >> 8u64) as u8) || (((a >> 8u64) as u8) == ((b >> 8u64) as u8)
        && (a as u8) < (b as u8))))))))))))))) by (bit_vector) requires a < b;
    let i: int = if x[0] < y[0] { 0 } else if x[1] < y[1] { 1 } else if x[2] < y[2] { 2 } else if x[3] < y[3] { 3 }
        else if x[4] < y[4] { 4 } else if x[5] < y[5] { 5 } else if x[6] < y[6] { 6 } else { 7 };
    assert(x[i] < y[i]);
}

/// BATCH-KEY-2: a row gives back its position.
fn a_row_gives_back_its_position(position: u64)
{
    let id = encode(position);
    let read = decode(id.as_slice());
    assert(id@ == row(position));
    assert(read == Some(position));
}

/// M59: every accepted IID re-encodes byte for byte, and a refusal excludes every batch position.
fn accepted_rows_are_canonical(id: &[u8])
{
    if let Some(position) = decode(id) {
        let canonical = encode(position);
        assert(id@ == row(position));
        assert(canonical@ == id@);
    } else {
        assert(forall|position: u64| id@ != #[trigger] row(position));
    }
}

}
