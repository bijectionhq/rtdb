// What a probe of a serialized Bloom filter relies on before it looks into a container.

use crate::field::{a_part_is_taken, number32, taken};
use crate::layout::{layout_in, take_body, Body, Described, Layout, LISTED, OFFSETS_FROM, PLAIN};
use vstd::prelude::*;

verus! {

/// BITMAP-LAYOUT-1: from four containers on, and in every bitmap without runs, a container is read only at the offset that
/// the table gives it.
fn a_container_is_read_at_its_offset(bytes: &[u8], at: usize, place: usize) {
    if let Some((layout, _)) = Layout::read(bytes) {
        if let Some(_) = layout.described(at, place) {
            let ghost tables = layout.tables();
            assert(tables.count >= OFFSETS_FROM || number32(taken(bytes@, 4)->Some_0.0) == PLAIN ==>
                (tables.offsets matches Some(offsets) && number32(offsets.subrange(4 * at, 4 * at + 4)) == place));
        }
    }
}

/// BITMAP-LAYOUT-2: a list that was written is read back whole, and what follows it is left as it was.
fn a_written_list_reads_back(written: &[u8], next: &Described, list: Ghost<Seq<u8>>, after: Ghost<Seq<u8>>)
    requires
        written@ == list@ + after@, !next.runs, next.cardinality <= LISTED, list@.len() == 2 * next.cardinality,
{
    let mut rest = written;
    proof { a_part_is_taken(list@, after@); }
    match take_body(&mut rest, next) {
        Some(Body::List(read)) => { assert(read@ == list@ && rest@ == after@); }
        _ => { assert(false); }
    }
}

}
