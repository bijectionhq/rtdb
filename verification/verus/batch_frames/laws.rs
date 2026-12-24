// What a reader of a stored batch relies on.

use crate::field::{a_part_is_taken, bytes32, numbers_have_one_form};
use crate::frames::{
    a_big_endian_number_has_one_form, be_bytes, gap_of, head_length, head_of, marks_of, read_compact, seen, DEFINITION, MAGIC,
    REFERENCE,
};
use vstd::prelude::*;

verus! {

/// BATCH-FRAMES-1: a frame that was written with its schema is read back, and its messages begin where the writer counted.
fn a_carried_schema_reads_back(
    frame: &[u8], id: &[u8; 16], length: u32, schema: Ghost<Seq<u8>>, messages: Ghost<Seq<u8>>,
)
    requires
        length == schema@.len(),
        frame@ == head_of(id@, Some(length))
            + (schema@ + (Seq::new(gap_of(length as int) as nat, |i: int| 0u8) + messages@)),
{
    proof {
        numbers_have_one_form();
        a_big_endian_number_has_one_form(length);
        let padding = Seq::new(gap_of(length as int) as nat, |i: int| 0u8);
        let reserved = seq![0u8, 0u8, 0u8, 0u8];
        let at_padding = padding + messages@;
        let at_schema = schema@ + at_padding;
        let at_reserved = reserved + at_schema;
        let at_length = be_bytes(length) + at_reserved;
        let at_id = id@ + at_length;
        let at_marks = marks_of(DEFINITION) + at_id;
        assert(frame@ =~= bytes32(MAGIC) + at_marks);
        a_part_is_taken(padding, messages@);
        a_part_is_taken(schema@, at_padding);
        a_part_is_taken(reserved, at_schema);
        a_part_is_taken(be_bytes(length), at_reserved);
        a_part_is_taken(id@, at_length);
        a_part_is_taken(marks_of(DEFINITION), at_id);
        a_part_is_taken(bytes32(MAGIC), at_marks);
    }
    match read_compact(frame) {
        Ok(read) => {
            assert(read.schema_id@ == id@ && seen(read.schema) == Some(schema@));
            assert(frame@.skip(read.body as int) == messages@);
            let counted = head_length(Some(length as usize));
            assert(counted == Some(read.body));
        }
        Err(_) => { assert(false); }
    }
}

/// BATCH-FRAMES-2: a frame that was written without its schema is read as one that only names it.
fn a_named_schema_reads_back(frame: &[u8], id: &[u8; 16], messages: Ghost<Seq<u8>>)
    requires frame@ == head_of(id@, None) + messages@,
{
    proof {
        numbers_have_one_form();
        let at_id = id@ + messages@;
        let at_marks = marks_of(REFERENCE) + at_id;
        assert(frame@ =~= bytes32(MAGIC) + at_marks);
        a_part_is_taken(id@, messages@);
        a_part_is_taken(marks_of(REFERENCE), at_id);
        a_part_is_taken(bytes32(MAGIC), at_marks);
    }
    match read_compact(frame) {
        Ok(read) => {
            assert(read.schema_id@ == id@ && read.schema is None && frame@.skip(read.body as int) == messages@);
        }
        Err(_) => { assert(false); }
    }
}

}
