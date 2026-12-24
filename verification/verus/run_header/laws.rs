// What a run relies on when it opens the prefix of its index.

use crate::field::{a_part_is_taken, bytes32, numbers_have_one_form};
use crate::header::{begins, length, read, SECOND};
use crate::prefix::formed;
use vstd::{bytes::*, prelude::*};

verus! {

/// RUN-HEADER-1: a prefix that was written is read back, by its first bytes and whole.
fn a_written_prefix_reads_back(written: &[u8], nodes: u32, directory: Ghost<Seq<u8>>, topology: Ghost<Seq<u8>>)
    requires
        written@.len() <= u32::MAX, formed(written@.len() as int), directory@.len() <= u32::MAX,
        written@ == spec_u64_to_le_bytes(SECOND) + (bytes32(written@.len() as u32) + (bytes32(nodes)
            + (bytes32(directory@.len() as u32) + (directory@ + topology@)))),
{
    proof {
        lemma_auto_spec_u64_to_from_le_bytes();
        numbers_have_one_form();
        let at_directory = directory@ + topology@;
        let at_pages = bytes32(directory@.len() as u32) + at_directory;
        let at_nodes = bytes32(nodes) + at_pages;
        let at_length = bytes32(written@.len() as u32) + at_nodes;
        a_part_is_taken(directory@, topology@);
        a_part_is_taken(bytes32(directory@.len() as u32), at_directory);
        a_part_is_taken(bytes32(nodes), at_pages);
        a_part_is_taken(bytes32(written@.len() as u32), at_nodes);
        a_part_is_taken(spec_u64_to_le_bytes(SECOND), at_length);
    }
    let begun = begins(written);
    assert(begun);
    let stated = length(written);
    assert(stated matches Ok(stated) && stated == written@.len());
    match read(written) {
        Ok(header) => {
            assert(header.exact && header.nodes == nodes && header.directory@ == directory@ && header.topology@ == topology@);
        }
        Err(_) => { assert(false); }
    }
}

/// RUN-HEADER-2: no byte of a prefix that is read is passed over, and its first bytes state the same length.
fn the_parts_fill_the_prefix(prefix: &[u8]) {
    if let Ok(header) = read(prefix) {
        assert(20 + header.directory@.len() + header.topology@.len() == prefix@.len());
        let stated = length(prefix);
        assert(stated matches Ok(stated) && stated == prefix@.len());
    }
}

}
