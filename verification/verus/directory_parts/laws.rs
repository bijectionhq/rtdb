// What a run relies on when it opens its page directory.

use crate::field::{a_part_is_taken, bytes32, numbers_have_one_form};
use crate::parts::{read_head, read_parts, DIGEST, ROOT, SUMMARY, THIRD};
use crate::sections::Format;
use vstd::{bytes::*, prelude::*};

verus! {

/// DIRECTORY-PARTS-1: a head that was written is read back, and what follows it is left as it was.
fn a_written_head_reads_back(written: &[u8], start: u64, footer: Ghost<Seq<u8>>, after: Ghost<Seq<u8>>)
    requires
        footer@.len() <= u32::MAX, start + footer@.len() + 10 <= u64::MAX,
        written@ == spec_u64_to_le_bytes(THIRD) + (spec_u64_to_le_bytes(start)
            + (bytes32(footer@.len() as u32) + (footer@ + after@))),
{
    let mut rest = written;
    proof {
        lemma_auto_spec_u64_to_from_le_bytes();
        numbers_have_one_form();
        let at_footer = footer@ + after@;
        let at_length = bytes32(footer@.len() as u32) + at_footer;
        let at_start = spec_u64_to_le_bytes(start) + at_length;
        a_part_is_taken(footer@, after@);
        a_part_is_taken(bytes32(footer@.len() as u32), at_footer);
        a_part_is_taken(spec_u64_to_le_bytes(start), at_length);
        a_part_is_taken(spec_u64_to_le_bytes(THIRD), at_start);
    }
    match read_head(&mut rest) {
        Ok(head) => {
            assert(head.format is V3 && head.footer_start == start && head.footer@ == footer@ && rest@ == after@);
        }
        Err(_) => { assert(false); }
    }
}

/// DIRECTORY-PARTS-2: each section that is read has an entry for each page of the footer, no more and no less.
fn each_page_has_its_entries(input: &[u8], pages: usize) {
    let mut rest = input;
    if let Ok(parts) = read_parts(&mut rest, Format::V3, pages) {
        assert(parts.digests@.len() == pages * DIGEST);
        assert(parts.audit matches Some(part) ==> part.entries@.len() == pages * ROOT);
        assert(parts.zone_maps matches Some(part) ==> part.entries@.len() == pages * SUMMARY);
    }
}

}
