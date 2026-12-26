// What the reader of a stored page directory relies on.

use crate::field::a_part_is_taken;
use crate::page_directory_step::{entries_cover_pages, published_page, section_flags};
use crate::sections::{entries, encoded_flags, format_of, stated, Sections};
use vstd::prelude::*;

verus! {

/// A reader finds the sections that the writer put there.
fn the_written_sections_are_read(sections: Sections) {
    let flags = encoded_flags(sections);
    let read = stated(format_of(sections), flags);
    assert(read == Some(sections));
}

/// M59. The writer reserves a byte exactly when the reader takes one.
fn section_boundary(sections: Sections, offset: usize, count: usize, pages: usize, page: usize) {
    let flags = encoded_flags(sections);
    let format = format_of(sections);
    let next = section_flags(offset, sections.zone_maps);
    assert((format is V3) == (flags is Some));
    assert((next is None) == (offset == usize::MAX && flags is Some));
    if let Some(end) = next {
        assert(end as int == offset as int + if format is V3 { 1int } else { 0int });
    }
    if entries_cover_pages(count, pages) {
        let in_section = published_page(page, count);
        let in_footer = published_page(page, pages);
        assert(in_section == in_footer);
    }
}

/// Two sections that were written one behind the other are read back whole, and what follows them is left as it was.
fn two_sections_read_back(
    written: &[u8], pages: usize, first_width: usize, second_width: usize,
    first: Ghost<Seq<u8>>, second: Ghost<Seq<u8>>, after: Ghost<Seq<u8>>,
)
    requires
        written@ == first@ + second@ + after@,
        first@.len() == pages * first_width,
        second@.len() == pages * second_width,
{
    let total = written.len();
    let mut rest = written;
    proof {
        assert(first@ + second@ + after@ =~= first@ + (second@ + after@));
        a_part_is_taken(first@, second@ + after@);
        a_part_is_taken(second@, after@);
        assert(first@.len() + second@.len() <= total);
    }
    match entries(&mut rest, pages, first_width) {
        Ok(read) => { assert(read@ == first@ && rest@ == second@ + after@); }
        Err(_) => { assert(false); }
    }
    match entries(&mut rest, pages, second_width) {
        Ok(read) => { assert(read@ == second@ && rest@ == after@); }
        Err(_) => { assert(false); }
    }
}

}
