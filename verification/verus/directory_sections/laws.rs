// What the reader of a stored page directory relies on.

use crate::field::a_part_is_taken;
use crate::sections::{entries, flags_of, format_of, stated, Format, Sections};
use vstd::prelude::*;

verus! {

/// A reader finds the sections that the writer put there.
fn the_written_sections_are_read(sections: Sections) {
    let flags = match format_of(sections) { Format::V3 => Some(flags_of(sections)), _ => None };
    let read = stated(format_of(sections), flags);
    assert(read == Some(sections));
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
