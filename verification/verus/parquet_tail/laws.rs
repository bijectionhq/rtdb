// What a reader of a whole file relies on.

use crate::tail::footer_place;
use vstd::prelude::*;

verus! {

/// The footer is cut from the file without another check, and it leaves the first four and the last eight bytes alone.
fn a_footer_is_cut_from_its_file(file: &[u8], tail: [u8; 8])
{
    if let Ok(place) = footer_place(file.len() as u64, tail) {
        let footer = &file[place.start as usize..place.end as usize];
        assert(footer@.len() + 12 <= file@.len());
    }
}

}
