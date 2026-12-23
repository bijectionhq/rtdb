// What a reader of a whole file relies on.

use crate::arrow_tail::footer_in;
use vstd::prelude::*;

verus! {

/// The footer is cut from the file without another check, and the bytes before it are the region that blocks may use.
fn a_footer_is_cut_from_its_file(file: &[u8])
{
    if let Ok(place) = footer_in(file) {
        let footer = &file[place.start..place.end];
        let data = &file[0..place.start];
        assert(data@.len() + footer@.len() + 10 == file@.len());
        assert(data@ + footer@ =~= file@.take(file@.len() - 10));
    }
}

}
