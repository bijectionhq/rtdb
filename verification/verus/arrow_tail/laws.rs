// What a reader of a whole file relies on.

use crate::arrow_tail::footer_in;
use vstd::prelude::*;

verus! {

/// The footer is cut from the file without another check, and the bytes before it are the region that blocks may use.
fn a_footer_is_cut_from_its_file(file: &[u8])
{
    let result = footer_in(file);
    if let Err(fault) = &result {
        let reported = *fault;
        assert((reported is Short) <==> file@.len() < 10);
    }
    if let Ok(place) = result {
        let footer = &file[place.start..place.end];
        let data = &file[0..place.start];
        assert(data@.len() + footer@.len() + 10 == file@.len());
        assert(data@ + footer@ =~= file@.take(file@.len() - 10));
    }
}

}
