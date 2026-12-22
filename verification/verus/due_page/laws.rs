// A page of fired deadlines names what it leaves out.
use crate::due_page::due_page;
use vstd::prelude::*;

verus! {

/// `total` is what the index holds for the database. The caller lists one entry past the limit.
pub fn a_page_is_whole_or_says_so(listed: usize, limit: usize, Ghost(total): Ghost<nat>)
    requires listed as nat == (if total <= limit { total } else { limit as nat + 1 }),
{
    let (kept, clipped) = due_page(listed, limit);
    assert(kept <= limit);
    assert(!clipped ==> kept == total);
    assert(clipped ==> kept < total);
}

}
