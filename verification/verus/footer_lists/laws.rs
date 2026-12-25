// What the parser of a footer relies on.

use crate::footer_lists::entries_fit;
use vstd::prelude::*;

verus! {

/// Room for the entries that a list states is never asked for more entries than the footer has bytes.
fn a_list_longer_than_its_footer_has_no_end(footer: &[u8], at: usize, count: u64)
    requires at <= footer@.len(),
{
    if entries_fit(count, footer.len() - at) {
        assert(count <= footer@.len());
    }
}

}
