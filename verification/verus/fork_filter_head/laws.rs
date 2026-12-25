use vstd::prelude::*;

use crate::filter_step::filter_head;

verus! {

/// A pool that the database has left opens no filter of it, though its log still holds the birth.
pub(crate) fn no_former_pool_opens_a_filter(ended: bool) {
    let out = filter_head(ended, false);
    assert(!(out is Opens));
}

}
