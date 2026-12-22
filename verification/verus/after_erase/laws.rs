// What an erase leaves of one version (RTDB `Read.EraseRepair`).
// `surviving_slices` folds these answers newest first: a standing image is put again after the erase marker on the part of
// its slice no newer version covers, and a covering version hides the older ones there.
use crate::after_erase::after_erase;
use vstd::prelude::*;

verus! {

/// The feed never puts an erased image again.
pub fn an_erased_image_is_never_put_again(gone: bool, put: bool) {
    let left = after_erase(gone, true, put);
    assert(left != Some(true));
}

/// A version erased alone, like a delete, still covers its slice, so no older image shows through it.
pub fn an_exactly_erased_version_keeps_covering_its_slice(put: bool) {
    let erased = after_erase(false, true, put);
    let deleted = after_erase(false, false, false);
    assert(erased == Some(false));
    assert(deleted == Some(false));
}

/// Every readable put above the erase is put again.
pub fn a_readable_put_is_put_again() {
    let left = after_erase(false, false, true);
    assert(left == Some(true));
}

/// A version under the erase of its whole key leaves nothing and covers nothing.
pub fn a_version_under_a_whole_erase_is_gone(masked: bool, put: bool) {
    let left = after_erase(true, masked, put);
    assert(left is None);
}

}
