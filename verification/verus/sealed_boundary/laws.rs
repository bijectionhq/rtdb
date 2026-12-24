// What a boundary root may leave out. Each law calls the shipped functions.
use crate::sealed_step::{masked_through, published_end, scan_start};
use vstd::prelude::*;

verus! {

/// Every record of the segment is under the opening image or read by the scan.
fn no_record_is_left_out(masking_base: u64, base: u64, image: Option<(u64, u64)>, end: u64, at: u64)
    requires base <= at <= end,
{
    if let Some(start) = scan_start(masking_base, base, image, end) {
        assert(at < start.1 ==> image is Some && at <= image->Some_0.0);
    }
}

/// The scan never forgets an erase that the segment or the image already named.
fn no_known_erase_is_forgotten(masking_base: u64, base: u64, through: u64, erased: u64, end: u64)
    requires base <= through,
{
    if let Some(start) = scan_start(masking_base, base, Some((through, erased)), end) {
        assert(masking_base <= start.0 && erased <= start.0);
    }
}

/// Two recoveries that find a root at the boundary found it at the same end.
fn a_boundary_is_at_one_end(through: u64, first: u64, second: u64) {
    let left = published_end(through, first);
    let right = published_end(through, second);
    assert(left is Boundary && right is Boundary ==> first == second);
}

/// Masks that cover an erase cover every earlier one.
fn masks_cover_a_prefix(earlier: u64, owed: u64, marked: Option<u64>)
    requires earlier <= owed,
{
    let later = masked_through(owed, marked);
    let before = masked_through(earlier, marked);
    assert(later ==> before);
}

}
