// The due queue's bucket digits (`rtdb_cell::maintenance::bucket_bits`): what `DueMarker::prefix`, `DueBucket::child`,
// `DueBucketMap::route` and the cursor check of `ArmedDeadlinePosition::from_parts` place a timer by.
use crate::bucket_bits::{child_digit, has_children, has_parent, is_bucket_depth, prefix_of, root_digits};
use vstd::prelude::*;

verus! {

/// A route is the hash's own prefix: starting at the root that the hash's first digits name and descending by
/// `child_digit` to any depth reaches exactly the hash's first `depth` digits. So the bucket a timer is in is decided
/// by its hash alone, and two timers meet in a bucket only when their hashes share its digits.
pub fn a_route_reaches_the_hash_prefix(hash: u64, depth: usize)
    requires 4 <= depth <= 32,
{
    let mut digits = root_digits(hash);
    let mut at: usize = 4;
    while at < depth
        invariant 4 <= at <= depth, depth <= 32, digits == prefix_of(hash, at as u64),
        decreases depth - at,
    {
        let next = child_digit(hash, at);
        digits = (digits << 1u64) | next as u64;
        at = at + 1;
    }
    assert(digits == prefix_of(hash, depth as u64));
}

/// Two timers whose hashes agree on a bucket's digits are routed on by their own next digit only: a bucket's two
/// children split its timers by that digit, and each timer lands in exactly one of them.
pub fn a_split_parts_timers_by_their_next_digit(left: u64, right: u64, depth: usize)
    requires 4 <= depth < 32, prefix_of(left, depth as u64) == prefix_of(right, depth as u64),
{
    let l = child_digit(left, depth);
    let r = child_digit(right, depth);
    assert((l == r) == (prefix_of(left, (depth + 1) as u64) == prefix_of(right, (depth + 1) as u64))) by {
        let p = prefix_of(left, depth as u64);
        assert(l < 2 && r < 2);
        assert(((p << 1u64) | l as u64) == ((p << 1u64) | r as u64) <==> l as u64 == r as u64) by (bit_vector)
            requires l < 2, r < 2;
    }
}

/// The depths fit together: a root has no parent and may split, the deepest bucket has a parent and never splits,
/// and a bucket that may split has children that are buckets with a parent.
pub fn the_depths_nest(depth: usize)
    requires depth < usize::MAX,
{
    let root = has_parent(4);
    assert(!root);
    let deepest = has_children(32);
    assert(!deepest);
    let splits = has_children(depth);
    let named = is_bucket_depth(depth);
    if splits && named {
        let child_named = is_bucket_depth(depth + 1);
        let child_parent = has_parent(depth + 1);
        assert(child_named && child_parent);
    }
    let too_deep = is_bucket_depth(33);
    let too_shallow = is_bucket_depth(3);
    assert(!too_deep && !too_shallow);
}

}
