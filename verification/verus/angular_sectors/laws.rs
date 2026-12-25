use crate::sectors::{between, earlier, earlier_through, one_is_earlier, same_way, some};
use vstd::prelude::*;

verus! {

/// The sector of a ray that is alone has every other way.
proof fn a_ray_alone_has_one_sector(a: (real, real), d: (real, real))
    requires !same_way(a, d),
    ensures between(a, d, a),
{
    one_is_earlier(a, d);
}

/// Two rays cut the ways around the point in two: a way on neither ray is in one of the two sectors, and not in both.
proof fn two_rays_have_two_sectors(a: (real, real), b: (real, real), d: (real, real))
    requires some(a), some(b), some(d), !same_way(a, b), !same_way(a, d), !same_way(b, d), !same_way(d, b),
    ensures between(a, d, b) != between(b, d, a),
{
    one_is_earlier(a, b);
    one_is_earlier(a, d);
    one_is_earlier(b, d);
    if earlier(a, d) && earlier(d, b) { earlier_through(a, d, b); }
    if earlier(b, d) && earlier(d, a) { earlier_through(b, d, a); }
    if earlier(a, b) && earlier(b, d) { earlier_through(a, b, d); }
    if earlier(b, a) && earlier(a, d) { earlier_through(b, a, d); }
    if earlier(d, a) && earlier(a, b) { earlier_through(d, a, b); }
    if earlier(d, b) && earlier(b, a) { earlier_through(d, b, a); }
}

}
