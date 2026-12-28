use vstd::prelude::*;

use crate::operator_step::{Use, is_live, permit_use};

verus! {

/// Whatever the revocations say, a use under a certificate that has ended does not stand, and it never stands again.
fn an_ended_certificate_permits_nothing(now: i64, later: i64, cutoff: i64, observed: &str, certified: &str, revoked: bool)
    requires now >= cutoff, later >= now,
{
    let live = is_live(later, cutoff);
    assert(!live);
    let found = permit_use(later, cutoff, observed, certified, revoked);
    assert(found is Ended);
}

/// A use that stands has a certificate that stands alone too. So the use that checks the certificate alone is never the
/// stricter one.
fn what_stands_is_live(now: i64, cutoff: i64, observed: &str, certified: &str, revoked: bool) {
    let live = is_live(now, cutoff);
    let found = permit_use(now, cutoff, observed, certified, revoked);
    assert(found is Stands ==> live && observed@ == certified@ && !revoked);
}

} // verus!
