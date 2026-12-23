use vstd::prelude::*;

use crate::index_step::{serve, Asked, Named, Served};

verus! {

/// No relayed read sees a commit that the writer did not certify.
pub fn nothing_is_read_above_the_certificate(asked: Asked, named: Named, at_epoch: bool, tip: u64) {
    let out = serve(asked, named, at_epoch, tip);
    assert(out matches Served::At(position) ==> position <= tip);
}

/// An older cut needs the writer epoch and the database that the certificate is for.
pub fn an_older_cut_names_its_writer_and_database(asked: Asked, named: Named, at_epoch: bool, tip: u64) {
    let out = serve(asked, named, at_epoch, tip);
    assert(out matches Served::At(position) ==> position < tip ==> at_epoch && named is Certified);
}

/// The certificate of one database answers no request that names another.
pub fn a_certificate_serves_its_own_database(asked: Asked, at_epoch: bool, tip: u64) {
    let out = serve(asked, Named::Another, at_epoch, tip);
    assert(!(out is At));
}

/// A bounded or speculative read takes no certificate.
pub fn only_a_head_or_an_exact_read_is_certified(named: Named, at_epoch: bool, tip: u64) {
    let out = serve(Asked::Uncertified, named, at_epoch, tip);
    assert(out is Outside);
}

}
