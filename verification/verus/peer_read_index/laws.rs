use vstd::prelude::*;

use crate::index_step::{serve, Asked, Named, Served};

verus! {

/// A scoped exact read on a follower and the receiving peer agree on the exact prefix.
pub fn an_exact_read_crosses_both_checks(requested: Option<u128>, db: u128, epoch: bool, at: u64, tip: u64) {
    let forwarded = crate::index_step::follower_index(Some(at), tip, (db, tip));
    let named = crate::index_step::named_database(requested, db);
    let served = serve(Asked::Exact(at), named, epoch, tip);
    assert(served == Served::At(at) <==> forwarded == Some((db, tip)) && epoch && requested == Some(db));
}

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
