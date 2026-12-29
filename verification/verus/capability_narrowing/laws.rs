//! What a capability admits, however many links its chain has.

use vstd::prelude::*;

use crate::{coverage::{AccessTarget, Coverage}, key_range::KeyRange, lex};

verus! {

/// A feed of one database uses the same birth check and still requires feed rights.
fn feed_and_database_agree_on_the_birth(coverage: &Coverage, id: [u8; 16], birth_key: &[u8]) {
    let database = AccessTarget::Database { id, birth_key };
    let feed = AccessTarget::FeedOf { id, birth_key };
    let possible = coverage.may_cover_database(id);
    let admitted = coverage.admits(database);
    let streamed = coverage.admits(feed);
    let database_is_feed = database.is_feed();
    let feed_is_feed = feed.is_feed();
    assert(!database_is_feed && feed_is_feed);
    assert(streamed == admitted);
    assert(admitted ==> possible);
}

proof fn spans_chain(outer: KeyRange, middle: KeyRange, inner: KeyRange)
    requires outer.spans(middle), middle.spans(inner),
    ensures outer.spans(inner),
{
    lex::chained(outer.low(), middle.low(), inner.low());
    if let (Some(last), Some(mid), Some(first)) = (outer.high(), middle.high(), inner.high()) {
        lex::chained(first, mid, last);
    }
}

}
