// What a read of a lost cell's history proves.
use crate::read_step::*;
use vstd::prelude::*;

verus! {

/// LOSS-READ-1: an error of the read tells an object as missing only where the store named the key as absent. A refusal, an outage
/// and an answer that never came do not.
fn no_outage_reads_as_missing(status: Option<u16>, no_such_key: bool) {
    let told = unread(status, no_such_key);
    assert(status is None || !no_such_key ==> !(told is Missing));
    assert(status == Some(403u16) ==> told is Denied);
}

/// LOSS-READ-2: a listing tells a name as absent only from a page that is whole and empty, or whose first name comes after it.
fn no_partial_listing_reads_as_absent(more: bool, equal: bool) {
    let empty = listed(FirstName::None { more });
    if let Some(b) = empty { assert(b || !b); }
    assert(more ==> empty is None);
    let foreign = listed(FirstName::One { begins: false, equal });
    if let Some(b) = foreign { assert(b || !b); }
    let several = listed(FirstName::Several);
    if let Some(b) = several { assert(b || !b); }
    assert(foreign is None && several is None);
}

/// LOSS-READ-3: no session is asked for once the cut is over, and one longer than STS's shortest ends no later than the cut.
fn a_session_does_not_outlive_the_cut(ends_at: i64, now: i64) {
    let asked = session_seconds(ends_at, now);
    assert(ends_at <= now ==> asked is None);
    assert(asked matches Some(seconds) ==> (seconds > 900 ==> now + seconds * 1_000_000 <= ends_at));
}

}
