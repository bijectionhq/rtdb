use crate::error::Kind;
use crate::outcome::{Fate, OutcomeEffect, Recourse, Retry};
use crate::reading::{blames_request, doubt_after, waiting_ended};
use vstd::prelude::*;

verus! {

// LAW: a doubt is never taken away. Whatever effects are added after it, the caller is told to resolve the key first.
pub fn a_doubt_stays(kind: &Kind, held: bool, first: OutcomeEffect, then: OutcomeEffect) -> (out: Retry)
    ensures held || first is MayHaveApplied || then is MayHaveApplied ==> out is ResolveFirst,
{
    kind.retry_under(doubt_after(doubt_after(held, first), then))
}

// LAW: a reply to a request that was sent claims no more than the same refusal at its origin: what is unknown there is
// unknown here too.
pub fn a_reply_claims_no_more(kind: &Kind, doubt: bool) -> (out: (Fate, Fate))
    ensures out.0 is Unknown ==> out.1 is Unknown,
{
    (kind.fate_under(doubt), kind.fate_of_reply(doubt))
}

// LAW: a cancellation that a peer reports is never told as a refusal.
pub fn a_reported_cancellation_is_unknown(kind: &Kind) -> (out: Fate)
    requires waiting_ended(*kind),
    ensures out == (Fate::Unknown { recourse: Recourse::SameKey }),
{
    kind.fate_of_reply(false)
}

// LAW: a refusal that says where the database is now blames the request, and is not the refusal of an ended one.
pub fn a_move_is_no_end(kind: &Kind) -> (out: bool)
    ensures out ==> blames_request(*kind),
{
    let moved = kind.moved_to().is_some();
    let gone = kind.is_gone();
    assert(!(moved && gone));
    moved && kind.is_caller_error()
}

}
