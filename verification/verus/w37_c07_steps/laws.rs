//! Composition laws for the replies of a hosted database, the seat and the records of a served log, and the key of a request.

use crate::{answers_step::{self, Asked, Fate, Ruling, Said}, idempotency_step};
use vstd::prelude::*;

verus! {

/// A page that answers a read of one cut also answers a read of that cut or a later one.
proof fn an_exact_page_is_new_enough(version: u64, at: u64)
    requires answers_step::answers_at(Asked::Exact(version), at),
    ensures answers_step::answers_at(Asked::AtLeast(version), at),
{
}

/// Doubt about the key only takes from what is settled.
proof fn doubt_settles_nothing_more(said: Said)
    requires answers_step::settled(said, true),
    ensures answers_step::settled(said, false),
{
}

/// A failure under a doubted key is told as open, and so is a refusal of unknown effect that judges nothing.
proof fn an_open_outcome_is_never_told_as_final(lost: bool)
    ensures
        !answers_step::settled(Said::Failed, true),
        answers_step::fated(lost, true) != Fate::NotApplied,
{
}

/// A judgement is kept, whether or not the log holds it.
proof fn a_judgement_is_never_lost<T>(judged: T, recorded: bool)
    ensures
        answers_step::ruled(Some(judged), recorded) == Ruling::Recorded(judged)
            || answers_step::ruled(Some(judged), recorded) == Ruling::Unrecorded(judged),
{
}

/// A key that has room for one more byte is still a key with it, whatever the byte is.
proof fn a_longer_key_is_still_a_key(bytes: Seq<u8>, more: u8, least: int, most: int)
    requires idempotency_step::names_request(bytes, least, most), bytes.len() < most,
    ensures idempotency_step::names_request(bytes.push(more), least, most),
{
    let k = choose|k: int| 0 <= k < bytes.len() && #[trigger] bytes[k] != 0;
    assert(bytes.push(more)[k] != 0);
}

}
