//! Whether an act of a caller goes on.
//!
//! Until an act has begun it goes on only while its caller waits and may still order it. It has done nothing then, and its
//! refusal says so. Once it has begun it goes on in every case.
//!
//! What a failed act tells its caller comes from the writes that the act sent and never from the error that came last. A write
//! counts from the moment it is sent, and it is taken back only when it is known to have written nothing. The Verus area
//! `given_back` proves all of it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (begun || asked)))]
// lean-link: given_back = RTDB.Cell.StandingActs.mustContinue
pub(crate) fn goes_on(begun: bool, asked: bool) -> bool { begun || asked }

/// How many writes of an act can stand once it sends another one. A full count stays full.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out > 0,
    standing < u32::MAX ==> out == standing + 1,
    standing == u32::MAX ==> out == u32::MAX,
))]
pub(crate) fn sent(standing: u32) -> u32 { if standing < u32::MAX { standing + 1 } else { standing } }

/// How many writes of an act can stand once one of `standing` is known to have written nothing. A full count can have missed
/// one, so it stays.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    0 < standing < u32::MAX ==> out == standing - 1,
    standing == 0 || standing == u32::MAX ==> out == standing,
))]
pub(crate) fn unwritten(standing: u32) -> u32 { if 0 < standing && standing < u32::MAX { standing - 1 } else { standing } }

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: given_back = RTDB.Cell.StandingActs.openAfterReply
pub open spec fn doubt_remains(standing: nat, unwrote: bool) -> bool {
    standing > 0 && (!unwrote || standing > 1)
}

}

/// The count is read at reply time. Other writes may have run while this one awaited its answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out > 0) == doubt_remains(standing as nat, unwrote),
    unwrote && 0 < standing < u32::MAX ==> out == standing - 1,
    !unwrote || standing == 0 || standing == u32::MAX ==> out == standing,
))]
pub(crate) fn after_reply(standing: u32, unwrote: bool) -> u32 {
    if unwrote { unwritten(standing) } else { standing }
}

/// Whether an act that failed can have done what it was asked, or a part of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (standing > 0)))]
pub(crate) fn left_open(standing: u32) -> bool { standing > 0 }
