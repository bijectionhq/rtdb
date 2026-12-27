//! The final keeper answer before writing a rootless End.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Answer {
    Proven,
    Needed(u64),
    Unreachable,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn answer_for<T, E>(reply: Result<Result<T, (bool, u64)>, E>) -> Answer {
    match reply {
        Ok(Ok(_)) => Answer::Proven,
        Ok(Err((copy, through))) => if copy { Answer::Needed(through) } else { Answer::Unreachable },
        Err(_) => Answer::Unreachable,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answer_for(reply),
))]
pub(super) fn answer<T, E>(reply: Result<Result<T, (bool, u64)>, E>) -> Answer {
    match reply {
        Ok(Ok(_)) => Answer::Proven,
        Ok(Err((true, through))) => Answer::Needed(through),
        Ok(Err((false, _))) | Err(_) => Answer::Unreachable,
    }
}
