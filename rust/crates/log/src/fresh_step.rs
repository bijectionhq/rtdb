//! Admission of fresh replies.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Settled<T> {
    Image(T),
    End,
    Hot,
}

pub(crate) enum Rejection {
    Ended,
    StillHot,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if committed { Some(cut) } else { None },
))]
pub(crate) fn committed_cut<T>(committed: bool, cut: T) -> Option<T> {
    if committed { Some(cut) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures reply matches Settled::Image(cut) ==> out == Ok(cut),
        reply is End ==> out == Err(Rejection::Ended),
        reply is Hot ==> out == Err(Rejection::StillHot),
))]
pub(crate) fn settled_cut<T>(reply: Settled<T>) -> Result<T, Rejection> {
    match reply {
        Settled::Image(cut) => Ok(cut),
        Settled::End => Err(Rejection::Ended),
        Settled::Hot => Err(Rejection::StillHot),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires inner matches Some(live) ==> call_requires(wrap, (live,)),
    ensures inner is None ==> out is None,
        inner matches Some(live) ==> out is Some && call_ensures(wrap, (live,), out->Some_0),
))]
pub(crate) fn upgrade_probe<T, P, F: FnOnce(T) -> P>(inner: Option<T>, wrap: F) -> Option<P> {
    match inner {
        Some(live) => Some(wrap(live)),
        None => None,
    }
}
