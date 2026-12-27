//! First-label boundaries, node offers and pool permit release.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn after_close(count: int) -> int {
    count - 1
}

pub open spec fn empty(remaining: int) -> bool {
    0 == remaining
}

pub open spec fn has_reply(bytes: int) -> bool {
    bytes > 0
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires used > 0,
    ensures out == after_close(used as int),
))]
pub(crate) fn released(used: usize) -> usize {
    used - 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == empty(remaining as int),
))]
pub(crate) fn vacant(remaining: usize) -> bool {
    remaining == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_reply(read as int),
))]
pub(crate) fn answered(read: usize) -> bool {
    read > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match attempt { Some(result) => result, None => Ok(None) },
))]
pub(crate) fn node_deadline<T, E>(attempt: Option<Result<Option<T>, E>>) -> Result<Option<T>, E> {
    match attempt {
        Some(result) => result,
        None => Ok(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if invalid_address { Some(error) } else { None },
))]
pub(crate) fn offer_failure<E>(invalid_address: bool, error: E) -> Option<E> {
    if invalid_address { Some(error) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match reply {
        Ok(value) => Ok(value),
        Err(Some(error)) => Err(error),
        Err(None) => Ok(None),
    },
))]
pub(crate) fn offer_result<T, E>(reply: Result<Option<T>, Option<E>>) -> Result<Option<T>, E> {
    match reply {
        Ok(answer) => Ok(answer),
        Err(Some(fatal)) => Err(fatal),
        Err(None) => Ok(None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (byte == 46),
))]
pub(crate) fn label_separator(byte: u8) -> bool {
    byte == 46
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= host@.len(),
        out < host@.len() ==> host@[out as int] == 46,
        forall|i: int| 0 <= i < out ==> #[trigger] host@[i] != 46,
))]
pub(crate) fn label_end(host: &[u8]) -> usize {
    let mut end = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            end <= host@.len(),
            forall|i: int| 0 <= i < end ==> #[trigger] host@[i] != 46,
        decreases host@.len() - end,
    ))]
    while end < host.len() {
        if label_separator(host[end]) { return end; }
        end += 1;
    }
    end
}
