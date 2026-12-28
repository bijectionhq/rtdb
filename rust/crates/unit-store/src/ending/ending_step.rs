//! Component boundaries of data/<domain>/erase-progress/<database>/<tail>.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn data_bytes() -> Seq<u8> { seq![100u8, 97u8, 116u8, 97u8, 47u8] }
pub open spec fn progress_bytes() -> Seq<u8> {
    seq![101u8, 114u8, 97u8, 115u8, 101u8, 45u8, 112u8, 114u8, 111u8, 103u8, 114u8, 101u8, 115u8, 115u8, 47u8]
}

pub open spec fn starts(key: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= key.len() && forall|i: int| 0 <= i < prefix.len() ==> #[trigger] key[i] == prefix[i]
}

pub open spec fn component(key: Seq<u8>, end: int) -> bool {
    forall|i: int| 0 <= i < end ==> #[trigger] key[i] != 47
}

pub open spec fn first_slash(key: Seq<u8>, at: Option<usize>) -> bool {
    match at {
        None => component(key, key.len() as int),
        Some(i) => i < key.len() && key[i as int] == 47 && component(key, i as int),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == data_bytes(),
))]
pub(crate) fn data_prefix() -> [u8; 5] {
    [100, 97, 116, 97, 47]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == progress_bytes(),
))]
pub(crate) fn progress_prefix() -> [u8; 15] {
    [101, 114, 97, 115, 101, 45, 112, 114, 111, 103, 114, 101, 115, 115, 47]
}

#[allow(clippy::indexing_slicing, reason = "The key covers the entire prefix.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> starts(key@, prefix@),
))]
pub(crate) fn has_prefix(key: &[u8], prefix: &[u8]) -> bool {
    if key.len() < prefix.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= prefix@.len() <= key@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] key@[j] == prefix@[j],
        decreases prefix@.len() - i,
    ))]
    while i < prefix.len() {
        if key[i] != prefix[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if starts(key@, data_bytes()) { Some(5usize) } else { None },
))]
pub(crate) fn after_data(key: &[u8]) -> Option<usize> {
    if has_prefix(key, &data_prefix()) { Some(5) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if starts(key@, progress_bytes()) { Some(15usize) } else { None },
))]
pub(crate) fn after_progress(key: &[u8]) -> Option<usize> {
    if has_prefix(key, &progress_prefix()) { Some(15) } else { None }
}

#[allow(clippy::indexing_slicing, reason = "The scan stops at the length of the key.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures first_slash(key@, out), out matches Some(i) ==> i < usize::MAX,
))]
pub(crate) fn separator(key: &[u8]) -> Option<usize> {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= key@.len(), component(key@, i as int),
        decreases key@.len() - i,
    ))]
    while i < key.len() {
        if key[i] == 47 { return Some(i); }
        i += 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(i) => i > 0 && first_slash(key@, Some((i - 1) as usize)),
        None => first_slash(key@, None),
    },
))]
pub(crate) fn after_domain(key: &[u8]) -> Option<usize> {
    match separator(key) {
        Some(end) => Some(end + 1),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if first_slash(key@, Some(32usize)) { Some(32usize) } else { None },
))]
pub(crate) fn owner_end(key: &[u8]) -> Option<usize> {
    match separator(key) {
        Some(32) => Some(32),
        Some(_) | None => None,
    }
}
