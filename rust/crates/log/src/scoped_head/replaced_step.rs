//! What an unsealed write replaces and the public tenure selected from each object.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Over<K, T> {
    Nothing(K),
    Unjudged(T),
    Judged(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same(database: bool, head: bool) -> bool { database && head }

pub open spec fn stamp(epoch: u64, seal: u64) -> (u64, u64) { (epoch, seal) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Over::Nothing(key),
))]
pub(super) fn nothing<T>(key: &str) -> Over<&str, T> {
    Over::Nothing(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Over::Unjudged(object),
))]
pub(super) fn unsealed<K, T>(object: T) -> Over<K, T> {
    Over::Unjudged(object)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match over {
        Over::Nothing(_) => None,
        Over::Unjudged(value) | Over::Judged(value) => Some(value),
    },
))]
pub(super) fn object<K, T>(over: Over<K, T>) -> Option<T> {
    match over {
        Over::Nothing(_) => None,
        Over::Unjudged(value) | Over::Judged(value) => Some(value),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Some((bytes, tag)) => Some((key, bytes, tag)),
        None => None,
    },
))]
pub(super) fn bind<K, B, T>(key: K, read: Option<(B, T)>) -> Option<(K, B, T)> {
    match read {
        Some((bytes, tag)) => Some((key, bytes, tag)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match selected {
        Some((bytes, pending)) => Some((bytes, pending is Some)),
        None => None,
    },
))]
pub(super) fn public_view<B, P>(selected: Option<(B, Option<P>)>) -> Option<(B, bool)> {
    match selected {
        Some((bytes, pending)) => Some((bytes, pending.is_some())),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match decoded {
        Some((head, epoch, _, _, seal)) => Some((head, epoch, seal)),
        None => None,
    },
))]
pub(super) fn header<H, C, B, V>(decoded: Option<(H, u64, C, B, V)>) -> Option<(H, u64, V)> {
    match decoded {
        Some((head, epoch, _, _, seal)) => Some((head, epoch, seal)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stamp(epoch, last_seal),
))]
pub(super) fn tenure(epoch: u64, last_seal: u64) -> (u64, u64) {
    (epoch, last_seal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same(database, head)),
))]
pub(super) fn same_head(database: bool, head: bool) -> bool {
    database && head
}
