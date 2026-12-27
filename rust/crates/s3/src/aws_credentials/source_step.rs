//! Binding validated AWS key material to its public expiry and cache lifetime.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Keys<T> {
    pub(crate) access_key_id: T,
    pub(crate) secret_access_key: T,
    pub(crate) session_token: Option<T>,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Issued<T, L> {
    pub(crate) keys: Keys<T>,
    pub(crate) expires_at: Option<i64>,
    pub(crate) lifetime: L,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn material<T>(id: T, secret: T, token: Option<T>) -> Keys<T> {
    Keys { access_key_id: id, secret_access_key: secret, session_token: token }
}

pub(crate) open spec fn bound<T, L>(keys: Keys<T>, window: (Option<i64>, L)) -> Issued<T, L> {
    Issued { keys, expires_at: window.0, lifetime: window.1 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 60,
))]
pub(super) fn refresh_margin_secs() -> u64 {
    60
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == line, out.1 == column,
))]
pub(super) fn json_location(line: usize, column: usize) -> (usize, usize) {
    (line, column)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == id, out.1 == secret,
))]
pub(super) fn key_pair<T>(id: T, secret: T) -> (T, T) {
    (id, secret)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == material(pair.0, pair.1, token),
))]
pub(super) fn keys<T>(pair: (T, T), token: Option<T>) -> Keys<T> {
    Keys { access_key_id: pair.0, secret_access_key: pair.1, session_token: token }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if valid { Some(material(id, secret, token)) } else { None },
))]
pub(super) fn file_keys<T>(valid: bool, id: T, secret: T, token: Option<T>) -> Option<Keys<T>> {
    if valid { Some(keys(key_pair(id, secret), token)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(keys, window),
))]
pub(super) fn issue<T, L>(keys: Keys<T>, window: (Option<i64>, L)) -> Issued<T, L> {
    let (expires_at, lifetime) = window;
    Issued { keys, expires_at, lifetime }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(material(id, secret, token), window),
))]
pub(super) fn provider_issue<T, L>(id: T, secret: T, token: Option<T>, window: (Option<i64>, L)) -> Issued<T, L> {
    issue(keys(key_pair(id, secret), token), window)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match window { Some(w) => Some(bound(keys, w)), None => None },
))]
pub(super) fn file_issue<T, L>(keys: Keys<T>, window: Option<(Option<i64>, L)>) -> Option<Issued<T, L>> {
    match window { Some(w) => Some(issue(keys, w)), None => None }
}
