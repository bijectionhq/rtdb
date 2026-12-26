//! Forwarding through a shared identity port keeps the requested operation, key, chain and observation time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Issue<K> {
    Obtain(K),
    Renew(K),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn bound<K>(renewing: bool, key: K) -> Issue<K> {
    if renewing { Issue::Renew(key) } else { Issue::Obtain(key) }
}

pub(crate) open spec fn forwarded<K>(request: Issue<K>) -> (bool, K) {
    match request {
        Issue::Obtain(key) => (false, key),
        Issue::Renew(key) => (true, key),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Issue::Obtain(key),
))]
pub(crate) fn initial<K>(key: K) -> Issue<K> {
    Issue::Obtain(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Issue::Renew(key),
))]
pub(crate) fn renewal<K>(key: K) -> Issue<K> {
    Issue::Renew(key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(renewing, key),
))]
pub(crate) fn bind<K>(renewing: bool, key: K) -> Issue<K> {
    if renewing { renewal(key) } else { initial(key) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(false, key),
))]
pub(crate) fn obtain_request<K>(key: K) -> Issue<K> {
    bind(false, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bound(true, key),
))]
pub(crate) fn renew_request<K>(key: K) -> Issue<K> {
    bind(true, key)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == forwarded(request),
))]
pub(crate) fn dispatch<K>(request: Issue<K>) -> (bool, K) {
    match request {
        Issue::Obtain(key) => (false, key),
        Issue::Renew(key) => (true, key),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == chain@,
))]
pub(crate) fn presented<C>(chain: &[C]) -> &[C] {
    chain
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == chain@, out.1 == now,
))]
pub(crate) fn verification<C, T>(chain: &[C], now: T) -> (&[C], T) {
    (presented(chain), now)
}
