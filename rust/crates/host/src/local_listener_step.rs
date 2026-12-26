//! Borrowing advertised addresses and handing each bound service to one accept loop.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Grpc<S, D, R> {
    Shared(S),
    Dedicated(D, R),
}

pub(super) struct Bound<L, A, S, M, R> {
    pub(super) listener: L,
    pub(super) address: A,
    pub(super) service: S,
    pub(super) connections: usize,
    pub(super) metrics: M,
    pub(super) _registration: R,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn slots(present: bool) -> usize { if present { 1 } else { 0 } }

pub open spec fn count(pgwire: bool, grpc: bool) -> int {
    slots(pgwire) + slots(grpc)
}

pub open spec fn advertised<T>(shared: Option<T>, dedicated: Option<T>) -> Option<T> {
    match shared { Some(address) => Some(address), None => dedicated }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match bound {
        Some(socket) => Some(&socket.address),
        None => None,
    },
))]
pub(super) fn bound_address<L, A, S, M, R>(bound: Option<&Bound<L, A, S, M, R>>) -> Option<&A> {
    match bound {
        Some(socket) => Some(&socket.address),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match grpc {
        Some(Grpc::Shared(service)) => Some(service),
        Some(Grpc::Dedicated(_, _)) | None => None,
    },
))]
pub(super) fn shared<S, D, R>(grpc: Option<&Grpc<S, D, R>>) -> Option<&S> {
    match grpc {
        Some(Grpc::Shared(service)) => Some(service),
        Some(Grpc::Dedicated(_, _)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match grpc {
        Some(Grpc::Dedicated(workers, _)) => Some(workers),
        Some(Grpc::Shared(_)) | None => None,
    },
))]
pub(super) fn dedicated<S, D, R>(grpc: Option<&Grpc<S, D, R>>) -> Option<&D> {
    match grpc {
        Some(Grpc::Dedicated(workers, _)) => Some(workers),
        Some(Grpc::Shared(_)) | None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advertised(shared, dedicated),
))]
pub(super) fn grpc_address<T>(shared: Option<T>, dedicated: Option<T>) -> Option<T> {
    match shared {
        Some(address) => Some(address),
        None => dedicated,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match grpc {
        Some(Grpc::Shared(service)) => (Some(service), None),
        Some(Grpc::Dedicated(workers, registration)) => (None, Some((workers, registration))),
        None => (None, None),
    },
))]
pub(super) fn services<S, D, R>(grpc: Option<Grpc<S, D, R>>) -> (Option<S>, Option<(D, R)>) {
    match grpc {
        Some(Grpc::Shared(service)) => (Some(service), None),
        Some(Grpc::Dedicated(workers, registration)) => (None, Some((workers, registration))),
        None => (None, None),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == slots(present), out <= 1,
))]
pub(super) fn loop_slots(present: bool) -> usize {
    if present { 1 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count(pgwire, grpc), out <= 2,
))]
pub(super) fn loop_count(pgwire: bool, grpc: bool) -> usize {
    loop_slots(pgwire) + loop_slots(grpc)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == pgwire, out@[1] == shared, out@[2] == dedicated,
))]
pub(super) fn ordered<T>(pgwire: Option<T>, shared: Option<T>, dedicated: Option<T>) -> [Option<T>; 3] {
    [pgwire, shared, dedicated]
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn dedicated_workers_keep_their_registration() {
    let grpc = Grpc::<u8, _, _>::Dedicated(12, 9);
    assert_eq!(dedicated(Some(&grpc)), Some(&12));
    assert_eq!(shared(Some(&grpc)), None);
    assert_eq!(services(Some(grpc)), (None, Some((12, 9))));
}
