//! What each route asks of the connection, the places and the memory of a call before its handler has it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How admission treats one RPC path.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Route {
    /// A call that needs no connection credential. Its handler either reads public material or forwards a statement
    /// that carries its own authority. It uses the ordinary concurrent-call limit.
    Public,
    /// A signed same-pool exchange or a client-authenticated family member exchange.
    FamilyMember,
    /// A private ingress probe of the target listener's family relay feature.
    FamilyRelayCapabilities,
    /// A call a direct client makes, under the concurrent-call limit.
    Ordinary,
    /// A data read, which a pool member may also relay on its client's behalf.
    Read,
    /// A writer call, which a pool member may also relay on its client's behalf.
    Writer,
    /// A live change feed that verifies cross-pool owner scope and placement in its handler.
    /// A pool member may also use the existing same-pool writer relay.
    OwnerChanges,
    /// A sealed change feed that verifies cross-pool owner scope and placement in its handler.
    OwnerSealedChanges,
    /// A long-lived watch session: a direct keyed TLS connection only, charged to the bounded watch memory scope and
    /// outside the concurrent-call limit.
    Watch,
}

/// When a call takes its place among the concurrent calls.
#[derive(Clone, Copy)]
pub(crate) enum Seat {
    /// Never: a watch session is bounded by its own memory scope.
    Watch,
    /// Before anything is read, as nobody logs in.
    Now,
    /// Once its caller is known.
    AfterLogin,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn relayed_route(route: Route) -> bool {
    route is Read || route is Writer || route is OwnerChanges || route is FamilyMember
}

pub(crate) open spec fn seated(route: Route, public: bool) -> Seat {
    if route is Watch { Seat::Watch } else if public { Seat::Now } else { Seat::AfterLogin }
}

pub(crate) open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}
}

/// Whether a peer relay may not carry a call of `route`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (relayed && !relayed_route(route)),
))]
pub(crate) fn relay_refused(route: Route, relayed: bool) -> bool {
    match route {
        Route::Read | Route::Writer | Route::OwnerChanges | Route::FamilyMember => false,
        Route::Public | Route::FamilyRelayCapabilities | Route::Ordinary | Route::OwnerSealedChanges | Route::Watch => relayed,
    }
}

/// Whether a family exchange arrived neither from a member of this pool nor under a certificate of another.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (route is FamilyMember && !relayed && !pooled),
))]
pub(crate) fn stray_member(route: Route, relayed: bool, pooled: bool) -> bool {
    match route {
        Route::FamilyMember => !relayed && !pooled,
        Route::Public | Route::FamilyRelayCapabilities | Route::Ordinary | Route::Read | Route::Writer
            | Route::OwnerChanges | Route::OwnerSealedChanges | Route::Watch => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> route is Watch,
))]
pub(crate) fn is_watch(route: Route) -> bool {
    match route {
        Route::Watch => true,
        Route::Public | Route::FamilyMember | Route::FamilyRelayCapabilities | Route::Ordinary | Route::Read
            | Route::Writer | Route::OwnerChanges | Route::OwnerSealedChanges => false,
    }
}

/// Whether anyone at all may call `route`, so that no share of an actor holds its calls back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (route is Public || route is FamilyRelayCapabilities),
))]
pub(crate) fn is_stranger(route: Route) -> bool {
    match route {
        Route::Public | Route::FamilyRelayCapabilities => true,
        Route::FamilyMember | Route::Ordinary | Route::Read | Route::Writer | Route::OwnerChanges
            | Route::OwnerSealedChanges | Route::Watch => false,
    }
}

/// A watch session needs the key of its own client on this very connection.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (keyed && !relayed && !routed),
))]
pub(crate) fn watch_refused(keyed: bool, relayed: bool, routed: bool) -> bool {
    !keyed || relayed || routed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == seated(route, public),
))]
pub(crate) fn seat(route: Route, public: bool) -> Seat {
    if is_watch(route) {
        Seat::Watch
    } else if public {
        Seat::Now
    } else {
        Seat::AfterLogin
    }
}

/// A quarter of all places, rounded up, so that a listener with any place has one for a call without a caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures total <= 4 * out, 4 * out < total + 4,
))]
pub(crate) fn nameless_places(total: usize) -> usize {
    if total % 4 == 0 { total / 4 } else { total / 4 + 1 }
}

/// The bytes that `bytes` and one more header are charged: 16 for each byte of its name and value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(bytes + 16 * (name + value)),
))]
pub(crate) fn header_bytes(bytes: usize, name: usize, value: usize) -> usize {
    let room = (usize::MAX - bytes) / 16;
    if name > room || value > room - name { usize::MAX } else { bytes + (name + value) * 16 }
}

/// Whether one actor has every place, as no other can log in.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!chains && one_account),
))]
pub(crate) fn one_actor(chains: bool, one_account: bool) -> bool {
    !chains && one_account
}
