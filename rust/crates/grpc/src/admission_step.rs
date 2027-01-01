//! What each route asks of the connection, the places and the memory of a call before its handler has it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How admission treats one RPC path.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// A call that needs no connection credential. Its handler either reads public material or forwards a statement
    /// that carries its own authority. It uses the ordinary concurrent-call limit.
    Public,
    /// A question that a node of this pool asks about a family member. The delegation that the pool signed is its authority.
    FamilyMember,
    /// A call a direct client makes, under the concurrent-call limit.
    Ordinary,
    /// A data read, which a pool member may also relay on its client's behalf.
    Read,
    /// A writer call, which a pool member may also relay on its client's behalf.
    Writer,
    /// A change feed that verifies cross-pool owner scope and placement in its handler.
    /// A pool member may also use the existing same-pool writer relay.
    OwnerChanges,
    /// A long-lived watch session: a direct keyed TLS connection only, charged to the bounded watch memory scope and
    /// outside the concurrent-call limit.
    Watch,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AdmissionPath {
    Admit(Route),
    PassThrough,
}

/// Only paths outside the service's route table bypass admission.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        AdmissionPath::Admit(route) => declared == Some(route),
        AdmissionPath::PassThrough => declared is None,
    },
))]
pub(super) fn admission_path(declared: Option<Route>) -> AdmissionPath {
    match declared {
        Some(route) => AdmissionPath::Admit(route),
        None => AdmissionPath::PassThrough,
    }
}

/// When a call takes its place among the concurrent calls.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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

pub(crate) open spec fn seated(route: Route) -> Seat {
    if route is Watch { Seat::Watch } else if route is Public || route is FamilyMember { Seat::Now } else { Seat::AfterLogin }
}

pub(crate) open spec fn capped(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ConnectionRefusal {
    Stopping,
    Missing,
}

/// Shutdown takes precedence even when the request arrived without connection evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if stopping { Err(ConnectionRefusal::Stopping) } else {
        match origin {
            Some(accepted) => Ok(accepted),
            None => Err(ConnectionRefusal::Missing),
        }
    },
))]
pub(super) fn accepted_origin<T>(stopping: bool, origin: Option<T>) -> Result<T, ConnectionRefusal> {
    if stopping {
        return Err(ConnectionRefusal::Stopping);
    }
    match origin {
        Some(accepted) => Ok(accepted),
        None => Err(ConnectionRefusal::Missing),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct MissingAdmission;

/// Each handler requires its own admission type in the request extensions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Ok(call) => extension == Some(call),
        Err(_) => extension is None,
    },
))]
pub(super) fn require_admission<T>(extension: Option<T>) -> Result<T, MissingAdmission> {
    match extension {
        Some(call) => Ok(call),
        None => Err(MissingAdmission),
    }
}

/// A principal's decoder takes precedence over a public one.
/// Only a request without either admission needs an independent budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if caller is Some { caller } else { public },
))]
pub(super) fn decoder_for<T>(caller: Option<T>, public: Option<T>) -> Option<T> {
    match caller {
        Some(decoder) => Some(decoder),
        None => public,
    }
}

/// Only the owner change feed checks the scope of a client from another pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (cross_pool && !(route is OwnerChanges)),
))]
pub(super) fn cross_pool_refused(route: Route, cross_pool: bool) -> bool {
    match route {
        Route::OwnerChanges => false,
        Route::Public | Route::FamilyMember | Route::Ordinary | Route::Read | Route::Writer | Route::Watch => cross_pool,
    }
}

/// Whether a peer relay may not carry a call of `route`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (relayed && !relayed_route(route)),
))]
pub(crate) fn relay_refused(route: Route, relayed: bool) -> bool {
    match route {
        Route::Read | Route::Writer | Route::OwnerChanges | Route::FamilyMember => false,
        Route::Public | Route::Ordinary | Route::Watch => relayed,
    }
}

/// Whether a family exchange arrived from anyone but a member of this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (route is FamilyMember && !relayed),
))]
pub(crate) fn stray_member(route: Route, relayed: bool) -> bool {
    match route {
        Route::FamilyMember => !relayed,
        Route::Public | Route::Ordinary | Route::Read | Route::Writer
            | Route::OwnerChanges | Route::Watch => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> route is Watch,
))]
pub(crate) fn is_watch(route: Route) -> bool {
    match route {
        Route::Watch => true,
        Route::Public | Route::FamilyMember | Route::Ordinary | Route::Read
            | Route::Writer | Route::OwnerChanges => false,
    }
}

/// Whether anyone at all may call `route`, so that no share of an actor holds its calls back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> route is Public,
))]
pub(crate) fn is_stranger(route: Route) -> bool {
    match route {
        Route::Public => true,
        Route::FamilyMember | Route::Ordinary | Route::Read | Route::Writer | Route::OwnerChanges
            | Route::Watch => false,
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
    ensures out == seated(route),
))]
pub(crate) fn seat(route: Route) -> Seat {
    match route {
        Route::Watch => Seat::Watch,
        Route::Public | Route::FamilyMember => Seat::Now,
        Route::Ordinary | Route::Read | Route::Writer | Route::OwnerChanges => Seat::AfterLogin,
    }
}

/// A capacity check before login reserves nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> available > 0,
))]
pub(crate) fn has_capacity(available: usize) -> bool {
    available != 0
}

/// A forward or isolated-watch marker makes the gateway responsible for the answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (marker is Some && marker != Some((false, false))),
))]
pub(crate) fn routes_answers(marker: Option<(bool, bool)>) -> bool {
    match marker {
        Some((forward, isolated_watch)) => forward || isolated_watch,
        None => false,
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
#[allow(dead_code)]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!bearers && one_account),
))]
pub(crate) fn one_actor(bearers: bool, one_account: bool) -> bool {
    !bearers && one_account
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_undeclared_paths_bypass_admission() {
        assert!(matches!(admission_path(None), AdmissionPath::PassThrough));
        for route in [Route::Public, Route::FamilyMember, Route::Ordinary, Route::Read, Route::Writer, Route::OwnerChanges, Route::Watch] {
            assert!(matches!(admission_path(Some(route)), AdmissionPath::Admit(actual) if actual == route));
        }
    }

    #[test]
    fn a_stopping_listener_refuses_even_an_accepted_connection() {
        for origin in [None, Some(7)] {
            assert!(matches!(accepted_origin(true, origin), Err(ConnectionRefusal::Stopping)));
        }
        assert!(matches!(accepted_origin(false, None::<u8>), Err(ConnectionRefusal::Missing)));
        assert!(matches!(accepted_origin(false, Some(7)), Ok(7)));
    }

    #[test]
    fn a_handler_receives_the_exact_admission_or_a_wiring_error() {
        assert!(matches!(require_admission(Some(7)), Ok(7)));
        assert!(matches!(require_admission::<u8>(None), Err(MissingAdmission)));
    }

    #[test]
    fn only_a_call_without_an_admission_needs_a_separate_decoder() {
        assert_eq!(decoder_for(Some(1), Some(2)), Some(1));
        assert_eq!(decoder_for(Some(1), None), Some(1));
        assert_eq!(decoder_for(None, Some(2)), Some(2));
        assert_eq!(decoder_for::<u8>(None, None), None);
    }

    #[test]
    fn only_owner_changes_can_carry_another_pools_client() {
        assert!(!cross_pool_refused(Route::OwnerChanges, true));
        assert!(!cross_pool_refused(Route::OwnerChanges, false));
        for route in [Route::Public, Route::FamilyMember, Route::Ordinary, Route::Read, Route::Writer, Route::Watch] {
            assert!(cross_pool_refused(route, true));
            assert!(!cross_pool_refused(route, false));
        }
    }

    #[test]
    fn only_a_watch_skips_the_concurrent_call_limit() {
        assert!(matches!(seat(Route::Watch), Seat::Watch));
        for route in [Route::FamilyMember, Route::Public] {
            assert!(matches!(seat(route), Seat::Now));
        }
        for route in [Route::Ordinary, Route::Read, Route::Writer, Route::OwnerChanges] {
            assert!(matches!(seat(route), Seat::AfterLogin));
        }
        assert!(!has_capacity(0));
        assert!(has_capacity(1));
    }

    #[test]
    fn either_forwarding_marker_routes_answers() {
        assert!(!routes_answers(None));
        assert!(!routes_answers(Some((false, false))));
        assert!(routes_answers(Some((true, false))));
        assert!(routes_answers(Some((false, true))));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cross && !(route is OwnerChanges)) || (route is FamilyMember && !relayed),
))]
pub(super) fn wrong_origin(route: Route, cross: bool, relayed: bool) -> bool {
    cross_pool_refused(route, cross) || stray_member(route, relayed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> seat is AfterLogin))]
pub(super) fn needs_share(seat: Seat) -> bool {
    matches!(seat, Seat::AfterLogin)
}
