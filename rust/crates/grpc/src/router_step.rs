//! Which service and which Flight method the path of a call names, and what the method may do.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A Flight method that prepares, runs or reads a statement.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Method {
    GetFlightInfo,
    GetSchema,
    DoGet,
    DoPut,
    DoAction,
    /// Any other name, or none.
    Other,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The name between the first two slashes of a path ends at `end`.
pub(crate) open spec fn ends_service(path: Seq<u8>, end: int) -> bool {
    &&& 1 <= end < path.len()
    &&& path[0] == 47
    &&& path[end] == 47
    &&& forall|i: int| 1 <= i < end ==> #[trigger] path[i] != 47
}

/// The name behind the last slash of a path starts at `start`.
pub(crate) open spec fn starts_method(path: Seq<u8>, start: int) -> bool {
    &&& 1 <= start <= path.len()
    &&& path[start - 1] == 47
    &&& forall|i: int| start <= i < path.len() ==> #[trigger] path[i] != 47
}

/// The first matching entry of the five statement methods determines the effects of a call.
pub(super) open spec fn named(name: Seq<u8>, methods: Seq<&[u8]>) -> Method
    recommends methods.len() == 5,
{
    if name == methods[0]@ { Method::GetFlightInfo }
    else if name == methods[1]@ { Method::GetSchema }
    else if name == methods[2]@ { Method::DoGet }
    else if name == methods[3]@ { Method::DoPut }
    else if name == methods[4]@ { Method::DoAction }
    else { Method::Other }
}

pub(crate) open spec fn statement(method: Method) -> bool { !(method is Other) }

/// An upload or an action.
pub(crate) open spec fn writes(method: Method) -> bool { method is DoPut || method is DoAction }

}

/// A directory request needs a transport extension before any routing header is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (directory && (*ingress) is None),
))]
pub(super) fn missing_ingress<T>(directory: bool, ingress: &Option<T>) -> bool {
    directory && ingress.is_none()
}

/// Only paths with an owner feature can carry a distinct authorizing pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((*authorized_pool) is Some && feature is None),
))]
pub(super) fn cross_pool_path_refused<P, F>(authorized_pool: &Option<P>, feature: Option<F>) -> bool {
    authorized_pool.is_some() && feature.is_none()
}

/// Where the service of a path ends, which starts behind its first slash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(end) ==> ends_service(path@, end as int),
    out is None ==> forall|end: int| !ends_service(path@, end),
))]
pub(crate) fn service_end(path: &[u8]) -> Option<usize> {
    if path.len() == 0 || path[0] != 47 {
        return None;
    }
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at <= path@.len(),
            path@[0] == 47,
            forall|i: int| 1 <= i < at ==> #[trigger] path@[i] != 47,
        decreases path@.len() - at,
    ))]
    while at < path.len() {
        if path[at] == 47 {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// Where the method of a path starts. None for a path without a slash.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(start) ==> starts_method(path@, start as int),
    out is None ==> forall|i: int| 0 <= i < path@.len() ==> #[trigger] path@[i] != 47,
))]
pub(crate) fn method_start(path: &[u8]) -> Option<usize> {
    let mut at = path.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= path@.len(),
            forall|i: int| at <= i < path@.len() ==> #[trigger] path@[i] != 47,
        decreases at,
    ))]
    while at > 0 {
        if path[at - 1] == 47 {
            return Some(at);
        }
        at -= 1;
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one@ == other@))]
pub(crate) fn same_name(one: &[u8], other: &[u8]) -> bool {
    if one.len() != other.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= one@.len(),
            one@.len() == other@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] one@[i] == other@[i],
        decreases one@.len() - at,
    ))]
    while at < one.len() {
        if one[at] != other[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(one@[at as int] != other@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(one@ =~= other@); }
    true
}

/// The first of `names` that is `name`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(at) ==> at < names@.len() && names@[at as int]@ == name@
        && forall|i: int| 0 <= i < at ==> (#[trigger] names@[i])@ != name@,
    out is None ==> forall|i: int| 0 <= i < names@.len() ==> (#[trigger] names@[i])@ != name@,
))]
pub(crate) fn position(name: &[u8], names: &[&[u8]]) -> Option<usize> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= names@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] names@[i])@ != name@,
        decreases names@.len() - at,
    ))]
    while at < names.len() {
        if same_name(names[at], name) {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// The method at a place of the list of statement methods, which has the order of [`Method`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is GetFlightInfo <==> place == Some(0usize),
    out is GetSchema <==> place == Some(1usize),
    out is DoGet <==> place == Some(2usize),
    out is DoPut <==> place == Some(3usize),
    out is DoAction <==> place == Some(4usize),
))]
pub(crate) fn method_at(place: Option<usize>) -> Method {
    match place {
        Some(0) => Method::GetFlightInfo,
        Some(1) => Method::GetSchema,
        Some(2) => Method::DoGet,
        Some(3) => Method::DoPut,
        Some(4) => Method::DoAction,
        _ => Method::Other,
    }
}

/// Only the segment after the last slash names a method.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Other && forall|i: int| 0 <= i < path@.len() ==> #[trigger] path@[i] != 47)
        || (exists|start: int| #[trigger] starts_method(path@, start)
            && out == named(path@.subrange(start, path@.len() as int), methods@)),
))]
pub(super) fn flight_method(path: &[u8], methods: &[&[u8]; 5]) -> Method {
    let Some(start) = method_start(path) else { return Method::Other };
    let name = path.split_at(start).1;
    let place = position(name, methods.as_slice());
    let method = method_at(place);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(name@ == path@.subrange(start as int, path@.len() as int));
        assert(method == named(name@, methods@));
        assert(starts_method(path@, start as int));
    }
    method
}

/// Whether a method prepares, runs or reads a statement.
#[allow(dead_code)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> statement(method)))]
pub(crate) fn is_statement(method: Method) -> bool {
    !matches!(method, Method::Other)
}

/// Whether a method may have written once its handler had the request.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> writes(method)))]
pub(crate) fn may_write(method: Method) -> bool {
    matches!(method, Method::DoPut | Method::DoAction)
}

/// The statement time of the node for a call, which limits only a statement.
#[allow(dead_code)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if statement { limit } else { None }))]
pub(crate) fn statement_limit<T>(limit: Option<T>, statement: bool) -> Option<T> {
    if statement { limit } else { None }
}
