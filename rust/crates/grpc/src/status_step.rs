//! Classification of gRPC wire numbers and preservation of native error details.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Request { Incorrect, Unsupported, NotFound }
pub(crate) enum Access { Unauthenticated, Forbidden }
pub(crate) enum Service { Conflict, Busy, Unavailable }
pub(crate) enum End { Deadline, Cancelled, Unknown, Fault }

pub(crate) enum Failure {
    Request(Request),
    Access(Access),
    Service(Service),
    End(End),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bad_input(code: i32) -> bool { code == 3 || code == 11 }

pub open spec fn collision(code: i32) -> bool { code == 10 || code == 6 }

pub(crate) open spec fn request_kind(code: i32) -> Option<Request> {
    if bad_input(code) { Some(Request::Incorrect) }
    else if code == 12 { Some(Request::Unsupported) }
    else if code == 5 { Some(Request::NotFound) }
    else { None }
}

pub(crate) open spec fn access_kind(code: i32) -> Option<Access> {
    if code == 16 { Some(Access::Unauthenticated) }
    else if code == 7 { Some(Access::Forbidden) }
    else { None }
}

pub(crate) open spec fn service_kind(code: i32) -> Option<Service> {
    if collision(code) { Some(Service::Conflict) }
    else if code == 8 { Some(Service::Busy) }
    else if code == 14 { Some(Service::Unavailable) }
    else { None }
}

pub(crate) open spec fn end_kind(code: i32) -> End {
    if code == 4 { End::Deadline }
    else if code == 1 { End::Cancelled }
    else if code == 2 { End::Unknown }
    else { End::Fault }
}

pub(crate) open spec fn kind(code: i32) -> Failure {
    match request_kind(code) {
        Some(r) => Failure::Request(r),
        None => match access_kind(code) {
            Some(a) => Failure::Access(a),
            None => match service_kind(code) {
                Some(s) => Failure::Service(s),
                None => Failure::End(end_kind(code)),
            },
        },
    }
}

pub open spec fn foreign(native: bool, code: i32) -> Option<i32> {
    if native { None } else { Some(code) }
}

pub open spec fn contextual(continues: bool, native: bool) -> bool {
    continues && native
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bad_input(code),
))]
pub(crate) fn incorrect(code: i32) -> bool {
    code == 3 || code == 11
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == collision(code),
))]
pub(crate) fn conflict(code: i32) -> bool {
    code == 10 || code == 6
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == request_kind(code),
))]
pub(crate) fn request(code: i32) -> Option<Request> {
    if incorrect(code) { Some(Request::Incorrect) }
    else if code == 12 { Some(Request::Unsupported) }
    else if code == 5 { Some(Request::NotFound) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == access_kind(code),
))]
pub(crate) fn access(code: i32) -> Option<Access> {
    if code == 16 { Some(Access::Unauthenticated) }
    else if code == 7 { Some(Access::Forbidden) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == service_kind(code),
))]
pub(crate) fn service(code: i32) -> Option<Service> {
    if conflict(code) { Some(Service::Conflict) }
    else if code == 8 { Some(Service::Busy) }
    else if code == 14 { Some(Service::Unavailable) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == end_kind(code),
))]
pub(crate) fn end(code: i32) -> End {
    if code == 4 { End::Deadline }
    else if code == 1 { End::Cancelled }
    else if code == 2 { End::Unknown }
    else { End::Fault }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kind(code),
))]
pub(crate) fn classify(code: i32) -> Failure {
    if let Some(r) = request(code) { return Failure::Request(r); }
    if let Some(a) = access(code) { return Failure::Access(a); }
    if let Some(s) = service(code) { return Failure::Service(s); }
    Failure::End(end(code))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == foreign(native, code),
))]
pub(crate) fn unmapped(native: bool, code: i32) -> Option<i32> {
    if native { None } else { Some(code) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == contextual(continues, native),
))]
pub(crate) fn page_context(continues: bool, native: bool) -> bool {
    continues && native
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if not_applied { None } else { Some(!native) },
))]
pub(crate) fn write_action(not_applied: bool, native: bool) -> Option<bool> {
    if not_applied { None } else { Some(!native) }
}
