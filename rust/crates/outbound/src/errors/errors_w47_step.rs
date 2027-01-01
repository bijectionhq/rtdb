//! Which transport failures permit the caller to treat the provider as unavailable.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Failure {
    Denied,
    Tls,
    Invalid,
    TooLarge,
    Grpc,
    Timeout,
    Transport,
}

pub(super) enum Report {
    Egress,
    Tls,
    Http,
    Unavailable,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn transient(failure: Failure) -> bool {
    failure is Grpc || failure is Timeout || failure is Transport
}

pub(super) open spec fn reported(failure: Failure) -> Report {
    if transient(failure) { Report::Unavailable }
    else if failure is Denied { Report::Egress }
    else if failure is Tls { Report::Tls }
    else { Report::Http }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reported(failure),
))]
pub(super) fn classify(failure: Failure) -> Report {
    match failure {
        Failure::Denied => Report::Egress,
        Failure::Tls => Report::Tls,
        Failure::Invalid | Failure::TooLarge => Report::Http,
        Failure::Grpc | Failure::Timeout | Failure::Transport => Report::Unavailable,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Grpc <==> grpc,
    out is Timeout <==> !grpc && timeout,
    out is Transport <==> !grpc && !timeout,
))]
pub(super) fn service_failure(grpc: bool, timeout: bool) -> Failure {
    if grpc { Failure::Grpc } else if timeout { Failure::Timeout } else { Failure::Transport }
}
