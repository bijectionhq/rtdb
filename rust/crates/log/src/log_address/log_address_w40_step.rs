//! The names of the groups of a storage domain that hold no database.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The groups of a storage domain that hold no database. A data pool can have neither name.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ServicePool {
    Control,
    Ingress,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn service_name(pool: ServicePool) -> Seq<char> {
    match pool {
        ServicePool::Control => "control"@,
        ServicePool::Ingress => "ingress"@,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == service_name(pool)))]
pub(super) fn name_of(pool: ServicePool) -> &'static str {
    match pool {
        ServicePool::Control => "control",
        ServicePool::Ingress => "ingress",
    }
}
