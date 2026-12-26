//! Keeper certificate scope, setup refusals and replication transport ownership.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Missing { Cell, Clock, Zones }
pub(crate) enum Plan<T> { Connect(T), Local(T) }
pub(crate) enum Tier { Invalid, Unavailable }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn agrees(left: Seq<u8>, right: Seq<u8>) -> bool {
    left =~= right
}

pub open spec fn in_scope(cert: Option<&[u8]>, home: Seq<u8>) -> bool {
    match cert { Some(name) => agrees(name@, home), None => false }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> cert == home,
))]
pub(crate) fn same_length(cert: usize, home: usize) -> bool {
    cert == home
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cert.len() == home.len(),
    ensures out == agrees(cert@, home@),
))]
pub(crate) fn equal_names(cert: &[u8], home: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= cert.len(), cert.len() == home.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] cert@[j] == home@[j],
        decreases cert.len() - i,
    ))]
    while i < cert.len() {
        if cert[i] != home[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees(cert@, home@),
))]
pub(crate) fn domain_matches(cert: &[u8], home: &[u8]) -> bool {
    if !same_length(cert.len(), home.len()) { return false; }
    equal_names(cert, home)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == in_scope(cert, home@),
))]
pub(crate) fn scope_matches(cert: Option<&[u8]>, home: &[u8]) -> bool {
    match cert {
        Some(name) => domain_matches(name, home),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (value matches Some(v) ==> out == Ok(v)),
        (value is None ==> out == Err(missing)),
))]
pub(crate) fn required<T>(value: Option<T>, missing: Missing) -> Result<T, Missing> {
    match value { Some(v) => Ok(v), None => Err(missing) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if standard { Plan::Connect(identity) } else { Plan::Local(identity) },
))]
pub(crate) fn transport_plan<T>(standard: bool, identity: T) -> Plan<T> {
    if standard { Plan::Connect(identity) } else { Plan::Local(identity) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (boundary, Some(transport)),
))]
pub(crate) fn renewable<B, T>(boundary: B, transport: T) -> (B, Option<T>) {
    (boundary, Some(transport))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Invalid <==> invalid_input,
))]
pub(crate) fn tier_failure(invalid_input: bool) -> Tier {
    if invalid_input { Tier::Invalid } else { Tier::Unavailable }
}
