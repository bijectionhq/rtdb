//! A coordinator keeps its configured fan-out, even when it has no endpoints.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const SINGLE_SLICE: u32 = 1;

pub(super) struct Routing<T> {
    pub(super) stateless: bool,
    pub(super) parallel_slices: u32,
    pub(super) endpoints: T,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn plan<T>(coordinator: Option<(u32, T)>, empty: T) -> Routing<T> {
    match coordinator {
        Some((count, targets)) => Routing { stateless: false, parallel_slices: count, endpoints: targets },
        None => Routing { stateless: true, parallel_slices: 1, endpoints: empty },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires empty@.len() == 0,
    ensures
        out == plan(coordinator, empty),
        out.stateless ==> out.endpoints@.len() == 0 && out.parallel_slices == 1,
))]
pub(super) fn resolve<'a, T>(coordinator: Option<(u32, &'a [T])>, empty: &'a [T]) -> Routing<&'a [T]> {
    match coordinator {
        Some((parallel_slices, endpoints)) => Routing { stateless: false, parallel_slices, endpoints },
        None => Routing { stateless: true, parallel_slices: SINGLE_SLICE, endpoints: empty },
    }
}
