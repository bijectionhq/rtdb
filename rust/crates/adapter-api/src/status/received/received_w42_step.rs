//! A known refusal or detail takes precedence over its less specific description.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn resolved<T>(known: Option<T>, general: T) -> T {
    match known {
        Some(detail) => detail,
        None => general,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == resolved(known, general)))]
pub(super) fn resolve<T>(known: Option<T>, general: T) -> T {
    match known {
        Some(specific) => specific,
        None => general,
    }
}
