#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const STORE_SCHEMA: &'static str = "store";
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const STORE_RELATION: &'static str = "entries";

pub enum StoreEffectScope<'a> {
    Write(&'a str),
    Erase(Option<&'a str>),
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn selects_root(scope: StoreEffectScope, main: &str) -> bool {
        match scope {
            StoreEffectScope::Write(branch) | StoreEffectScope::Erase(Some(branch)) => branch@ == main@,
            StoreEffectScope::Erase(None) => true,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if selects_root(scope, main) && schema@ == STORE_SCHEMA@ && relation@ == STORE_RELATION@ {
        key
    } else {
        None
    },
))]
pub(super) fn select<'a>(
    scope: StoreEffectScope<'_>, main: &str, schema: &str, relation: &str, key: Option<&'a [u8]>,
) -> Option<&'a [u8]> {
    let selected = match scope {
        StoreEffectScope::Write(branch) | StoreEffectScope::Erase(Some(branch)) => branch == main,
        StoreEffectScope::Erase(None) => true,
    };
    if selected && schema == STORE_SCHEMA && relation == STORE_RELATION {
        key
    } else {
        None
    }
}
