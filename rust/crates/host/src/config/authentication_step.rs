//! Local account methods, role membership edits and explicit grant admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum PasswordKind { Argon2id, BCrypt }

pub(super) enum Membership { Add, Remove }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn explicit_only(flag: Option<bool>) -> bool { flag == Some(true) }

pub open spec fn can_merge(named: bool, blanket: bool, wildcard: bool) -> bool {
    !(named || blanket || wildcard)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!device && !client),
))]
pub(super) fn local_method(device: bool, client: bool) -> bool {
    !device && !client
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if argon { Some(PasswordKind::Argon2id) } else if bcrypt { Some(PasswordKind::BCrypt) } else { None },
))]
pub(super) fn password_kind(argon: bool, bcrypt: bool) -> Option<PasswordKind> {
    if argon { Some(PasswordKind::Argon2id) } else if bcrypt { Some(PasswordKind::BCrypt) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if targeted { None } else if grant { Some(Membership::Add) } else { Some(Membership::Remove) },
))]
pub(super) fn role_edit(grant: bool, targeted: bool) -> Option<Membership> {
    if targeted { None } else if grant { Some(Membership::Add) } else { Some(Membership::Remove) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> can_merge(named, blanket, wildcard),
))]
pub(super) fn disjoint(named: bool, blanket: bool, wildcard: bool) -> bool {
    !named && !blanket && !wildcard
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> explicit_only(flag),
))]
pub(super) fn enabled(flag: Option<bool>) -> bool {
    match flag {
        Some(value) => value,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes > 0,
))]
pub(super) fn valid_label(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if held { Some(right) } else { None },
))]
pub(super) fn held_right<T>(held: bool, right: T) -> Option<T> {
    if held { Some(right) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (administrators > 0 || creators > 0),
))]
pub(super) fn database_admin_enabled(administrators: usize, creators: usize) -> bool {
    administrators != 0 || creators != 0
}
