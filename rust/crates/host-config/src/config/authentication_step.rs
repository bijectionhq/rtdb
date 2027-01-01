//! Local account methods and explicit grant admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum MembershipEdit {
    Grant { role: String, member: String },
    Revoke { role: String, member: String },
}

/// Preserve both names and the direction of a parsed membership change.
#[cfg_attr(not(any(test, feature = "role-sql")), allow(dead_code))]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        grant ==> out == (MembershipEdit::Grant { role, member }),
        !grant ==> out == (MembershipEdit::Revoke { role, member }),
))]
pub(super) fn membership_edit(grant: bool, role: String, member: String) -> MembershipEdit {
    if grant {
        MembershipEdit::Grant { role, member }
    } else {
        MembershipEdit::Revoke { role, member }
    }
}

pub(super) enum PasswordKind { Argon2id, BCrypt }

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
    ensures out <==> can_merge(named, blanket, wildcard),
))]
pub(super) fn disjoint(named: bool, blanket: bool, wildcard: bool) -> bool {
    !named && !blanket && !wildcard
}

/// A table-scoped reader cannot control or erase the database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (read && !control && !erase),
))]
pub(super) fn table_reader_step(read: bool, control: bool, erase: bool) -> bool {
    read && !control && !erase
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> !member || !role,
        out == Some(true) <==> member && role && grant,
        out == Some(false) <==> member && role && !grant,
))]
pub(super) fn membership(member: bool, role: bool, grant: bool) -> Option<bool> {
    if member && role { Some(grant) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if known { None } else { Some(name) },
))]
pub(super) fn unknown<T>(known: bool, name: T) -> Option<T> {
    if known { None } else { Some(name) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count != Some(0usize),
))]
pub(super) fn client_list(count: Option<usize>) -> bool {
    match count { Some(n) => n > 0, None => true }
}
