//! What the session and catalog inquiries answer for a missing, null or unknown argument.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an inquiry about a setting answers.
#[derive(Clone, Copy)]
pub enum Setting {
    /// The value of the setting.
    Value,
    /// Nothing knows the setting, and the caller asked for null then.
    Null,
    /// Nothing knows the setting.
    Unsupported,
}

/// What names the relation of an inquiry.
#[derive(Clone, Copy)]
pub enum Named {
    /// The id of a relation.
    Id(i32),
    /// Null, for which the answer is null.
    Null,
    /// No value that an id can be.
    Mistyped,
}

/// How an inquiry about a privilege names what it asks.
#[derive(Clone, Copy)]
pub enum Inquiry {
    /// The object and the privileges, for the user of the connection.
    Own,
    /// A user before them.
    Of,
    /// No such inquiry.
    Misshapen,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Whether `number` is one that an id or a modifier can be.
pub open spec fn narrow(number: int) -> bool { i32::MIN <= number <= i32::MAX }

pub open spec fn own_user(name: Option<bool>, id: Option<i32>, own: i32) -> bool {
    match name { Some(same) => same, None => id == Some(own) }
}
}

/// Whether an inquiry of one argument answers null: the argument is absent or null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first_is_null != Some(false)),
))]
pub(super) fn answers_null(first_is_null: Option<bool>) -> bool {
    match first_is_null {
        Some(null) => null,
        None => true,
    }
}

/// Whether a flag that may be absent asks for its act.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (flag == Some(true)),
))]
pub(super) fn asks(flag: Option<bool>) -> bool {
    match flag {
        Some(set) => set,
        None => false,
    }
}

/// What `current_setting` answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Value <==> known, out is Null <==> !known && missing_is_null,
))]
pub(super) fn setting(known: bool, missing_is_null: bool) -> Setting {
    if known {
        Setting::Value
    } else if missing_is_null {
        Setting::Null
    } else {
        Setting::Unsupported
    }
}

/// `number` as an id or a modifier, or `None` where it is out of their range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> narrow(number as int), out matches Some(id) ==> id == number,
))]
pub(super) fn narrowed(number: i128) -> Option<i32> {
    if -2_147_483_648 <= number && number <= 2_147_483_647 { Some(number as i32) } else { None }
}

/// The modifier of a type, which is -1 where the inquiry gives none that can be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match given { Some(modifier) => modifier, None => -1i32 },
))]
pub(super) fn modifier(given: Option<i32>) -> i32 {
    match given {
        Some(modifier) => modifier,
        None => -1,
    }
}

/// Whether the session has a search path. One without a schema belongs to no session.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (schemas > 0),
))]
pub(super) fn has_path(schemas: usize) -> bool {
    schemas > 0
}

/// How a privilege inquiry of `arguments` arguments is read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Own <==> arguments == 2, out is Of <==> arguments == 3,
))]
pub(super) fn inquiry(arguments: usize) -> Inquiry {
    if arguments == 2 {
        Inquiry::Own
    } else if arguments == 3 {
        Inquiry::Of
    } else {
        Inquiry::Misshapen
    }
}

/// Whether a user is the one of the connection. `name` says whether a named user has its name, and is `None` for a user
/// that is given by an id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == own_user(name, id, own),
))]
pub(super) fn is_own_user(name: Option<bool>, id: Option<i32>, own: i32) -> bool {
    match name {
        Some(same) => same,
        None => match id {
            Some(id) => id == own,
            None => false,
        },
    }
}

/// What the argument of `pg_table_is_visible` names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Id <==> id is Some, out matches Named::Id(named) ==> id == Some(named), out is Null <==> id is None && null,
))]
pub(super) fn relation(id: Option<i32>, null: bool) -> Named {
    match id {
        Some(id) => Named::Id(id),
        None => if null { Named::Null } else { Named::Mistyped },
    }
}

/// Whether the catalog shows a relation. One that it knows is visible whether or not the connection may write it, and one
/// that it does not know answers null.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match writes { Some(_) => Some(true), None => None::<bool> },
))]
pub(super) fn visible(writes: Option<bool>) -> Option<bool> {
    match writes {
        Some(_) => Some(true),
        None => None,
    }
}
