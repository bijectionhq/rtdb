//! Statement classification, command delivery and consumption of extended parses.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Command {
    Query,
    OtherSql,
    Control(bool),
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn query_kind(command: Command) -> bool {
    command is Query
}

pub(crate) open spec fn starts(command: Command) -> bool {
    match command {
        Command::Control(implicit) => implicit,
        Command::Query | Command::OtherSql => true,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> remaining == 1,
))]
pub(crate) fn single(remaining: usize) -> bool {
    remaining == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if query { Command::Query } else { Command::OtherSql },
))]
pub(crate) fn sql_kind(query: bool) -> Command {
    if query { Command::Query } else { Command::OtherSql }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Command::Control(implicit),
))]
pub(crate) fn control_kind(implicit: bool) -> Command {
    Command::Control(implicit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == query_kind(command),
))]
pub(crate) fn is_query(command: Command) -> bool {
    match command {
        Command::Query => true,
        Command::OtherSql | Command::Control(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == starts(command),
))]
pub(crate) fn implicit_transaction(command: Command) -> bool {
    match command {
        Command::Query | Command::OtherSql => true,
        Command::Control(implicit) => implicit,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires next matches Some(item) ==> call_requires(wrap, (item,)),
    ensures next is None ==> out is None,
        next matches Some(item) ==> out is Some && call_ensures(wrap, (item,), out->Some_0),
))]
pub(crate) fn next_execution<T, U, F: FnOnce(T) -> U>(next: Option<T>, wrap: F) -> Option<U> {
    match next {
        None => None,
        Some(item) => Some(wrap(item)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == *old(slot),
        *final(slot) == empty,
))]
pub(crate) fn take_extended<T>(slot: &mut T, empty: T) -> T {
    let mut previous = empty;
    std::mem::swap(slot, &mut previous);
    previous
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if multiple { many } else { empty },
))]
pub(crate) fn non_statement<T>(multiple: bool, empty: T, many: T) -> T {
    if multiple { many } else { empty }
}
