//! What a statement is told of the session it runs for.
//!
//! `verification/verus/session_told` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Nothing is known to tell: the statement runs for no account, or for no session.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Unknown;

/// What the session holds, and nothing in its place where it holds nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held is Some ==> out == Ok::<T, Unknown>(held->0),
    held is None ==> out is Err,
))]
pub(crate) fn told<T>(held: Option<T>) -> Result<T, Unknown> {
    match held {
        Some(value) => Ok(value),
        None => Err(Unknown),
    }
}

#[cfg(test)]
#[test]
fn a_statement_is_told_what_its_session_holds_or_nothing() {
    assert_eq!((told(Some("alice")), told(Some("bob"))), (Ok("alice"), Ok("bob")));
    assert_eq!(told(None::<&str>), Err(Unknown));
}
