//! Which SQL statement joins the one before it as one more set of arguments.
//!
//! `verification/verus/w36_c02_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn one_statement(same_text: bool, same_binding: bool) -> bool { same_text && same_binding }
}

/// Whether two parameterized statements are one. An equal text under another binding can name other tables.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> one_statement(same_text, same_binding)))]
pub(super) fn joins(same_text: bool, same_binding: bool) -> bool {
    same_text && same_binding
}
