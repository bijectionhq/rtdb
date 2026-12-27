//! A configured table role names at least one table.
//! Binding also needs a nonempty request entirely covered by that role.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn table_role(tables: Option<usize>) -> bool {
    tables != None && tables != Some(0usize)
}

pub(super) open spec fn permitted(nonempty: bool, covered: bool) -> bool {
    nonempty && covered
}

}

/// A capability carries no configured grant, even when it identifies an account.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> table_role(tables),
))]
pub(super) fn has_table_role(tables: Option<usize>) -> bool {
    match tables {
        Some(count) => count > 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> permitted(nonempty, covered),
))]
pub(super) fn allows_table_read(nonempty: bool, covered: bool) -> bool {
    covered && nonempty
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{allows_table_read, has_table_role};

    #[test]
    fn only_a_named_grant_checks_tables_and_only_a_covered_nonempty_read_binds() {
        assert!(!has_table_role(None));
        assert!(!has_table_role(Some(0)));
        assert!(has_table_role(Some(1)));
        assert!(!allows_table_read(false, true));
        assert!(!allows_table_read(true, false));
        assert!(allows_table_read(true, true));
    }
}
