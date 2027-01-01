//! A configured table role names at least one table.
//! Binding also needs a nonempty request entirely covered by that role.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::rights::{Right, RightSet};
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

/// A role carries no configured grant, even when it identifies an account.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> table_role(tables),
))]
pub(super) fn has_table_role(tables: Option<usize>) -> bool {
    match tables {
        Some(count) => count > 0,
        None => false,
    }
}

/// Only the call that supplied the covered tables receives this right.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> permitted(nonempty, covered),
    out matches Some(rights) ==> rights.mask() == 1u16 << Right::Read.place(),
    out matches Some(rights) ==> (forall|right: Right| #[trigger] rights.holds(right) <==> right == Right::Read),
))]
pub(super) fn table_read_rights(nonempty: bool, covered: bool) -> Option<RightSet> {
    if covered && nonempty { Some(RightSet::only(Right::Read)) } else { None }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DatabaseControl {
    Denied,
    Granted,
}

/// A grant with a named table cannot acquire whole-database control.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if tables == 0 { Some(DatabaseControl::Granted) } else { None },
))]
pub(super) fn grant_control(tables: usize) -> Option<DatabaseControl> {
    if has_table_role(Some(tables)) { None } else { Some(DatabaseControl::Granted) }
}

/// Only an explicit control mark on the deciding configured entry suffices.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> mark == Some(DatabaseControl::Granted),
))]
pub(super) fn allows_control(mark: Option<DatabaseControl>) -> bool {
    matches!(mark, Some(DatabaseControl::Granted))
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{DatabaseControl, Right, RightSet, allows_control, grant_control, has_table_role, table_read_rights};

    #[test]
    fn neither_an_absent_grant_nor_a_table_role_controls_a_database() {
        assert!(!allows_control(None));
        assert!(!allows_control(Some(DatabaseControl::Denied)));
        assert!(allows_control(grant_control(0)));
        assert!(grant_control(1).is_none());
        assert!(grant_control(usize::MAX).is_none());
    }

    #[test]
    fn only_a_named_grant_checks_tables_and_only_a_covered_nonempty_read_binds() {
        assert!(!has_table_role(None));
        assert!(!has_table_role(Some(0)));
        assert!(has_table_role(Some(1)));
        assert_eq!(table_read_rights(false, false), None);
        assert_eq!(table_read_rights(false, true), None);
        assert_eq!(table_read_rights(true, false), None);
        assert_eq!(table_read_rights(true, true), Some(RightSet::only(Right::Read)));
    }
}

/// Only an unbound account can skip the revision check.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        checked == None ==> out == Ok(()),
        checked matches Some(result) ==> out == result,
))]
pub(super) fn revision_gate<E>(checked: Option<Result<(), E>>) -> Result<(), E> {
    match checked {
        Some(result) => result,
        None => Ok(()),
    }
}
