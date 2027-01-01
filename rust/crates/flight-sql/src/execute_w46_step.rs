//! Only a parameter-free SHOW that needs a read transaction uses the admitted cursor.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn admitted_inspection(params: bool, show: bool, reads: bool) -> bool {
    !params && show && reads
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> admitted_inspection(params, show, reads),
))]
pub(super) fn cursor_inspection(params: bool, show: bool, reads: bool) -> bool {
    !(params || !show || !reads)
}

/// Whether a run ticket may open its cursor. `control` tells of a control statement whether it is a SHOW and whether it needs
/// a read transaction, and is none for a query.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        control is None ==> out,
        control matches Some(facts) ==> out == admitted_inspection(params, facts.0, facts.1),
))]
pub(super) fn run_admitted(params: bool, control: Option<(bool, bool)>) -> bool {
    match control {
        Some((show, reads)) => cursor_inspection(params, show, reads),
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{cursor_inspection, run_admitted};

    #[test]
    fn a_cursor_refuses_parameters_commands_and_inline_inspections() {
        assert!(cursor_inspection(false, true, true));
        assert!(!cursor_inspection(true, true, true));
        assert!(!cursor_inspection(false, false, true));
        assert!(!cursor_inspection(false, true, false));
    }

    #[test]
    fn a_run_opens_for_every_query_and_for_an_admitted_inspection() {
        assert!(run_admitted(true, None));
        assert!(run_admitted(false, Some((true, true))));
        assert!(!run_admitted(true, Some((true, true))));
        assert!(!run_admitted(false, Some((true, false))));
    }
}
