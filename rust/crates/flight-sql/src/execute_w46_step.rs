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

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::cursor_inspection;

    #[test]
    fn a_cursor_refuses_parameters_commands_and_inline_inspections() {
        assert!(cursor_inspection(false, true, true));
        assert!(!cursor_inspection(true, true, true));
        assert!(!cursor_inspection(false, false, true));
        assert!(!cursor_inspection(false, true, false));
    }
}
