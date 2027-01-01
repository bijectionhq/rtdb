//! Which stage of disposal owns the directories of one key family.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SweptWith {
    Objects,
    Progress,
    Ledger,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn sweep_phase_spec(patch: bool, progress: bool) -> SweptWith {
    if progress { SweptWith::Progress } else if patch { SweptWith::Ledger } else { SweptWith::Objects }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires !(patch && progress), ensures out == sweep_phase_spec(patch, progress)))]
pub(super) fn sweep_phase(patch: bool, progress: bool) -> SweptWith {
    if patch { SweptWith::Ledger } else if progress { SweptWith::Progress } else { SweptWith::Objects }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (incident || ordered)))]
pub(super) fn hold_current(incident: bool, ordered: bool) -> bool {
    incident || ordered
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum LogFinding {
    Tail,
    Owed,
    Incident,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Tail <==> opens,
        out is Owed <==> (!opens && owes),
        out is Incident <==> (!opens && !owes),
))]
pub(super) fn log_finding(opens: bool, owes: bool) -> LogFinding {
    if opens { LogFinding::Tail } else if owes { LogFinding::Owed } else { LogFinding::Incident }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_open_tail_precedes_a_missing_erase() {
    assert_eq!(log_finding(true, true), LogFinding::Tail);
    assert_eq!(log_finding(false, true), LogFinding::Owed);
    assert_eq!(log_finding(false, false), LogFinding::Incident);
    assert!(hold_current(false, true));
    assert!(hold_current(true, false));
    assert!(!hold_current(false, false));
}
