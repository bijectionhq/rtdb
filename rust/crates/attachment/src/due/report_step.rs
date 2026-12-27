//! What a database's stored due report does with an incoming one, by their positions alone.
//!
//! A position is the head version, then the stage: a cover, then a sealed report by its log position. A cover hedges a
//! seal that may never land, so it joins the stored report and never replaces it.
//!
//! `verification/verus/due_report` mounts this file; the link area `due_report` proves `below` and `applied` equal to Lean
//! `RTDB.Due.Report.Position.cmp` and `step`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the stored report becomes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: due_report
pub enum ReportStep {
    /// It stays as it is.
    Keep,
    /// It takes the incoming duties in and keeps its position.
    Join,
    /// The incoming report takes its place.
    Replace,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The first position is below the second. `sealed` is the log position of a sealed report, `None` for a cover.
// lean-link: due_report
pub open spec fn below(version: u64, sealed: Option<u64>, other_version: u64, other_sealed: Option<u64>) -> bool {
    version < other_version || (version == other_version && match other_sealed {
        Some(other) => match sealed {
            Some(lsn) => lsn < other,
            None => true,
        },
        None => false,
    })
}

/// The stored position is `held_version` with `held_sealed`.
// lean-link: due_report = RTDB.Due.Report.step
pub open spec fn applied(
    held_version: u64, held_sealed: Option<u64>, version: u64, sealed: Option<u64>,
) -> ReportStep {
    if below(version, sealed, held_version, held_sealed) {
        if held_sealed is None && sealed is Some { ReportStep::Join } else { ReportStep::Keep }
    } else if sealed is None {
        ReportStep::Join
    } else if below(held_version, held_sealed, version, sealed) {
        ReportStep::Replace
    } else {
        ReportStep::Keep
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == below(version, sealed, other_version, other_sealed),
))]
fn is_below(version: u64, sealed: Option<u64>, other_version: u64, other_sealed: Option<u64>) -> bool {
    version < other_version || (version == other_version && match (sealed, other_sealed) {
        (Some(lsn), Some(other)) => lsn < other,
        (None, Some(_)) => true,
        (_, None) => false,
    })
}

/// What a report stored at `held_version` and `held_sealed` does with one at `version` and `sealed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == applied(held_version, held_sealed, version, sealed),
))]
pub(super) fn report_step(
    held_version: u64, held_sealed: Option<u64>, version: u64, sealed: Option<u64>,
) -> ReportStep {
    if is_below(version, sealed, held_version, held_sealed) {
        // A cover stored first hedges a seal that may never land, so the tenure that survives still adds its duties.
        if held_sealed.is_none() && sealed.is_some() { ReportStep::Join } else { ReportStep::Keep }
    } else if sealed.is_none() {
        ReportStep::Join
    } else if is_below(held_version, held_sealed, version, sealed) {
        ReportStep::Replace
    } else {
        ReportStep::Keep
    }
}
