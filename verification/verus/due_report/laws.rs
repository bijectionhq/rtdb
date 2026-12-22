// The report record of one database (Lean `RTDB.Due.Report`).
use crate::report_step::{report_step, ReportStep};
use vstd::prelude::*;

verus! {

/// A cover written after the seal of its version leaves the sealed report alone or joins it, and never replaces it.
pub fn a_cover_never_replaces_a_report(held_version: u64, held_sealed: Option<u64>, version: u64) {
    let out = report_step(held_version, held_sealed, version, None);
    assert(out != ReportStep::Replace);
}

/// The seal of a later version replaces whatever is stored.
pub fn a_later_seal_replaces(held_version: u64, held_sealed: Option<u64>, version: u64, lsn: u64)
    requires held_version < version,
{
    let out = report_step(held_version, held_sealed, version, Some(lsn));
    assert(out == ReportStep::Replace);
}

/// A sealed report that arrives twice changes nothing.
pub fn a_repeated_seal_changes_nothing(version: u64, lsn: u64) {
    let out = report_step(version, Some(lsn), version, Some(lsn));
    assert(out == ReportStep::Keep);
}

/// The tenure that survives a cover adds its duties to it.
pub fn a_lower_seal_joins_a_stored_cover(held_version: u64, version: u64, lsn: u64)
    requires version < held_version,
{
    let out = report_step(held_version, None, version, Some(lsn));
    assert(out == ReportStep::Join);
}

}
