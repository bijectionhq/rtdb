// The report record of one database (Lean `RTDB.Due.Report`).
use crate::first_step::{first, fires_no_later, no_later, toward_firing, toward_firing_is_lawful};
use crate::report_step::{report_step, ReportStep};
use rtdb_storage_encoding::algebra::join::{level, order_is_irrelevant, raised_by, raises_cover};
use vstd::prelude::*;

verus! {

/// Covers that name the same instants of a duty leave it due at the same instant, in any order and with any repeats, and
/// no cover makes it fire later.
proof fn the_order_of_covers_is_irrelevant(start: Option<i64>, one: Seq<Option<i64>>, two: Seq<Option<i64>>)
    requires
        forall|i: int| 0 <= i < one.len() ==> two.contains(#[trigger] one[i]),
        forall|i: int| 0 <= i < two.len() ==> one.contains(#[trigger] two[i]),
    ensures
        level(toward_firing(), raised_by(toward_firing(), start, one), raised_by(toward_firing(), start, two)),
        no_later(raised_by(toward_firing(), start, one), start),
{
    toward_firing_is_lawful();
    order_is_irrelevant(toward_firing(), start, one, two);
    raises_cover(toward_firing(), start, one);
}

/// A duty that is due now stays due now.
pub fn due_now_stays(later: Option<i64>) {
    let kept = fires_no_later(None, later);
    assert(kept && first(None, later) is None && first(later, None) is None);
}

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
