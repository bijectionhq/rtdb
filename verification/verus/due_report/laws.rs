// The report record of one database (Lean `RTDB.Due.Report`).
use crate::due_step::{report_rank, seal_position};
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

/// A cover written after the seal of its rank leaves the sealed report alone or joins it, and never replaces it.
pub fn a_cover_never_replaces_a_report(held_rank: u128, held_sealed: Option<u64>, rank: u128) {
    let out = report_step(held_rank, held_sealed, rank, None);
    assert(out != ReportStep::Replace);
}

/// The seal of a higher rank replaces whatever is stored.
pub fn a_later_seal_replaces(held_rank: u128, held_sealed: Option<u64>, rank: u128, lsn: u64)
    requires held_rank < rank,
{
    let out = report_step(held_rank, held_sealed, rank, Some(lsn));
    assert(out == ReportStep::Replace);
}

/// A new writer starts at revision zero and outranks every revision of the previous writer.
pub fn a_new_writer_supersedes_the_old_epoch(
    old_epoch: u64, new_epoch: u64, revision: u64, old_lsn: u64, new_lsn: u64,
)
    requires old_epoch < new_epoch,
{
    let previous = report_rank(old_epoch, revision);
    let serving = report_rank(new_epoch, 0);
    assert(previous < serving) by (bit_vector)
        requires previous >> 64 == old_epoch as u128, serving >> 64 == new_epoch as u128, old_epoch < new_epoch;
    let advance = report_step(previous, Some(old_lsn), serving, Some(new_lsn));
    let replay = report_step(serving, Some(new_lsn), previous, Some(old_lsn));
    assert(advance == ReportStep::Replace);
    assert(replay == ReportStep::Keep);
}

/// Even the seal at log position zero displaces its cover.
pub fn a_seal_displaces_its_cover(rank: u128, lsn: u64) {
    let cover = seal_position(false, 0);
    let seal = seal_position(true, lsn);
    let out = report_step(rank, cover, rank, seal);
    assert(out == ReportStep::Replace);
}

/// Within one revision only the greater log position replaces the other.
pub fn seals_advance_in_log_order(rank: u128, earlier: u64, later: u64)
    requires earlier < later,
{
    let advance = report_step(rank, Some(earlier), rank, Some(later));
    let replay = report_step(rank, Some(later), rank, Some(earlier));
    assert(advance == ReportStep::Replace);
    assert(replay == ReportStep::Keep);
}

/// A sealed report that arrives twice changes nothing.
pub fn a_repeated_seal_changes_nothing(rank: u128, lsn: u64) {
    let out = report_step(rank, Some(lsn), rank, Some(lsn));
    assert(out == ReportStep::Keep);
}

/// The tenure that survives a cover adds its duties to it.
pub fn a_lower_seal_joins_a_stored_cover(held_rank: u128, rank: u128, lsn: u64)
    requires rank < held_rank,
{
    let out = report_step(held_rank, None, rank, Some(lsn));
    assert(out == ReportStep::Join);
}

}
