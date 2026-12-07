use crate::{ack::{acknowledges, acknowledges_version, may_acknowledge}, admission_bounds::fold_matches, ready::{Readiness, aligned_version, expected_readiness, expected_readiness_at_log_head, readiness}};
use vstd::prelude::*;

verus! {

/// With `d = 0` both forms equal the existing acknowledgement spec.
pub proof fn acknowledgement_at_offset_zero_is_the_existing_spec(at: u64, durable: u64, applied: u64, readback: bool)
    ensures
        acknowledges(at, durable, applied, readback) == (at > 0 && at <= durable && at <= applied && readback),
        acknowledges_version(at, 0, durable, applied, readback) == (at > 0 && at <= durable && at <= applied && readback),
{
}

/// A version below the map's offset has no record and is refused.
pub proof fn a_version_without_a_record_is_refused(version: u64, offset: u64, durable: u64, applied: u64, readback: bool)
    requires version < offset,
    ensures !acknowledges_version(version, offset, durable, applied, readback),
{
}

/// Under `d > 0` a durable, applied record is acknowledged by its version, while comparing that version with the
/// durable log position refuses it.
pub proof fn mixing_a_version_with_a_log_position_refuses_a_durable_record(lsn: u64, offset: u64)
    requires 0 < lsn, 0 < offset, lsn + offset <= u64::MAX,
    ensures
        acknowledges_version((lsn + offset) as u64, offset, lsn, lsn, true),
        !acknowledges((lsn + offset) as u64, lsn, lsn, true),
{
}

/// With `d = 0` the head's frontier is the head, so the existing statement is the instance.
pub proof fn readiness_at_offset_zero_is_the_existing_statement(
    cut: u64, head: u64, linearizable: bool, sealed_mine: Option<u64>, target: u64, writer: bool,
)
    ensures expected_readiness_at_log_head(cut, head, 0, linearizable, sealed_mine, target, writer)
        == expected_readiness(cut, head, linearizable, sealed_mine, target, writer),
{
}

/// Under `d > 0` a linearizable reader at the head's frontier is fresh.
pub proof fn a_reader_at_the_head_frontier_is_fresh(head: u64, offset: u64)
    requires 0 < offset, head + offset <= u64::MAX,
    ensures expected_readiness_at_log_head(aligned_version(head, offset), head, offset, true, None, aligned_version(head, offset), false)
        == Readiness::Fresh(aligned_version(head, offset)),
{
}

/// Passing the raw log head under `d > 0` regresses the same reader.
pub fn the_raw_log_head_regresses_a_fresh_reader(head: u64, offset: u64)
    requires 0 < offset, head + offset <= u64::MAX,
{
    let frontier = head + offset;
    let verdict = readiness(frontier, frontier, true, None, frontier, false);
    assert(verdict == Readiness::Fresh(frontier));
    let raw = readiness(frontier, head, true, None, frontier, false);
    assert(raw is Regressed);
}

pub fn admit_requires_fold(announced: &[u8; 32], decoded: &[u8; 32])
    requires announced@ != decoded@,
{
    let matches = fold_matches(announced, decoded);
    assert(!matches);
}

pub fn readiness_has_no_grant(cut: u64, head: u64, linearizable: bool, target: u64)
    requires !linearizable || cut <= head,
{
    let verdict = readiness(cut, head, linearizable, Some(cut), target, true);
    assert(verdict == Readiness::Writable(cut));
}

pub fn sealed_but_unapplied_is_never_writable(cut: u64, seal: u64)
    requires cut < seal,
{
    let verdict = readiness(cut, seal, true, Some(seal), seal, true);
    assert(verdict is Replaying);
}

pub fn acknowledged_head_cannot_prove_regression(cut: u64, head: u64)
    requires head < cut,
{
    let verdict = readiness(cut, head, false, None, cut, false);
    assert(verdict is AtCut);
}

pub fn unapplied_record_cannot_be_acknowledged(at: u64, durable: u64, applied: u64)
    requires applied < at,
{
    let ack = may_acknowledge(at, durable, applied, true);
    assert(!ack);
}

}
