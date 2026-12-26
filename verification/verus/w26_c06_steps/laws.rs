//! Laws that join the production decisions of the six callers.

use crate::{binary_step as binary, ledger_step as ledger, otlp_step as otlp, prefetch_step as prefetch, selection_step as selection};
use vstd::prelude::*;

verus! {

fn round_and_coverage(history: bool, cut: i64, count: i64, held: usize, entry: usize, schema: usize, table: usize) {
    let horizon = prefetch::history_from(history, cut);
    let from = prefetch::earlier(horizon, count);
    assert(history ==> from == i64::MIN);
    assert(!history ==> from == prefetch::least(cut as int, count as int));
    let charge = prefetch::coverage_bytes(entry, schema, table);
    let total = prefetch::with_more(held, charge);
    assert(total == prefetch::told(held + 2 * entry + schema + table));
}

fn one_page_and_one_row_bind_the_original_arguments(rows: Option<usize>, arguments: u64) {
    let bound = crate::input_step::bind_one(rows, arguments);
    assert(bound == Some(arguments) <==> rows == Some(1usize));
    assert(bound is None <==> rows != Some(1usize));
}

/// A written value leaves its reader less than one group to divide away, and never a power to raise.
proof fn a_written_scale_reads_back_within_one_group(groups: int, scale: int)
    requires 0 <= scale,
    ensures -4 < binary::shift(groups, groups - binary::fraction(scale) - 1, scale) <= 0,
{
}

/// The places that raise the lowest group are those that the last fraction group has beyond the scale.
proof fn the_lift_fills_the_last_fraction_group(scale: int)
    requires 0 < scale, scale % 4 != 0,
    ensures 4 * binary::fraction(scale) == scale + (4 - scale % 4),
{
}

/// Zeros behind the digits cost what as many digits cost.
proof fn zero_groups_are_sized_like_digits(digits: int, zeros: int)
    ensures binary::sized(digits + zeros) == binary::sized(digits) + 2 * zeros,
{
}

/// A mask of one row and one over a batch of one row give as many rows.
proof fn one_row_is_walked_once(row: usize)
    requires row < usize::MAX,
    ensures selection::left((row, (row + 1) as usize)) == selection::left((0, 1)),
{
}

/// No valid time that a count names shortens a round that reads complete history.
proof fn complete_history_stays_complete(named: i64)
    ensures prefetch::least(i64::MIN as int, named as int) == i64::MIN,
{
}

/// Charging in parts tells what charging at once tells.
proof fn charges_join(held: int, one: int, other: int)
    requires 0 <= held, 0 <= one, 0 <= other,
    ensures prefetch::told(prefetch::told(held + one) + other) == prefetch::told(held + one + other),
{
}

/// The answer to a batch moves its points and keeps their number, whatever the destination says that it rejected.
proof fn no_answer_loses_a_point(held: ledger::Ledger, count: u64, rejected: u64)
    requires count <= held.remaining, ledger::points(held) <= u64::MAX,
    ensures
        ledger::points(ledger::Ledger {
            exported: (held.exported + count - otlp::refused(count, rejected)) as u64,
            failed: (held.failed + otlp::refused(count, rejected)) as u64,
            remaining: (held.remaining - count) as u64,
        }) == ledger::points(held),
{
}

}
