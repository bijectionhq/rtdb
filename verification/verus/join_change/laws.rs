//! A live join tells what a fresh join shows after a change without what it showed before.

use vstd::prelude::*;

use crate::{counts::Refusal, join_change::{shown_alone, shown_pair, weight_of, Join, Side}, join_mode::{left_alone, shows_right, Mode}};

verus! {

pub open spec fn other_side(side: Side) -> Side {
    match side {
        Side::Left => Side::Right,
        Side::Right => Side::Left,
    }
}

/// What the live join tells of the row that changed alone, of its pair with one row of the other side, and of that row alone.
pub struct Told {
    pub own: i64,
    pub pair: i64,
    pub peer: i64,
}

fn told(weight: Option<i64>) -> (out: i64)
    ensures out == weight_of(weight),
{
    match weight {
        Some(weight) => weight,
        None => 0,
    }
}

/// JOIN-CHANGE-1. A row of `side` has `had` copies and `delta` come or leave. The rows with its key had `before` copies together,
/// and the other side has `opposite`, `count` of them of one row. Each of the three weights is what a fresh join shows after the
/// change without what it showed before.
fn a_change_tells_the_difference(
    kind: Join, side: Side, had: i64, delta: i64, before: i64, count: i64, opposite: i64,
) -> (out: Result<Told, Refusal>)
    requires
        0 <= had <= before, 0 <= had + delta, before + delta <= i64::MAX,
        0 < count <= opposite,
    ensures
        out matches Ok(told) ==> {
            let other = other_side(side);
            &&& told.own == shown_alone(kind, side, had + delta, opposite > 0) - shown_alone(kind, side, had as int, opposite > 0)
            &&& told.pair == shown_pair(kind, had + delta, count as int) - shown_pair(kind, had as int, count as int)
            &&& told.peer == shown_alone(kind, other, count as int, before + delta > 0)
                - shown_alone(kind, other, count as int, before > 0)
        },
{
    let other = match side {
        Side::Left => Side::Right,
        Side::Right => Side::Left,
    };
    let after = before + delta;
    let own = if kind.single(side, opposite > 0) { delta } else { 0 };
    let moves = kind.peer_moves(other, count, delta, before > 0, after > 0)?;
    proof {
        assert((had + delta) * count == had * count + delta * count) by (nonlinear_arith);
    }
    Ok(Told { own, pair: told(moves.pair), peer: told(moves.alone) })
}

/// JOIN-CHANGE-2. The live join of a mode shows a left row alone, and shows pairs, where a fresh join of that mode does.
fn a_live_join_reads_the_fresh_table(mode: Mode, matched: bool) -> (out: bool)
    ensures out,
{
    let kind = Join::of_mode(mode);
    kind.single(Side::Left, matched) == left_alone(mode, matched) && kind.pairs() == shows_right(mode)
}

/// JOIN-CHANGE-3. Where a change is not told to the rows of the other side, none of them has anything to tell.
fn a_silent_change_moves_no_peer(kind: Join, other: Side, count: i64, delta: i64, before: bool, after: bool) -> (out: bool)
    ensures out,
{
    if kind.reaches_peers(other, before, after) { return true; }
    match kind.peer_moves(other, count, delta, before, after) {
        Ok(moves) => told(moves.pair) == 0 && told(moves.alone) == 0,
        Err(_) => false,
    }
}

}
