#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/domain/src/pool/envelope_step.rs"]
mod envelope_step;
#[path = "../../../rust/crates/domain/src/pool/lifecycle.rs"]
mod lifecycle;
#[path = "../../../rust/crates/domain/src/pool/pool_w38_step.rs"]
mod pool_w38_step;

use envelope_step::{growth_spec, replaces_spec, summary_usable_spec};
use lifecycle::{PoolState, Report, RetireTurn, Row, report_spec, retire_turn_spec};
use pool_w38_step::{Retention, Room, retained, roomy};
use vstd::prelude::*;

verus! {

proof fn drain_and_capacity_are_disjoint(state: PoolState, marked: bool, reported: bool)
    ensures
        report_spec(state, marked, reported) == Report::Drain ==>
            retire_turn_spec(Some(Row { same_pool: true, state })) == RetireTurn::Ask,
        report_spec(state, marked, reported) == Report::Envelope ==>
            retire_turn_spec(Some(Row { same_pool: true, state })) == RetireTurn::Refused,
{
}

proof fn replacement_agrees_with_retention(same: bool, offered: u64, held: u64)
    ensures replaces_spec(same, offered, held) <==>
        retained(Some((same, offered > held))) == Retention::Replace,
{
}

proof fn a_fresh_bounded_summary_caps_growth(now: i64, refresh: i64, finite: bool, max: u32, live: u32)
    ensures
        roomy(summary_usable_spec(now, refresh, finite), growth_spec(Some(max), live)) ==
            if now >= refresh || !finite { Room::Stale }
            else if live >= max { Room::Bounded(0) }
            else { Room::Bounded((max - live) as u32) },
{
}

}

fn main() {}
