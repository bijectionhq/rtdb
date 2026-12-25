//! What an attempt does for a fresh id, for a genesis database and for the successor of a loss.

use crate::{contract::Next, create_run::*};
use vstd::prelude::*;

verus! {

/// **The timer stands first.** Whatever the attempt is for, nothing is read or written before it.
fn the_timer_stands_first<T, B, F>(order: Order) -> (out: Turn<T, B, F>)
    ensures out matches Next::Ask(Act::Arm, _),
{
    begin(order)
}

/// **A fresh id is looked up in storage before its record is written.** A refused id gets no record that nobody would delete.
fn a_fresh_id_is_checked_before_its_record<T, B, F>(order: Order, timer: T) -> (out: Turn<T, B, F>)
    requires order.fresh,
    ensures out == ask::<T, B, F>(Act::Check, order, Stage::Checking(timer)),
{
    let run = CreateRun { order, stage: Stage::Arming };
    run.on(Told::Armed(timer))
}

/// **Nothing of a database is in storage before its record has the id.**
fn the_record_comes_before_the_birth<T, B, F>(order: Order, timer: T) -> (out: Turn<T, B, F>)
    requires order.records,
    ensures out == ask::<T, B, F>(Act::Record, order, Stage::Recording(timer)),
{
    let run = CreateRun { order, stage: Stage::Checking(timer) };
    run.on(Told::Unused)
}

/// **A birth whose publication failed is not told, and its timer stays.** The timer finds the database that nobody was told of.
fn an_unpublished_birth_keeps_its_timer<T, B, F>(order: Order, timer: T, birth: B, why: F) -> (out: Turn<T, B, F>)
    ensures out == ends::<T, B, F>(Err(Unborn::Failed(why))),
{
    let run = CreateRun { order, stage: Stage::Publishing(timer, birth) };
    run.on(Told::Failed(why))
}

/// **The successor of a loss keeps its timer.** Its name comes with the end of the loss, and until then the timer watches it.
fn a_birth_without_a_name_keeps_its_timer<T, B, F>(order: Order, timer: T, birth: B) -> (out: Turn<T, B, F>)
    requires !order.names,
    ensures out == ends::<T, B, F>(Ok(Borne { timer, birth, cleared: false })),
{
    let run = CreateRun { order, stage: Stage::Bearing(timer) };
    run.on(Told::Born(birth))
}

}
