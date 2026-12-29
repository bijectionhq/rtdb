//! What the writer may rest on when it admits writes by the evidence it measured.

use crate::stock_step::*;
use vstd::prelude::*;

verus! {

/// A scan covers the observed floor and every local raise through the start of the scan.
/// A raise that passes it before installation always leaves a retry due under a quota.
fn a_racing_raise_requires_another_scan(held: u64, recorded: Option<u64>, later: u64, bytes: u64) {
    let opening = unmeasured();
    let due = owes_measure(true, opening, true);
    assert(due);
    let before = raised(opening, held);
    let floor = measurement_floor(before.floor, recorded);
    assert(held <= floor);
    assert(recorded matches Some(at) ==> at <= floor);
    let installed = measured(raised(before, later), floor, bytes);
    let retry = owes_measure(true, installed, true);
    assert(retry <==> floor < later);
    assert(installed.current ==> installed.bytes == bytes && installed.floor == floor);
}

/// What happens to the stock, in any order: raises of the floor, and measures that began before some of them.
pub enum Event {
    Raised(u64),
    Measured { floor: u64, bytes: u64 },
}

#[verifier::opaque]
pub open spec fn run(stock: Stock, events: Seq<Event>) -> Stock
    decreases events.len(),
{
    if events.len() == 0 {
        stock
    } else {
        let before = run(stock, events.drop_last());
        match events.last() {
            Event::Raised(floor) => after_raise(before, floor),
            Event::Measured { floor, bytes } => after_measure(before, floor, bytes),
        }
    }
}

/// The last measure: its floor and what it counted.
#[verifier::opaque]
pub open spec fn last_measure(events: Seq<Event>) -> Option<(u64, u64)>
    decreases events.len(),
{
    if events.len() == 0 {
        None
    } else {
        match events.last() {
            Event::Raised(_) => last_measure(events.drop_last()),
            Event::Measured { floor, bytes } => Some((floor, bytes)),
        }
    }
}

/// A stock that counts as current is the last measure at exactly the floor in force, whatever raises ran beside it.
proof fn a_current_stock_was_counted_at_the_floor_in_force(stock: Stock, events: Seq<Event>)
    requires !stock.current,
    ensures
        run(stock, events).current ==> last_measure(events) == Some((run(stock, events).floor, run(stock, events).bytes)),
    decreases events.len(),
{
    reveal(run);
    reveal(last_measure);
    if events.len() > 0 {
        a_current_stock_was_counted_at_the_floor_in_force(stock, events.drop_last());
    }
}

/// No raise is forgotten: the floor of the stock reaches each one.
proof fn the_stock_knows_every_raise(stock: Stock, events: Seq<Event>, i: int, floor: u64)
    requires 0 <= i < events.len(), events[i] == Event::Raised(floor),
    ensures floor <= run(stock, events).floor,
    decreases events.len(),
{
    reveal(run);
    if i < events.len() - 1 {
        assert(events.drop_last()[i] == events[i]);
        the_stock_knows_every_raise(stock, events.drop_last(), i, floor);
    }
}

/// A writer that a full stock holds back measures again, so it hears of the room that collection made.
fn a_held_back_writer_measures_again(stock: Stock)
{
    let owes = owes_measure(true, stock, false);
    assert(owes);
}

}
