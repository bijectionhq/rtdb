#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/format/src/event/operation.rs"]
mod event;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/receipt.rs"]
mod receipt;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/selection.rs"]
mod selection;

use vstd::prelude::*;
use selection::{Coordinate, clear, select, wins};
use event::Operation;
use receipt::{ReceiptVersion, selected_receipt};
use timestamp::Timestamp;

verus! {

struct Event<Body, Units> {
    op: Operation<Body, Units>,
    position: u64,
    system_time: Timestamp,
    lower: i64,
    upper: i64,
}

impl<Body, Units> Event<Body, Units> {
    spec fn coordinate(self) -> Coordinate {
        Coordinate {
            system: self.system_time.0,
            lower: self.lower,
            upper: self.upper,
            erase: self.op is Erase,
        }
    }

    spec fn occupied(self) -> bool {
        self.op is Put || self.op is Redacted
    }

    spec fn presentation(&self) -> Option<ReceiptVersion<&Body>> {
        match &self.op {
            Operation::Put(cells) => Some(ReceiptVersion::Body {
                cells, position: self.position, system_time: self.system_time,
            }),
            Operation::Redacted => Some(ReceiptVersion::Redacted {
                position: self.position, system_time: self.system_time,
            }),
            _ => None,
        }
    }
}

spec fn coordinates<B, U>(rows: Seq<Event<B, U>>) -> Seq<Coordinate> {
    rows.map_values(|e: Event<B, U>| e.coordinate())
}

/// One winner feeds both observers. The ordinary document projection
/// cannot distinguish a redaction from absence. The receipt must.
fn read<B, U>(
    rows: &[Event<B, U>], valid: i64, system: Option<i64>,
) -> (out: (Option<&B>, Option<ReceiptVersion<&B>>))
    ensures
        out.1 is Some <==> (exists|i: int|
            #[trigger] wins(coordinates(rows@), valid, system, i) && rows@[i].occupied()),
        out.0 is Some <==> (exists|i: int|
            #[trigger] wins(coordinates(rows@), valid, system, i) && rows@[i].op is Put),
        forall|i: int| #[trigger] wins(coordinates(rows@), valid, system, i)
            ==> out.1 == rows@[i].presentation(),
        out.1 matches Some(ReceiptVersion::Body { cells, .. }) ==> out.0 == Some(cells),
{
    let project = |event: &Event<B, U>| -> (coord: Coordinate)
        ensures coord == event.coordinate(),
    {
        Coordinate {
            system: event.system_time.0, lower: event.lower, upper: event.upper,
            erase: event.op.erases_history(),
        }
    };
    let ghost history = coordinates(rows@);
    let winner = select(rows, valid, system, project, Ghost(history));
    if let Some(event) = winner {
        let ghost i = choose|i: int| wins(history, valid, system, i);
        assert(event == &rows@[i]);
        let document = event.op.document();
        let answer = selected_receipt(&event.op, event.position, event.system_time);
        assert(answer == event.presentation());
        (document, answer)
    } else {
        (None, None)
    }
}

/// In particular an older body cannot make a redacted answer comparable
/// or contribute its own position or recording time.
fn redaction_does_not_fall_through<B>(body: B, position: u64, time: i64, at: i64)
    requires at < i64::MAX,
{
    let rows: [Event<B, ()>; 2] = [
        Event { op: Operation::Redacted, position, system_time: Timestamp(time),
            lower: i64::MIN, upper: i64::MAX },
        Event { op: Operation::Put(body), position: 0, system_time: Timestamp(i64::MIN),
            lower: i64::MIN, upper: i64::MAX },
    ];
    let (ordinary, receipt) = read(&rows, at, None);
    assert(wins(coordinates(rows@), at, None, 0));
    assert(ordinary is None);
    assert(receipt == Some(ReceiptVersion::Redacted { position, system_time: Timestamp(time) }));
}

fn selected(rows: &[Coordinate], valid: i64, system: Option<i64>) -> (out: Option<&Coordinate>)
    ensures
        out is Some <==> (exists|i: int| #[trigger] wins(rows@, valid, system, i)),
        forall|i: int| #[trigger] wins(rows@, valid, system, i) ==> out == Some(&rows@[i]),
{
    let read = |row: &Coordinate| -> (result: Coordinate)
        ensures result == *row,
    {
        *row
    };
    select(rows, valid, system, read, Ghost(rows@))
}

spec fn decisive(rows: Seq<Coordinate>, valid: i64, system: Option<i64>) -> bool {
    valid == i64::MAX || !clear(rows, valid, system, rows.len() as int)
}

/// A prefix with a covering row or a visible erase determines the exact
/// winner regardless of the older history. No interval covers the open
/// upper sentinel, even if the whole history is retained.
proof fn prefix_suffices(
    prefix: Seq<Coordinate>, tail: Seq<Coordinate>, valid: i64, system: Option<i64>, i: int,
)
    requires decisive(prefix, valid, system),
    ensures wins(prefix + tail, valid, system, i) == wins(prefix, valid, system, i),
{
    if 0 <= i < prefix.len() {
        assert((prefix + tail)[i] == prefix[i]);
        if clear(prefix, valid, system, i) {
            assert forall|j: int| 0 <= j < i implies
                !(#[trigger] (prefix + tail)[j]).active(valid, system) by {
                assert((prefix + tail)[j] == prefix[j]);
            }
        }
        if clear(prefix + tail, valid, system, i) {
            assert forall|j: int| 0 <= j < i implies
                !(#[trigger] prefix[j]).active(valid, system) by {
                assert((prefix + tail)[j] == prefix[j]);
            }
        }
    }
    if i >= prefix.len() && clear(prefix + tail, valid, system, i) {
        assert forall|j: int| 0 <= j < prefix.len() implies
            !(#[trigger] prefix[j]).active(valid, system) by {
            assert((prefix + tail)[j] == prefix[j]);
        }
    }
}

/// Necessity for the language of arbitrary older coordinate sequences.
/// A single older put distinguishes every prefix that fails to settle.
proof fn exact_stop(prefix: Seq<Coordinate>, valid: i64, system: Option<i64>)
    ensures
        decisive(prefix, valid, system) <==>
            (forall|tail: Seq<Coordinate>, i: int|
                #[trigger] wins(prefix + tail, valid, system, i) == wins(prefix, valid, system, i)),
{
    if decisive(prefix, valid, system) {
        assert forall|tail: Seq<Coordinate>, i: int| #[trigger] wins(prefix + tail, valid, system, i)
            == wins(prefix, valid, system, i) by {
            prefix_suffices(prefix, tail, valid, system, i);
        }
    } else {
        let old = Coordinate { system: i64::MIN, lower: i64::MIN, upper: i64::MAX, erase: false };
        let tail = seq![old];
        let i = prefix.len() as int;
        assert(clear(prefix + tail, valid, system, i));
        assert(wins(prefix + tail, valid, system, i));
        assert(!wins(prefix, valid, system, i));
    }
}

fn stop_after(rows: &[Coordinate], end: usize, valid: i64, system: Option<i64>)
    requires end <= rows@.len(), decisive(rows@.take(end as int), valid, system),
{
    let prefix = &rows[..end];
    let full = selected(rows, valid, system);
    let shortened = selected(prefix, valid, system);
    assert(prefix@ + rows@.skip(end as int) =~= rows@);
    assert forall|i: int| #[trigger] wins(rows@, valid, system, i)
        == wins(prefix@, valid, system, i) by {
        prefix_suffices(prefix@, rows@.skip(end as int), valid, system, i);
    }
    if let Some(_) = full {
        let ghost i = choose|i: int| wins(rows@, valid, system, i);
        assert(wins(prefix@, valid, system, i));
        assert(prefix@[i] == rows@[i]);
        assert(full == Some(&rows@[i]));
        assert(shortened == Some(&prefix@[i]));
    } else if let Some(_) = shortened {
        let ghost i = choose|i: int| wins(prefix@, valid, system, i);
        assert(wins(rows@, valid, system, i));
        assert(false);
    }
    assert(full == shortened);
}

fn erase_respects_both_cuts() {
    let newest = Coordinate { system: 7, lower: 2, upper: 4, erase: false };
    let barrier = Coordinate { system: 6, lower: 0, upper: 0, erase: true };
    let original = Coordinate { system: 5, lower: 0, upper: 9, erase: false };
    let rows = [newest, barrier, original];
    let before = selected(&rows, 3, Some(5));
    let erased = selected(&rows, 3, Some(6));
    let restored = selected(&rows, 2, Some(7));
    let upper = selected(&rows, 4, None);
    assert(wins(rows@, 3, Some(5), 2));
    assert(wins(rows@, 2, Some(7), 0));
    assert(before == Some(&original));
    assert(erased is None);
    assert(restored == Some(&newest));
    assert(upper is None);
}

}

fn main() {}
