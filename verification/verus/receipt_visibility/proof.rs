#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format;
extern crate self as rtdb_value;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_typed;

mod persisted {
    pub use crate::receipt::ReceiptVersion;
}

mod judge {
    pub use crate::judge_step;
}

#[path = "../../../rust/crates/typed/src/judge/judge_step.rs"]
pub mod judge_step;

#[path = "../../../rust/crates/tx/src/transact/receipts/retained.rs"]
mod retained;

mod delivery;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/value/src/time/event_order.rs"]
mod event_order;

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

/// Lexicographic order of the actual sort key.
spec fn before(x: event_order::Key, y: event_order::Key) -> bool {
    x.0.0 < y.0.0 || (x.0 == y.0 && (x.1.0 < y.1.0 || (x.1.0 == y.1.0 && x.1.1 < y.1.1)))
}

spec fn earlier(left: Option<(i64, u64)>, a: u32, right: Option<(i64, u64)>, b: u32) -> bool {
    match (left, right) {
        (None, None) => a < b,
        (None, Some(_)) => true,
        (Some(_), None) => false,
        (Some((tx, i)), Some((ty, j))) => tx < ty || (tx == ty && i < j),
    }
}

/// Different source coordinates collide only if they differ on the
/// unused commit position of an already positioned event.
fn order_embedding(
    x: Timestamp, left: Option<(i64, u64)>, a: u32,
    y: Timestamp, right: Option<(i64, u64)>, b: u32,
) {
    let first = event_order::precedence(x, left, a);
    let second = event_order::precedence(y, right, b);
    assert(before(first, second) <==> x.0 < y.0 || (x == y && earlier(left, a, right, b)));
    assert(first == second <==> x == y && left == right && (left is Some || a == b));
}

/// With the unpositioned class below every signed transaction, no
/// strictly increasing nonnegative numbering can use a smaller bucket.
proof fn smallest_bucket(rank: spec_fn(Option<i64>) -> nat, tx: i64)
    requires
        rank(None) < rank(Some(i64::MIN)),
        forall|a: i64, b: i64| a < b ==> #[trigger] rank(Some(a)) < #[trigger] rank(Some(b)),
    ensures rank(Some(tx)) >= event_order::bucket(Some((tx, 0))),
    decreases tx - i64::MIN,
{
    if tx > i64::MIN {
        let prior = (tx - 1) as i64;
        smallest_bucket(rank, prior);
        assert(rank(Some(prior)) < rank(Some(tx)));
    }
}

proof fn unsigned_word_insufficient(rank: spec_fn(Option<i64>) -> nat)
    requires
        rank(None) < rank(Some(i64::MIN)),
        forall|a: i64, b: i64| a < b ==> #[trigger] rank(Some(a)) < #[trigger] rank(Some(b)),
    ensures rank(Some(i64::MAX)) > u64::MAX,
{
    smallest_bucket(rank, i64::MAX);
}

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

/// Dropping the commit position on unpositioned events makes the two
/// orders tie, even though opposite orders disclose different answers.
fn tied_unpositioned_events(time: Timestamp, a: u32, b: u32)
    requires a < b,
{
    let older = event_order::precedence(time, None, a);
    let newer = event_order::precedence(time, None, b);
    assert(older.0 == newer.0 && older.1.0 == newer.1.0 && before(older, newer));
    let put = || -> (row: Event<u64, ()>)
        ensures row.op == Operation::<u64, ()>::Put(7), row.lower == 0, row.upper == 1,
    {
        Event { op: Operation::Put(7), position: 0, system_time: time, lower: 0, upper: 1 }
    };
    let redact = || -> (row: Event<u64, ()>)
        ensures row.op is Redacted, row.lower == 0, row.upper == 1,
    {
        Event { op: Operation::Redacted, position: 0, system_time: time, lower: 0, upper: 1 }
    };
    let ordered = [redact(), put()];
    let reversed = [put(), redact()];
    let (fresh, hidden) = read(&ordered, 0, None);
    let (stale, exposed) = read(&reversed, 0, None);
    assert(wins(coordinates(ordered@), 0, None, 0));
    assert(wins(coordinates(reversed@), 0, None, 0));
    assert(fresh is None && hidden matches Some(ReceiptVersion::Redacted { .. }));
    assert(stale == Some(&7u64) && exposed matches Some(ReceiptVersion::Body { .. }));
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
