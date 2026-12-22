#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format;
extern crate self as rtdb_value;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_typed;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../rust/crates/value/src/retry_identity/ledger.rs"]
mod ledger;

#[path = "../../../rust/crates/value/src/retry_identity/slot.rs"]
mod retry_identity;

#[path = "../../../rust/crates/value/src/id/place.rs"]
mod place;

mod id {
    pub use crate::place::Place;
}

#[path = "../../../rust/crates/format/src/event/operation.rs"]
mod event;

#[path = "../../../rust/crates/fold-persisted/src/persisted/visible/receipt.rs"]
mod receipt;

mod persisted {
    pub use crate::receipt::ReceiptVersion;
}

#[path = "../../../rust/crates/typed/src/judge/judge_step.rs"]
pub mod judge_step;

mod judge {
    pub use crate::judge_step;
}

#[path = "../../../rust/crates/tx/src/transact/receipts/retained.rs"]
mod retained;

#[path = "../../../rust/crates/fold-persisted/src/history/witness.rs"]
mod witness;

#[path = "../../../rust/crates/catalog/src/fork_cap.rs"]
mod fork_cap;

use fork_cap::ForkCap;
use ledger::RetryIdentity;
use retained::Retained;
use timestamp::Timestamp;
use vstd::prelude::*;
use witness::HeadWitness;

verus! {

// The directory of `RTDB.Core.DecidedOnce`, with its steps. `Run.sound` there proves that any run of them decides each
// slot once. Each function below runs the production decision and shows that its result is one of the steps.

/// A principal and its key.
pub struct Slot {
    pub owner: Option<[u8; 32]>,
    pub key: Seq<u8>,
}

pub open spec fn horizon(slot: Slot) -> Option<Timestamp> {
    ledger::deadline(slot.key)
}

pub struct State {
    pub next: nat,
    pub decided: spec_fn(nat) -> Option<Slot>,
    pub present: spec_fn(nat) -> bool,
    pub floor: Option<Timestamp>,
}

/// Whether the head still shows a receipt of `slot`.
pub open spec fn shows(s: State, slot: Slot) -> bool {
    exists|p: nat| #[trigger] (s.present)(p) && (s.decided)(p) == Some(slot)
}

/// `Step.decide`.
pub open spec fn decides(s: State, slot: Slot, t: State) -> bool {
    &&& !shows(s, slot)
    &&& !ledger::reached(horizon(slot), s.floor)
    &&& t == appended(s, slot)
}

pub open spec fn appended(s: State, slot: Slot) -> State {
    State {
        next: s.next + 1,
        decided: |p: nat| if p == s.next { Some(slot) } else { (s.decided)(p) },
        present: |p: nat| p == s.next || (s.present)(p),
        floor: s.floor,
    }
}

/// `Step.install`.
pub open spec fn installs(s: State, t: State) -> bool {
    &&& t.next == s.next && t.decided == s.decided
    &&& witness::covering(t.floor, s.floor)
    &&& forall|p: nat| #[trigger] (s.present)(p) && !(t.present)(p) && (s.decided)(p) is Some ==>
        dropped_lawfully(s, (s.decided)(p)->0)
}

pub open spec fn dropped_lawfully(s: State, slot: Slot) -> bool {
    exists|planned: Option<Timestamp>|
        #[trigger] ledger::reached(horizon(slot), planned) && witness::covering(s.floor, planned)
}

/// The row a lookup reads: empty, or a body or redaction written at `position`.
#[derive(Clone, Copy)]
struct Stored {
    occupied: bool,
    redacted: bool,
    opens: bool,
    undone: bool,
    position: u64,
    time: Timestamp,
}

fn row_at(same_cut: bool, row: Stored) -> (out: Result<Option<Retained<u64>>, u8>)
    ensures out == Ok::<Option<Retained<u64>>, u8>(None) <==> same_cut && !row.occupied,
{
    let lagging = || -> (error: u8) { 0 };
    let read = || -> (held: Result<Option<Retained<u64>>, u8>)
        ensures held == Ok::<Option<Retained<u64>>, u8>(None) <==> !row.occupied,
    {
        if !row.occupied {
            Ok(None)
        } else if row.redacted {
            Ok(Some(Retained::Redacted { position: row.position, system_time: row.time }))
        } else {
            Ok(Some(Retained::Body(row.position)))
        }
    };
    let open = |body: u64| -> (opened: Result<u64, u8>) { if row.opens { Ok(body) } else { Err(1) } };
    let undo = |body: &u64| -> (mark: (bool, u64, Timestamp)) { (row.undone, *body, row.time) };
    retained::selected_row(same_cut, lagging, read, open, undo)
}

/// `find_receipt_at` answers absence exactly where the slot may be decided. That the row it reads is occupied exactly
/// when the head shows a receipt of the slot is what the storage read owes (`receipt_visibility`).
fn lookup(key: &RetryIdentity, owner: Option<[u8; 32]>, held: HeadWitness, same_cut: bool, row: Stored, s: Ghost<State>)
    -> (out: Result<Option<Retained<u64>>, u8>)
    requires
        key.valid(),
        held.0 == s@.floor,
        same_cut ==> row.occupied == shows(s@, Slot { owner, key: key.wire() }),
    ensures
        out == Ok::<Option<Retained<u64>>, u8>(None) ==>
            decides(s@, Slot { owner, key: key.wire() }, appended(s@, Slot { owner, key: key.wire() })),
        same_cut && !shows(s@, Slot { owner, key: key.wire() })
            && !ledger::reached(ledger::deadline(key.wire()), s@.floor)
            ==> out == Ok::<Option<Retained<u64>>, u8>(None),
{
    let read = || -> (held: Result<Option<Retained<u64>>, u8>)
        ensures held == Ok::<Option<Retained<u64>>, u8>(None) <==> same_cut && !row.occupied,
    {
        row_at(same_cut, row)
    };
    retained::above_floor(key.expired_horizon(held.0), read)
}

/// The rows of `rtdb$receipts`: the position that decided and the horizon column compaction reads.
type Row = (u64, Option<Timestamp>);

pub open spec fn shown(rows: Seq<Row>, p: nat) -> bool {
    exists|row: Row| #[trigger] rows.contains(row) && row.0 as nat == p
}

pub open spec fn holds(s: State, rows: Seq<Row>) -> bool {
    &&& forall|p: nat| #[trigger] (s.present)(p) <==> shown(rows, p)
    &&& forall|row: Row| #[trigger] rows.contains(row) ==>
        ((s.decided)(row.0 as nat) matches Some(slot) ==> row.1 == horizon(slot))
}

proof fn contains_push(rows: Seq<Row>, last: Row, row: Row)
    ensures rows.push(last).contains(row) <==> rows.contains(row) || row == last,
{
    let longer = rows.push(last);
    if longer.contains(row) {
        let i = choose|i: int| 0 <= i < longer.len() && longer[i] == row;
        if i < rows.len() { assert(rows[i] == row); }
    }
    if rows.contains(row) {
        let i = choose|i: int| 0 <= i < rows.len() && rows[i] == row;
        assert(longer[i] == row);
    }
    if row == last { assert(longer[rows.len() as int] == row); }
}

proof fn kept(rows: Seq<Row>, live: spec_fn(Row) -> bool, row: Row)
    ensures rows.filter(live).contains(row) <==> rows.contains(row) && live(row),
    decreases rows.len(),
{
    if rows.len() == 0 {
        assert(rows.filter(live) =~= rows);
    } else {
        let earlier = rows.drop_last();
        let last = rows.last();
        kept(earlier, live, row);
        assert(rows =~= earlier.push(last));
        earlier.lemma_filter_push(last, live);
        contains_push(earlier, last, row);
        contains_push(earlier.filter(live), last, row);
    }
}

/// Compaction planned at a bound the head covers is a lawful installation.
fn compact(rows: &mut Vec<Row>, planned: HeadWitness, s: Ghost<State>) -> (after: Ghost<State>)
    requires holds(s@, old(rows)@), witness::covering(s@.floor, planned.0),
    ensures installs(s@, after@), holds(after@, final(rows)@), after@.floor == s@.floor,
{
    let read = |row: &Row| -> (answer: Option<Timestamp>)
        ensures answer == row.1,
    {
        row.1
    };
    let ghost view = |row: Row| row.1;
    let ghost before = rows@;
    let ghost live = ledger::survives(view, planned.0);
    assert(ledger::column(read, view));
    ledger::retain_unexpired(rows, planned.0, read, Ghost(view));
    let ghost t = State { present: |p: nat| shown(before.filter(live), p), ..s@ };
    proof {
        assert forall|row: Row| #[trigger] before.filter(live).contains(row) <==> before.contains(row) && live(row) by {
            kept(before, live, row);
        }
        assert forall|p: nat| #[trigger] (s@.present)(p) && !(t.present)(p) && (s@.decided)(p) is Some
            implies dropped_lawfully(s@, (s@.decided)(p)->0) by {
            assert(shown(before, p));
            let row = choose|row: Row| #[trigger] before.contains(row) && row.0 as nat == p;
            if live(row) {
                assert(before.filter(live).contains(row));
                assert(shown(before.filter(live), p));
                assert(false);
            }
            assert(ledger::reached(horizon((s@.decided)(p)->0), planned.0));
        }
    }
    Ghost(t)
}

/// Every head that takes another's place, by a fold, a restore, a rebase, a takeover or a reload, passes
/// `keeping_witness_of`, whatever bound it was built with.
fn replace(held: HeadWitness, built: HeadWitness, s: Ghost<State>) -> (out: (HeadWitness, Ghost<State>))
    requires held.0 == s@.floor,
    ensures installs(s@, out.1@), out.1@.floor == out.0.0, out.1@.present == s@.present,
{
    let mut next = built;
    if let Some(lo) = next.owes(held) { next.witness(lo); }
    (next, Ghost(State { floor: next.0, ..s@ }))
}

/// A reopened root holds the bound it was written with.
fn reopen(held: HeadWitness, s: Ghost<State>) -> (out: HeadWitness)
    requires held.0 == s@.floor,
    ensures out.0 == s@.floor,
{
    let word = held.persisted();
    let out = witness::reopened(word);
    assert(out.0 == held.0);
    out
}

/// A fork, an imported birth and a declared loss refuse every key their source refuses, so a receipt the source
/// compacted before the birth is not decided again by the child.
fn inherit(held: Option<Timestamp>, observed: Option<Timestamp>, key: &RetryIdentity)
    requires key.valid(),
{
    let child = witness::inherited_bound(held, observed);
    let source = key.expired(held);
    let now = key.expired(observed);
    let refused = key.expired(child);
    assert(refused == (source || now));
}

/// Each slot decided in the first `through` positions is shown or refused: what `Run.sound` keeps of a directory.
pub open spec fn remembers(s: State, through: nat) -> bool {
    forall|p: nat| p <= through && #[trigger] (s.decided)(p) is Some ==>
        (s.present)(p) || ledger::reached(horizon((s.decided)(p)->0), s.floor)
}

/// `t` is a birth's directory: the source's receipts through the cut, under a bound that covers the source's.
pub open spec fn copies(s: State, t: State, cut: nat) -> bool {
    &&& witness::covering(t.floor, s.floor)
    &&& forall|p: nat| p <= cut && #[trigger] (s.present)(p) ==> (t.present)(p) && (t.decided)(p) == (s.decided)(p)
}

/// No directory that remembers a slot decides it, whatever the slot's own horizon.
proof fn remembered_is_not_decided(s: State, through: nat, p: nat, next: State)
    requires remembers(s, through), p <= through, (s.decided)(p) is Some,
    ensures !decides(s, (s.decided)(p)->0, next),
{
    if (s.present)(p) { assert(shows(s, (s.decided)(p)->0)); }
}

/// A key its source decided at or below the cut is never decided again by the child: a fork, an imported replacement and
/// a declared loss each start from such a copy.
proof fn a_birth_decides_nothing_again(s: State, t: State, cut: nat, p: nat, next: State)
    requires remembers(s, cut), copies(s, t, cut), p <= cut, (s.decided)(p) is Some,
    ensures !decides(t, (s.decided)(p)->0, next),
{
    if (s.present)(p) {
        assert((t.present)(p) && (t.decided)(p) == Some((s.decided)(p)->0));
        assert(shows(t, (s.decided)(p)->0));
    }
}

/// An installation keeps what a directory remembers, so the same holds after a compaction.
proof fn an_installation_remembers(s: State, t: State, through: nat)
    requires remembers(s, through), installs(s, t),
    ensures remembers(t, through),
{
    assert forall|p: nat| p <= through && #[trigger] (t.decided)(p) is Some implies
        (t.present)(p) || ledger::reached(horizon((t.decided)(p)->0), t.floor) by {
        assert((s.decided)(p) == (t.decided)(p));
        if (s.present)(p) && !(t.present)(p) {
            assert(dropped_lawfully(s, (s.decided)(p)->0));
        }
    }
}

/// A receipt as a file holds it.
#[derive(Clone, Copy)]
struct Recorded {
    time: Timestamp,
    position: u64,
}

/// What a child reads of a receipt in a file it inherits: the row, whole, exactly where every birth over the file cut at or
/// above it. A read and a merge both take the file's cap from `Lineage::receipt_cap`.
fn inherited(births: &[ForkCap], capped_at: u64, row: Recorded, valid_at: Timestamp) -> (shown: bool)
    ensures shown == fork_cap::admitted(births@, births@.len() as int, capped_at, row.time, row.position),
{
    match ForkCap::receipts(births, capped_at) {
        Some(cap) => {
            assert(cap.reaches(valid_at.0 as int));
            cap.includes(row.time, Some(row.position))
        }
        None => true,
    }
}

} // verus!

fn main() {}
