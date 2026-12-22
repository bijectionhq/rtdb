#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_law;
extern crate self as rtdb_value;

#[path = "../../../../rust/crates/value/src/varint.rs"]
mod varint;

#[path = "../../../../rust/crates/value/src/submessage.rs"]
mod submessage;

#[path = "../../../../rust/crates/tx/src/transact/receipts/body.rs"]
mod body;

#[path = "../../../../rust/crates/tx/src/transact/recorded.rs"]
mod recorded;

#[path = "../../../../rust/crates/tx/src/transact/answer.rs"]
mod answer;

#[path = "../../../../rust/crates/tx/src/transact/extension.rs"]
mod extension;

#[path = "../../../../verification/verus/receipt_visibility/framing.rs"]
mod framing;

#[path = "../../../../verification/verus/receipt_visibility/storage.rs"]
mod storage;

// Mounted directly from Cargo and Lake's common Logkeeper commit by
// run_area.py --logkeeper-objects. No local model of the lease is used.
mod segment;
mod settlement;
mod acceptance;
mod head;
mod lease;
mod witnessed_time;
pub use witnessed_time::*;
pub use settlement::*;
pub use lease::*;
pub use segment::timer_precision;

#[path = "../../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../../rust/crates/value/src/lapse/deadline.rs"]
mod deadline;

#[path = "../../../../rust/crates/fold-persisted/src/history/witness.rs"]
mod witness;

#[path = "../../../../rust/crates/value/src/big_endian.rs"]
mod big_endian;

#[path = "../../../../rust/crates/value/src/retry_identity/ledger.rs"]
mod ledger;

#[path = "../../../../rust/crates/reclaim/src/kernel_step.rs"]
mod kernel_step;

extern crate self as rtdb_format;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_typed;

extern crate self as rtdb_history;

pub mod basis {
    pub use crate::interval::{RestoreLink, UndoneSpan};
}

#[path = "../../../../rust/crates/value/src/coord/line.rs"]
mod coord;

#[path = "../../../../rust/crates/history/src/basis/interval.rs"]
mod interval;

#[path = "../../../../rust/crates/fold-persisted/src/history/restore/chain.rs"]
mod chain;

#[path = "../../../../verification/verus/restore_spans/lookup.rs"]
mod lookup;

#[path = "../../../../rust/crates/value/src/id/place.rs"]
mod place;

mod id {
    pub use crate::place::Place;
}

#[path = "../../../../rust/crates/fold-core/src/temporal/time_map/address.rs"]
mod address;

#[path = "../../../../rust/crates/fold-core/src/ancestry.rs"]
mod ancestry;

#[path = "../../../../rust/crates/value/src/cut_selection.rs"]
mod cut_selection;

mod persisted {
    pub use crate::receipt::ReceiptVersion;
}

mod judge {
    pub use crate::judge_step;
}

#[path = "../../../../rust/crates/tx/src/transact/receipts/query.rs"]
mod query;

#[path = "../../../../verification/verus/receipt_visibility/round.rs"]
mod round;

#[path = "../../../../rust/crates/fold-persisted/src/persisted/read_set/account.rs"]
mod account;

#[path = "../../../../rust/crates/fold-persisted/src/persisted/read_set/slot.rs"]
mod slot;

#[path = "../../../../rust/crates/tx/src/transact/receipts/retained.rs"]
mod retained;

#[path = "../../../../verification/verus/receipt_visibility/delivery.rs"]
mod delivery;

#[path = "../../../../rust/crates/fold-persisted/src/persisted/visible/receipt.rs"]
mod receipt;

#[path = "../../../../rust/crates/typed/src/judge/judge_step.rs"]
pub mod judge_step;

#[path = "../../../../rust/crates/fold-persisted/src/persisted/visible/selection.rs"]
mod selection;

#[path = "../../../../rust/crates/format/src/event/operation.rs"]
mod event;

use delivery::{coordinates, Event, Invalid, Recorded, Scope};
use selection::{Coordinate, select, wins};
use event::Operation;
use judge_step::ReceiptStep;
use receipt::{ReceiptVersion, selected_receipt};
use retained::Retained;
use timestamp::Timestamp;
use vstd::prelude::*;
use vstd::view::DeepView;
use std::collections::BTreeSet;
use query::Lookup;

verus! {

/// No shorter integral span is safe. Every later integral choice would
/// change the lapse observation at this very deadline.
fn tight_deadline(time: Timestamp, duration: (u64, u32), candidate: Timestamp) {
    if let Some(end) = deadline::arm(time, duration) {
        let now = deadline::expired_deadline(time, duration, Some(end));
        let later = deadline::lapsed(candidate, Some(end));
        assert(now == Some(end));
        assert(deadline::nanoseconds(duration) <= (end.0 as int - time.0) * 1_000);
        assert(candidate.0 < end.0 ==>
            (candidate.0 as int - time.0) * 1_000 < deadline::nanoseconds(duration));
        assert(candidate.0 > end.0 ==> !later);
    } else {
        assert((candidate.0 as int - time.0) * 1_000 < deadline::nanoseconds(duration));
    }
}

spec fn answers(time: Timestamp, duration: (u64, u32), floor: Option<Timestamp>) -> bool {
    deadline::due(time, duration, floor) is Some
}

/// Even if the caller asks only for the lapse bit, unequal finite
/// deadlines separate at the earlier one. All overflows are equivalent.
fn exact_clock_state(a: Timestamp, da: (u64, u32), b: Timestamp, db: (u64, u32)) {
    let x = deadline::arm(a, da);
    let y = deadline::arm(b, db);
    proof {
        if x == y {
            assert forall|w: Option<Timestamp>| #[trigger] answers(a, da, w) == answers(b, db, w) by {
                if let Some(lo) = w {}
            }
        } else {
            assert(answers(a, da, x) != answers(b, db, x) || answers(a, da, y) != answers(b, db, y));
        }
    }
}

/// A checkpoint can omit the obsolete log prefix, but not its strongest
/// widened time evidence. None is a missing floor, including at i64::MIN.
fn reopen_deadline(
    initial: Option<Timestamp>, next: Option<Timestamp>, ceiling: Timestamp, span: (u64, u32),
) {
    let mut folded = witness::HeadWitness(initial);
    if let Some(lo) = next { folded.witness(lo); }
    let recovered = witness::reopened(folded.persisted());
    let before = deadline::expired_deadline(ceiling, span, initial);
    let after = deadline::expired_deadline(ceiling, span, recovered.0);
    let added = deadline::expired_deadline(ceiling, span, next);
    assert(after == if before is Some { before } else { added });
    assert(after is Some ==> after == Some(Timestamp(deadline::fence(ceiling, span) as i64)));
}

/// The compactor, receipt reader and dropped-database hold use the same
/// cut as Logkeeper. A tombstone or a destroyed lineage also releases
/// the hold. Neither is evidence for expiration of a retry.
fn one_lapse(
    end: Timestamp, lower: Option<Timestamp>, upper: Timestamp, tombstone: bool, destroyed: bool,
) {
    let persisted = witness::HeadWitness(lower).persisted();
    let recovered = witness::reopened(persisted);
    let use_now = deadline::before(end, upper);
    let lease = deadline::lapsed(end, recovered.0);
    let retry = ledger::expired(Some(end), recovered.0);
    let hold = kernel_step::retention_hold_step(Some(end.0), tombstone, destroyed, persisted);
    let raw = witnessed_time::witness_passed(persisted, end.0);
    assert(lease == retry && retry == raw);
    assert(hold == if tombstone || destroyed || lease { None } else { Some(end.0) });
    assert(lease && use_now ==> (lower matches Some(lo) && upper.0 < lo.0));
}

/// Projected checkpoint fields. No row controls its own undo bit.
#[derive(Clone, Copy)]
struct Restores<'a> {
    older: &'a [chain::Named],
    kept: &'a [chain::Named],
    inherited: &'a [interval::UndoneSpan],
}

impl<'a> Restores<'a> {
    spec fn admitted(self) -> bool {
        &&& self.kept@.len() <= 64
        &&& self.older@.len() == 0 || self.kept@.len() == 64
        &&& chain::legal(self.older@ + self.kept@)
        &&& forall|i: int| 0 <= i < self.inherited@.len()
            ==> (#[trigger] self.inherited@[i]).cap < self.inherited@[i].marker
    }

    spec fn undone(self, p: u64) -> bool {
        !interval::clear(lookup::spans(self.older@ + self.kept@), p, 0)
            || !interval::clear(self.inherited@, p, 0)
    }

    fn checked(self) -> (ok: bool)
        ensures ok == self.admitted(),
    {
        let mut i = 0;
        while i < self.inherited.len()
            invariant
                i <= self.inherited.len(),
                forall|j: int| 0 <= j < i
                    ==> (#[trigger] self.inherited@[j]).cap < self.inherited@[j].marker,
            decreases self.inherited.len() - i,
        {
            if !self.inherited[i].valid() { return false; }
            i += 1;
        }
        let id = |row: &chain::Named| -> (pair: chain::Named)
            ensures pair == *row,
        {
            *row
        };
        chain::valid(self.older, self.kept, id, id, Ghost(self.older@), Ghost(self.kept@))
    }
}

/// Checkpoint admission precedes row decoding. A bounded key at the
/// restored floor is settled even with an absent or malformed row.
/// A perpetual slot never disappears when its answer lapses.
fn retry_after_reopen<'a, R, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, initial: Option<Timestamp>, span: (u64, u32),
    restores: Restores<'_>, history: &'a [Event<Recorded<R>, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: Result<ReceiptStep<&'a R>, Invalid>)
    requires key.valid(),
    ensures
        !restores.admitted() ==> out == Err(Invalid::Checkpoint),
        restores.admitted() && ledger::reached(ledger::deadline(key.wire()), initial)
            ==> out == Ok(ReceiptStep::KeyExpired),
        out == Ok(ReceiptStep::Proceed) <==>
            restores.admitted() && !ledger::reached(ledger::deadline(key.wire()), initial)
            && !(exists|i: int| #[trigger] wins(coordinates(history@), valid, system, i)
                && history@[i].occupied()),
        restores.admitted() && !ledger::reached(ledger::deadline(key.wire()), initial) ==>
            forall|i: int| #[trigger] wins(coordinates(history@), valid, system, i) ==>
                out == delivery::expected_at(history@[i].presentation(), intent,
                    ledger::deadline(key.wire()), |time: Timestamp| deadline::due(time, span, initial),
                    |p: u64| restores.undone(p), scope, key.wire()),
{
    if !restores.checked() { return Err(Invalid::Checkpoint); }
    let head = witness::HeadWitness(initial);
    let restored = witness::reopened(head.persisted());
    assert(restored.0 == initial);
    let expiry = |time: Timestamp| -> (out: Option<Timestamp>)
        ensures out == deadline::due(time, span, restored.0),
    {
        deadline::expired_deadline(time, span, restored.0)
    };
    if let Some(horizon) = key.expired_horizon(restored.0) {
        let row: Retained<(&'a R, Timestamp)> = Retained::Expired { horizon };
        let current = row.at_deadline(key.horizon(), |body: &(&'a R, Timestamp)| body.1, expiry);
        assert(current == Retained::Expired { horizon });
        let result = retained::publication(Some(current), intent, |body: (&'a R, Timestamp)| {
            (None, body.0)
        });
        return Ok(result);
    }
    let ghost projected = |time: Timestamp| deadline::due(time, span, initial);
    assert(delivery::projects(expiry, projected));
    let mask = |p: u64| -> (hidden: bool)
        ensures hidden == restores.undone(p),
    {
        lookup::masked(restores.older, restores.kept, restores.inherited, p)
    };
    let ghost hidden = |p: u64| restores.undone(p);
    assert(delivery::observes(mask, hidden));
    delivery::retry_at(history, valid, system, intent, key.horizon(), expiry, Ghost(projected), mask, Ghost(hidden),
        scope, key.as_bytes())
}

/// Once a bounded key expires, every row image gives the same answer,
/// even a conflicting or absent body. Recovery must carry a floor that
/// covers the planning witness. Planning time is not read on recovery.
fn compacted_retry<'a, R, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, planned: Timestamp, recovery: Option<Timestamp>, span: (u64, u32),
    earlier: Restores<'_>, later: Restores<'_>,
    before: &'a [Event<Recorded<R>, U>], after: &'a [Event<Recorded<R>, U>],
    valid: i64, system: Option<i64>, intent: [u8; 32],
)
    requires
        key.valid(), earlier.admitted(), later.admitted(),
        recovery matches Some(lo) && planned.0 <= lo.0,
{
    if ledger::expired(key.horizon(), Some(planned)) {
        let first = retry_after_reopen(scope, key, recovery, span, earlier, before, valid, system, intent);
        let last = retry_after_reopen(scope, key, recovery, span, later, after, valid, system, intent);
        assert(first == last && last == Ok(ReceiptStep::KeyExpired));
    }
}

/// Exact floor requirement for a particular reclaimed key. Every
/// smaller floor, including silence, turns an empty slot into Proceed
/// at this comparison step, even for zero retention.
fn reclaimed_floor(
    restores: Restores<'_>,
    scope: Scope<'_>, key: &ledger::RetryIdentity, restored: Option<Timestamp>, span: (u64, u32), intent: [u8; 32],
)
    requires key.valid(), restores.admitted(),
{
    if let Some(h) = key.horizon() {
        let empty: [Event<Recorded<u64>, ()>; 0] = [];
        let expected = retry_after_reopen(scope, key, Some(h), span, restores, &empty, 0, None, intent);
        let actual = retry_after_reopen(scope, key, restored, span, restores, &empty, 0, None, intent);
        assert(expected == Ok(ReceiptStep::KeyExpired));
        assert(actual == expected <==> (restored matches Some(lo) && lo.0 >= h.0));
        assert(actual != expected ==> actual == Ok(ReceiptStep::Proceed));
    }
}

/// An undo and a physical redaction expose the same position until
/// expiry. Neither a changed request nor retention can make a vacancy.
fn one_decision<R>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    position: u64, time: Timestamp, answer: R, restores: Restores<'_>,
    digest: [u8; 16], place: place::Place, column_key: Vec<u8>, column_namespace: Option<[u8; 32]>,
    recorded: &ledger::RetryIdentity, owner: Option<[u8; 32]>, issuer: [u8; 16],
    claimed: (u64, Timestamp), frameless: bool, intent: Option<[u8; 32]>, requested: [u8; 32],
    payload: Vec<u8>, fingerprint: [u8; 32],
)
    requires key.valid(), recorded.valid(), restores.admitted(),
{
    let origin = recorded::Origin {
        key: recorded.as_bytes(), database: issuer, position: claimed.0, time: claimed.1.0,
    };
    assert(origin.stamp().key == recorded.wire());
    let id = address::encode(digest, place);
    let recovered = address::decode(digest, id.as_slice());
    assert(recovered == Some(place));
    assert(id@ == address::wire(digest, scope.anchor) <==> scope.anchor == place);
    let fields = body::Fields { fingerprint, namespace: owner, intent };
    let Some(wire) = storage::kept(origin, payload.as_slice(), fields) else {
        assert(!storage::fits(origin.stamp(), payload@, fields));
        return;
    };
    proof { body::first_tag(wire@); }
    let Some(wire) = extension::attach(None, wire) else { assert(false); return; };
    let rows: [Event<Recorded<R>, ()>; 1] = [
        Event {
            op: Operation::Put(Recorded {
                id, digest, column_key, column_namespace,
                wire, answer_wire: payload, frameless, answer,
            }),
            position, system_time: time, lower: i64::MIN, upper: i64::MAX,
        },
    ];
    let redacted: [Event<Recorded<R>, ()>; 1] = [
        Event { op: Operation::Redacted, position, system_time: time, lower: i64::MIN, upper: i64::MAX },
    ];
    let first = retry_after_reopen(scope, key, floor, span, restores, &rows, 0, None, requested);
    let masked = retry_after_reopen(scope, key, floor, span, restores, &redacted, 0, None, requested);
    assert(wins(coordinates(rows@), 0, None, 0));
    assert(wins(coordinates(redacted@), 0, None, 0));
    let ghost late = if ledger::deadline(key.wire()) is Some {
        ledger::reached(ledger::deadline(key.wire()), floor)
    } else {
        deadline::due(time, span, floor) is Some
    };
    assert(masked == if late { Ok(ReceiptStep::KeyExpired) }
        else { Ok(ReceiptStep::RetryUnverifiable { position }) });
    let ghost shared = issuer == scope.local || ancestry::inherited(scope.ancestors@, issuer, claimed.0);
    assert(first == if ledger::reached(ledger::deadline(key.wire()), floor) { Ok(ReceiptStep::KeyExpired) }
        else if scope.anchor != place || column_key@ != key.wire() || column_namespace != scope.namespace {
            Err(Invalid::Identity)
        }
        else if recorded.wire() != key.wire() || owner != scope.namespace || !shared { Err(Invalid::Identity) }
        else if claimed != (position, time) { Err(Invalid::Origin) }
        else if late || restores.undone(position) { masked }
        else if intent == Some(requested) { Ok(ReceiptStep::Replay(&answer)) }
        else { Ok(ReceiptStep::KeyConflict) });
    assert(first != Ok(ReceiptStep::Proceed));
}

/// A restore is observable exactly at a live, validated body. It can
/// suppress either a replay or a conflict, never resurrect an empty slot.
spec fn comparable<R, U>(
    scope: Scope<'_>, key: Seq<u8>,
    event: Event<Recorded<R>, U>, horizon: Option<Timestamp>, floor: Option<Timestamp>, span: (u64, u32),
) -> bool {
    &&& event.op matches Operation::Put(body) && scope.identifies(key, body)
        && body.origin().position == event.position && Timestamp(body.origin().time) == event.system_time
    &&& !ledger::reached(horizon, floor)
    &&& horizon is Some || deadline::due(event.system_time, span, floor) is None
}

fn exact_mask_observation<'a, R, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    earlier: Restores<'_>, later: Restores<'_>,
    rows: &'a [Event<Recorded<R>, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: (Result<ReceiptStep<&'a R>, Invalid>, Result<ReceiptStep<&'a R>, Invalid>))
    requires key.valid(), earlier.admitted(), later.admitted(),
    ensures
        out.0 != out.1 <==> (exists|i: int|
            #[trigger] wins(coordinates(rows@), valid, system, i)
            && comparable(scope, key.wire(), rows@[i], ledger::deadline(key.wire()), floor, span)
            && earlier.undone(rows@[i].position) != later.undone(rows@[i].position)),
{
    let first = retry_after_reopen(scope, key, floor, span, earlier, rows, valid, system, intent);
    let next = retry_after_reopen(scope, key, floor, span, later, rows, valid, system, intent);
    let ghost horizon = ledger::deadline(key.wire());
    assert forall|i: int| #[trigger] wins(coordinates(rows@), valid, system, i) implies
        (first != next <==> comparable(scope, key.wire(), rows@[i], horizon, floor, span)
            && earlier.undone(rows@[i].position) != later.undone(rows@[i].position)) by {
        if !ledger::reached(horizon, floor) {
            let event = rows@[i];
            match event.op {
                Operation::Put(body) => {
                    if scope.identifies(key.wire(), body) && body.origin().position == event.position &&
                        Timestamp(body.origin().time) == event.system_time {
                        assert(event.presentation() is Some);
                    }
                },
                _ => {},
            }
        }
    }
    proof {
        if first != next {
            assert(exists|i: int| #[trigger] wins(coordinates(rows@), valid, system, i) && rows@[i].occupied());
            let i = choose|i: int| #[trigger] wins(coordinates(rows@), valid, system, i) && rows@[i].occupied();
            assert(comparable(scope, key.wire(), rows@[i], horizon, floor, span));
        }
    }
    (first, next)
}

/// Eviction changes the split but not which earlier intervals mask p.
proof fn imposed(before: Restores<'_>, after: Restores<'_>, edge: chain::Named, p: u64)
    requires
        after.older@ + after.kept@ == (before.older@ + before.kept@).push(edge),
        before.inherited@ == after.inherited@,
    ensures
        after.undone(p) == (before.undone(p) || edge.1.cap.0 < p < edge.1.marker.0),
{
    let old = lookup::spans(before.older@ + before.kept@);
    let next = lookup::spans(after.older@ + after.kept@);
    let span = interval::UndoneSpan { cap: edge.1.cap.0, marker: edge.1.marker.0 };
    assert(next =~= old.push(span));
    if interval::clear(next, p, 0) {
        assert(next[old.len() as int] == span);
        assert forall|i: int| 0 <= i < old.len() implies !interval::covers(#[trigger] old[i], p) by {
            assert(next[i] == old[i]);
        }
    } else {
        let i = choose|i: int| 0 <= i < next.len() && interval::covers(#[trigger] next[i], p);
        if i < old.len() { assert(next[i] == old[i]); }
    }
}

/// A newly restored checkpoint changes a retry precisely when its
/// selected, previously live body lies strictly inside the new gap.
/// The criterion includes conflicts, refusals and redactions.
fn additional_restore<'a, R, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    before: Restores<'_>, after: Restores<'_>, edge: chain::Named,
    rows: &'a [Event<Recorded<R>, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: (Result<ReceiptStep<&'a R>, Invalid>, Result<ReceiptStep<&'a R>, Invalid>))
    requires
        key.valid(), before.admitted(),
        after.kept@.len() <= 64 && (after.older@.len() == 0 || after.kept@.len() == 64),
        after.older@ + after.kept@ == (before.older@ + before.kept@).push(edge),
        before.inherited@ == after.inherited@,
    ensures
        !chain::accepts(chain::links(before.older@ + before.kept@), edge.0, edge.1)
            ==> out.1 == Err(Invalid::Checkpoint),
        chain::accepts(chain::links(before.older@ + before.kept@), edge.0, edge.1)
            ==> (out.0 != out.1 <==> (exists|i: int|
            #[trigger] wins(coordinates(rows@), valid, system, i)
            && comparable(scope, key.wire(), rows@[i], ledger::deadline(key.wire()), floor, span)
            && !before.undone(rows@[i].position)
            && edge.1.cap.0 < rows@[i].position < edge.1.marker.0)),
{
    proof { chain::extension(before.older@ + before.kept@, edge); }
    if !after.checked() {
        let first = retry_after_reopen(scope, key, floor, span, before, rows, valid, system, intent);
        let refused = retry_after_reopen(scope, key, floor, span, after, rows, valid, system, intent);
        return (first, refused);
    }
    let out = exact_mask_observation(scope, key, floor, span, before, after, rows, valid, system, intent);
    assert forall|i: int| #[trigger] wins(coordinates(rows@), valid, system, i) implies
        (before.undone(rows@[i].position) != after.undone(rows@[i].position) <==>
            !before.undone(rows@[i].position) && edge.1.cap.0 < rows@[i].position < edge.1.marker.0) by {
        imposed(before, after, edge, rows@[i].position);
    }
    out
}


/// A successful read can disclose an answer only at an admitted
/// checkpoint. A bounded key already settled by that checkpoint needs
/// no row. For any other key, the first absent dependency suspends the
/// read, even if a provisional computation treats a miss as a vacancy.
type Round<T> = Result<Lookup<ReceiptStep<T>, round::Slot>, Invalid>;

spec fn completed<T>(answer: Result<ReceiptStep<T>, Invalid>) -> Round<T> {
    match answer {
        Ok(step) => Ok(Lookup::Found(step)),
        Err(error) => Err(error),
    }
}

fn read_request<'a, R, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    restores: Restores<'_>, rows: &'a round::Rows<R, U>, valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: Round<&'a R>)
    requires key.valid(), round::ordered(rows),
    ensures
        !restores.admitted() ==> out == Err(Invalid::Checkpoint),
        restores.admitted() && ledger::reached(ledger::deadline(key.wire()), floor)
            ==> out == Ok(Lookup::Found(ReceiptStep::KeyExpired)),
        out matches Ok(Lookup::NeedReads(missing)) ==> missing.deep_view() == set![round::index(scope, key.wire())],
        (out matches Ok(Lookup::NeedReads(_))) <==>
            restores.admitted() && !ledger::reached(ledger::deadline(key.wire()), floor)
            && !rows.deep_view().contains_key(round::index(scope, key.wire())),
        ({
            let id = round::index(scope, key.wire());
            let history = rows.deep_view()[id];
            out == Ok(Lookup::Found(ReceiptStep::Proceed)) <==>
                restores.admitted() && !ledger::reached(ledger::deadline(key.wire()), floor)
                && rows.deep_view().contains_key(id)
                && !(exists|i: int| #[trigger] wins(coordinates(history), valid, system, i)
                     && history[i].occupied())
        }),
        ({
            let id = round::index(scope, key.wire());
            let history = rows.deep_view()[id];
            restores.admitted() && !ledger::reached(ledger::deadline(key.wire()), floor)
                && rows.deep_view().contains_key(id) ==>
                forall|i: int| #[trigger] wins(coordinates(history), valid, system, i) ==>
                    out == completed(delivery::expected_at(history[i].presentation(), intent,
                        ledger::deadline(key.wire()), |time: Timestamp| deadline::due(time, span, floor),
                        |p: u64| restores.undone(p), scope, key.wire()))
        }),
{
    let mut misses = BTreeSet::new();
    let history: &'a [Event<Recorded<R>, U>] = if restores.checked() && key.expired_horizon(floor).is_none() {
        match round::fetch(rows, scope, key.as_bytes(), &mut misses) {
            Some(row) => row.events.as_slice(),
            None => {
                assert(misses.deep_view() =~= set![round::index(scope, key.wire())]);
                &[]
            },
        }
    } else {
        &[]
    };
    let provisional = retry_after_reopen(scope, key, floor, span, restores, history, valid, system, intent);
    let response = query::answer(provisional, misses);
    assert(misses@.len() == 0 ==> response == completed(provisional));
    response
}


/// A successful prefetch at that same cut discharges the only
/// dependency of this comparison. The replacement can contain an
/// arbitrary history, including a refusal, a redaction or no events.
fn repaired_read<R, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    restores: Restores<'_>, mut rows: round::Rows<R, U>, valid: i64, system: Option<i64>,
    intent: [u8; 32], replacement: round::Fetched<R, U>,
)
    requires key.valid(), round::ordered(&rows),
{
    let first = read_request(scope, key, floor, span, restores, &rows, valid, system, intent);
    if let Ok(Lookup::NeedReads(request)) = first {
        let ghost id = round::index(scope, key.wire());
        assert(request.deep_view() == set![id]);
        assert(!rows.deep_view().contains_key(id));
        round::install(&mut rows, scope, key.as_bytes(), replacement);
        let last = read_request(scope, key, floor, span, restores, &rows, valid, system, intent);
        assert(!(last matches Ok(Lookup::NeedReads(_))));
        assert(last == Ok(Lookup::Found(ReceiptStep::Proceed)) <==>
            !(exists|i: int| #[trigger] wins(coordinates(replacement.events@), valid, system, i)
                && replacement.events@[i].occupied()));
    }
}

/// At every representable valid instant, skipping an unknown slot
/// loses a distinction exactly when the accepted checkpoint leaves the
/// key live. Absence and a single redacted occupancy suffice as witnesses.
fn need_for_information(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    restores: Restores<'_>, valid: i64, time: Timestamp, position: u64, intent: [u8; 32],
)
    requires key.valid(), valid < i64::MAX,
{
    let rows: [Event<Recorded<u64>, ()>; 1] = [
        Event { op: Operation::Redacted, position, system_time: time, lower: i64::MIN, upper: i64::MAX },
    ];
    let empty: [Event<Recorded<u64>, ()>; 0] = [];
    let prior = retry_after_reopen(scope, key, floor, span, restores, &rows, valid, Some(time.0), intent);
    let absent = retry_after_reopen(scope, key, floor, span, restores, &empty, valid, Some(time.0), intent);
    assert(wins(coordinates(rows@), valid, Some(time.0), 0));
    assert(prior != absent <==> restores.admitted() && !ledger::reached(ledger::deadline(key.wire()), floor));
}

}

fn main() {}
