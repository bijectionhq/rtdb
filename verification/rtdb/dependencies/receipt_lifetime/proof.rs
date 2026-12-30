#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;
extern crate self as logkeeper_law;
extern crate self as rtdb_value;

extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
#[path = "../../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../../rust/crates/scalar/src/varint.rs"]
mod varint;

#[path = "../../../../rust/crates/storage-encoding/src/submessage.rs"]
mod submessage;

#[path = "../../../../rust/crates/storage-encoding/src/sequence.rs"]
pub mod sequence;

#[path = "../../../../rust/crates/tx/src/transact/receipts/body.rs"]
mod body;

#[path = "../../../../rust/crates/tx/src/transact/recorded.rs"]
mod recorded;

#[path = "../../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../../rust/crates/value/src/error/same_kind.rs"]
mod same_kind;
#[path = "../../../../rust/crates/value/src/error/code.rs"]
pub mod code;
pub mod error {
    pub use crate::code::*;
    pub use crate::kind::*;
    pub(crate) use crate::same_kind;
}

/// A kind's name, which every proof here passes over.
mod named {
    impl crate::kind::Kind {
        pub fn name(&self) -> &'static str { "" }
    }
}

#[path = "../../../../rust/crates/tx/src/transact/refusal_label.rs"]
mod refusal_label;

#[path = "../../../../rust/crates/tx/src/transact/failed_guards.rs"]
mod failed_guards;

#[path = "../../../../rust/crates/tx-contract/src/transaction_api/settlement.rs"]
pub(crate) mod transaction;

mod transaction_api {
    pub(crate) use super::transaction as settlement;
}

#[path = "../../../../rust/crates/tx/src/transact/answer.rs"]
mod answer;

#[path = "../../../../rust/crates/tx/src/transact/answer_writer.rs"]
mod answer_writer;

#[path = "../../../../verification/verus/receipt_visibility/storage.rs"]
mod storage;

// Mounted directly from Cargo and Lake's common Logkeeper commit by
// run_area.py --logkeeper-objects. No local model of the lease is used.
mod equality;
mod segment;
mod settlement;
mod acceptance;
mod head;
mod lease;
mod witnessed_time;
mod positions;
pub use positions::Lsn;
pub use witnessed_time::*;
pub use settlement::*;
pub use lease::*;
pub use segment::timer_precision;

#[path = "../../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../../rust/crates/domain/src/lapse/deadline.rs"]
mod deadline;

#[path = "../../../../rust/crates/domain/src/lapse/witnessed.rs"]
mod witnessed;

#[path = "../../../../rust/crates/fold-persisted/src/witness.rs"]
mod witness;

#[path = "../../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;

#[path = "../../../../rust/crates/domain/src/retry_identity/ledger.rs"]
mod ledger;

#[path = "../../../../rust/crates/domain/src/retry_identity/slot.rs"]
mod retry_identity;

#[path = "../../../../rust/crates/reclaim/src/kernel_step.rs"]
mod kernel_step;

extern crate self as rtdb_format;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_read;
extern crate self as rtdb_query;

extern crate self as rtdb_frame_evidence;
extern crate self as rtdb_history;
extern crate self as rtdb_domain;

pub mod basis {
    pub use crate::interval::{RestoreLink, UndoneSpan};
    pub use crate::reverse::{RestoreBoundary, RestoreStep};
    pub(crate) use crate::marker_bytes;
    pub(crate) use crate::reverse;
}

#[path = "../../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod coord;

#[path = "../../../../rust/crates/storage-encoding/src/restore_interval.rs"]
mod interval;

#[path = "../../../../rust/crates/history/src/basis/reverse.rs"]
mod reverse;

pub mod lineage {
    pub use crate::interval::RestoreMark;
}

#[path = "../../../../rust/crates/history/src/basis/marker_bytes.rs"]
mod marker_bytes;

#[path = "../../../../rust/crates/frame-evidence/src/frame_header/restored.rs"]
mod restored;

pub mod frame_header {
    pub use crate::restored::RestoredControlFields;
}

#[path = "../../../../rust/crates/reclaim-ledger/src/receipt_seals/address.rs"]
mod restore_address;

#[path = "../../../../verification/verus/restore_spans/width.rs"]
mod width;
mod opening;

#[path = "../../../../rust/crates/fold-persisted/src/history/restore/chain.rs"]
mod chain;

#[path = "../../../../rust/crates/fold-persisted/src/history/restore/lookup.rs"]
mod lookup;

#[path = "../../../../rust/crates/storage-encoding/src/id/place.rs"]
mod place;

mod id {
    pub use crate::place::Place;
}

#[path = "../../../../rust/crates/fold-core/src/temporal/time_map/address.rs"]
mod address;

#[path = "../../../../rust/crates/fold-core/src/ancestry.rs"]
mod ancestry;

#[path = "../../../../rust/crates/domain/src/cut_selection.rs"]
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

#[path = "../../../../rust/crates/query/src/judge/judge_step.rs"]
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

/// While a retained receipt answers a retry at some witness, collection at that witness keeps the pack its decision's
/// frame is in: the frame's time is at most the pack's last, and no receipt outlives `longest`.
fn evidence_outlives_receipt(
    decided: Timestamp, retention: (u64, u32), last: Timestamp, longest: (u64, u32), witnessed: Option<Timestamp>,
)
    requires
        decided.0 <= last.0,
        deadline::nanoseconds(retention) <= deadline::nanoseconds(longest),
{
    let receipt = deadline::expired_deadline(decided, retention, witnessed);
    let evidence = deadline::answering(last, longest, witnessed);
    proof {
        if evidence is Ended {
            let horizon = Timestamp(deadline::fence(decided, retention) as i64);
            assert(deadline::fence(decided, retention) <= deadline::fence(last, longest));
            assert(deadline::within(decided, longest, horizon));
        }
    }
    assert(receipt is None ==> !(evidence is Ended));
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
    let floor = match recovered.0 {
        Some(at) => Some(witnessed::WitnessedLower::from_persisted_widened(at)),
        None => None,
    };
    let use_now = witnessed::before(end, witnessed::WitnessedUpper::from_widened(upper));
    let lease = witnessed::lapsed(end, floor);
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
        let ok = chain::valid(self.older, self.kept, id, id);
        proof {
            assert(chain::projects(self.older@, id, self.older@));
            assert(chain::projects(self.kept@, id, self.kept@));
        }
        ok
    }
}

/// Checkpoint admission precedes row decoding. A bounded key at the
/// restored floor is settled even with an absent or malformed row.
/// A perpetual slot never disappears when its answer lapses.
fn retry_after_reopen<'a, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, initial: Option<Timestamp>, span: (u64, u32),
    restores: Restores<'_>, history: &'a [Event<Recorded, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: Result<ReceiptStep<&'a [u8]>, Invalid>)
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
        forall|i: int| #[trigger] wins(coordinates(history@), valid, system, i) ==>
            (out matches Ok(ReceiptStep::Replay(bytes)) ==>
                (history@[i].op matches Operation::Put(body) && bytes@ == body.payload() && body.canonical())),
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
        let row: Retained<(&'a [u8], Timestamp)> = Retained::Expired { horizon };
        let current = row.at_deadline(key.horizon(), |body: &(&'a [u8], Timestamp)| body.1, expiry);
        assert(current == Retained::Expired { horizon });
        let result = retained::publication(Some(current), intent, |body: (&'a [u8], Timestamp)| {
            (None, body.0)
        });
        return Ok(result);
    }
    let ghost projected = |time: Timestamp| deadline::due(time, span, initial);
    assert(delivery::projects(expiry, projected));
    let named = |row: &chain::Named| -> (pair: chain::Named)
        ensures pair == *row,
    {
        *row
    };
    let mask = |p: u64| -> (hidden: bool)
        ensures hidden == restores.undone(p),
    {
        let out = lookup::done(restores.older, restores.kept, named, named, restores.inherited, lookup::Asked::Undone(p));
        proof {
            assert(chain::projects(restores.older@, named, restores.older@));
            assert(chain::projects(restores.kept@, named, restores.kept@));
        }
        out
    };
    let ghost hidden = |p: u64| restores.undone(p);
    assert(delivery::observes(mask, hidden));
    delivery::retry_at(history, valid, system, intent, key.horizon(), expiry, Ghost(projected), mask, Ghost(hidden),
        scope, key.as_bytes())
}

/// Once a bounded key expires, every row image gives the same answer,
/// even a conflicting or absent body. Recovery must carry a floor that
/// covers the planning witness. Planning time is not read on recovery.
fn compacted_retry<'a, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, planned: Timestamp, recovery: Option<Timestamp>, span: (u64, u32),
    earlier: Restores<'_>, later: Restores<'_>,
    before: &'a [Event<Recorded, U>], after: &'a [Event<Recorded, U>],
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

/// One replacement of a serving head, whatever floor it was built with. A key that some compaction may have dropped under
/// the replaced head stays refused, so its empty slot is never decided afresh. The step composes over any number of
/// replacements, because the new head covers the old one's floor.
fn replaced_head_refuses<'a, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, planned: Timestamp, held: Option<Timestamp>, built: Option<Timestamp>,
    span: (u64, u32), restores: Restores<'_>, history: &'a [Event<Recorded, U>],
    valid: i64, system: Option<i64>, intent: [u8; 32],
)
    requires
        key.valid(), restores.admitted(),
        held matches Some(lo) && planned.0 <= lo.0,
{
    let prior = witness::HeadWitness(held);
    let mut next = witness::HeadWitness(built);
    if let Some(lo) = next.owes(prior) { next.witness(lo); }
    assert(witness::covering(next.0, held));
    if ledger::expired(key.horizon(), Some(planned)) {
        let out = retry_after_reopen(scope, key, next.0, span, restores, history, valid, system, intent);
        assert(out == Ok(ReceiptStep::KeyExpired));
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
        let empty: [Event<Recorded, ()>; 0] = [];
        let expected = retry_after_reopen(scope, key, Some(h), span, restores, &empty, 0, None, intent);
        let actual = retry_after_reopen(scope, key, restored, span, restores, &empty, 0, None, intent);
        assert(expected == Ok(ReceiptStep::KeyExpired));
        assert(actual == expected <==> (restored matches Some(lo) && lo.0 >= h.0));
        assert(actual != expected ==> actual == Ok(ReceiptStep::Proceed));
    }
}

/// The replay payload comes only from the retained image. A physical
/// redaction supplies the event coordinates. An undo supplies the body's
/// recording coordinates, which must coincide for direct adapter answers.
fn one_decision(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    position: u64, time: Timestamp, restores: Restores<'_>,
    digest: [u8; 16], place: place::Place, column_key: Vec<u8>, column_namespace: Option<[u8; 32]>,
    recorded: &ledger::RetryIdentity, owner: Option<[u8; 32]>, issuer: [u8; 16],
    claimed: (u64, Timestamp), retired: bool, intent: Option<[u8; 32]>, requested: [u8; 32],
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
    let rows: [Event<Recorded, ()>; 1] = [
        Event {
            op: Operation::Put(Recorded {
                id, digest, column_key, column_namespace,
                wire, retired,
            }),
            position, system_time: time, lower: i64::MIN, upper: i64::MAX,
        },
    ];
    let redacted: [Event<Recorded, ()>; 1] = [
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
    let ghost decoded = answer::parse(payload@);
    let ghost body_late = ledger::deadline(key.wire()) is None && deadline::due(claimed.1, span, floor) is Some;
    let ghost receipt = recorded::prefix(origin.stamp()) + payload@;
    assert(first == if ledger::reached(ledger::deadline(key.wire()), floor) { Ok(ReceiptStep::KeyExpired) }
        else if scope.anchor != place || column_key@ != key.wire() || column_namespace != scope.namespace {
            Err(Invalid::Identity)
        }
        else if recorded.wire() != key.wire() || owner != scope.namespace || !shared { Err(Invalid::Identity) }
        else if decoded is None || !decoded.unwrap().agrees()
             || (intent is Some && decoded.unwrap().adapter is None) { Err(Invalid::Identity) }
        else if delivery::direct(decoded.unwrap(), retired) && claimed != (position, time) { Err(Invalid::Origin) }
        else if body_late { Ok(ReceiptStep::KeyExpired) }
        else if restores.undone(claimed.0) { Ok(ReceiptStep::RetryUnverifiable { position: claimed.0 }) }
        else if intent == Some(requested) { Ok(ReceiptStep::Replay(delivery::image(receipt))) }
        else { Ok(ReceiptStep::KeyConflict) });
    assert(first matches Ok(ReceiptStep::Replay(bytes)) ==> bytes@ == receipt &&
        recorded::parse(bytes@) == Some((origin.stamp(), payload@)) &&
        decoded is Some && decoded.unwrap().adapter is Some && claimed == (position, time));
    assert(first != Ok(ReceiptStep::Proceed));
}

spec fn recording<U>(event: Event<Recorded, U>) -> u64 {
    match event.op {
        Operation::Put(body) => body.origin().position,
        _ => event.position,
    }
}

/// A restore is observable exactly at a live, validated body. It can
/// suppress either a replay or a conflict, never resurrect an empty slot.
spec fn comparable<U>(
    scope: Scope<'_>, key: Seq<u8>,
    event: Event<Recorded, U>, horizon: Option<Timestamp>, floor: Option<Timestamp>, span: (u64, u32),
) -> bool {
    &&& event.op matches Operation::Put(body) && scope.identifies(key, body)
        && body.at_event(event.position, event.system_time)
        && (horizon is Some || deadline::due(Timestamp(body.origin().time), span, floor) is None)
    &&& !ledger::reached(horizon, floor)
}

fn exact_mask_observation<'a, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    earlier: Restores<'_>, later: Restores<'_>,
    rows: &'a [Event<Recorded, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: (Result<ReceiptStep<&'a [u8]>, Invalid>, Result<ReceiptStep<&'a [u8]>, Invalid>))
    requires key.valid(), earlier.admitted(), later.admitted(),
    ensures
        out.0 != out.1 <==> (exists|i: int|
            #[trigger] wins(coordinates(rows@), valid, system, i)
            && comparable(scope, key.wire(), rows@[i], ledger::deadline(key.wire()), floor, span)
            && earlier.undone(recording(rows@[i])) != later.undone(recording(rows@[i]))),
{
    let first = retry_after_reopen(scope, key, floor, span, earlier, rows, valid, system, intent);
    let next = retry_after_reopen(scope, key, floor, span, later, rows, valid, system, intent);
    let ghost horizon = ledger::deadline(key.wire());
    assert forall|i: int| #[trigger] wins(coordinates(rows@), valid, system, i) implies
        (first != next <==> comparable(scope, key.wire(), rows@[i], horizon, floor, span)
            && earlier.undone(recording(rows@[i])) != later.undone(recording(rows@[i]))) by {
        if !ledger::reached(horizon, floor) {
            let event = rows@[i];
            match event.op {
                Operation::Put(body) => {
                    if scope.identifies(key.wire(), body) && body.at_event(event.position, event.system_time) {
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
fn additional_restore<'a, U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    before: Restores<'_>, after: Restores<'_>, edge: chain::Named,
    rows: &'a [Event<Recorded, U>], valid: i64, system: Option<i64>, intent: [u8; 32],
) -> (out: (Result<ReceiptStep<&'a [u8]>, Invalid>, Result<ReceiptStep<&'a [u8]>, Invalid>))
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
            && !before.undone(recording(rows@[i]))
            && edge.1.cap.0 < recording(rows@[i]) < edge.1.marker.0)),
{
    proof { chain::extension(before.older@ + before.kept@, edge); }
    if !after.checked() {
        let first = retry_after_reopen(scope, key, floor, span, before, rows, valid, system, intent);
        let refused = retry_after_reopen(scope, key, floor, span, after, rows, valid, system, intent);
        return (first, refused);
    }
    let out = exact_mask_observation(scope, key, floor, span, before, after, rows, valid, system, intent);
    assert forall|i: int| #[trigger] wins(coordinates(rows@), valid, system, i) implies
        (before.undone(recording(rows@[i])) != after.undone(recording(rows@[i])) <==>
            !before.undone(recording(rows@[i])) && edge.1.cap.0 < recording(rows@[i]) < edge.1.marker.0) by {
        imposed(before, after, edge, recording(rows@[i]));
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

/// One caller's read at its own recovered cut. Consecutive reads may
/// change every field, including the restore chain and the fetched map.
struct Read<'a, U> {
    scope: Scope<'a>,
    floor: Option<Timestamp>,
    span: (u64, u32),
    restores: Restores<'a>,
    rows: &'a round::Rows<U>,
    valid: i64,
    system: Option<i64>,
    intent: [u8; 32],
}

impl<'a, U> Read<'a, U> {
    /// An accessible original is characterized without reference to a
    /// return value or to the delivery algorithm. All tests are on the
    /// selected image, including liveness at this caller's own floor.
    spec fn original(&self, key: Seq<u8>, i: int) -> bool {
        let id = round::index(self.scope, key);
        let history = self.rows.deep_view()[id];
        let event = history[i];
        &&& self.restores.admitted()
        &&& self.rows.deep_view().contains_key(id)
        &&& wins(coordinates(history), self.valid, self.system, i)
        &&& comparable(self.scope, key, event, ledger::deadline(key), self.floor, self.span)
        &&& !self.restores.undone(recording(event))
        &&& event.op matches Operation::Put(body) &&
            body::parse(body.wire@).unwrap().1.intent == Some(self.intent)
    }

    spec fn explains(&self, key: Seq<u8>, out: Round<&'a [u8]>) -> bool {
        let id = round::index(self.scope, key);
        let history = self.rows.deep_view()[id];
        let late = ledger::reached(ledger::deadline(key), self.floor);
        let admitted = self.restores.admitted();
        let present = self.rows.deep_view().contains_key(id);
        &&& !admitted ==> out == Err(Invalid::Checkpoint)
        &&& admitted && late ==> out == Ok(Lookup::Found(ReceiptStep::KeyExpired))
        &&& out matches Ok(Lookup::NeedReads(missing)) ==> missing.deep_view() == set![id]
        &&& (out matches Ok(Lookup::NeedReads(_))) <==> admitted && !late && !present
        &&& out == Ok(Lookup::Found(ReceiptStep::Proceed)) <==> admitted && !late && present
            && !occupied_at(history, self.valid, self.system)
        &&& admitted && !late && present ==>
            forall|i: int| #[trigger] wins(coordinates(history), self.valid, self.system, i) ==>
                out == completed(delivery::expected_at(history[i].presentation(), self.intent,
                    ledger::deadline(key), |time: Timestamp| deadline::due(time, self.span, self.floor),
                    |p: u64| self.restores.undone(p), self.scope, key))
        &&& (out matches Ok(Lookup::Found(ReceiptStep::Replay(_)))) <==>
            (exists|i: int| #[trigger] self.original(key, i))
        &&& forall|i: int| #[trigger] self.original(key, i) ==>
            (history[i].op matches Operation::Put(body) &&
                (out matches Ok(Lookup::Found(ReceiptStep::Replay(bytes))) && bytes@ == body.payload()) &&
                body.canonical() &&
                (body.answer().adapter matches Some(a) && body.answer().outcome.agrees(a)) &&
                body.origin().position == history[i].position &&
                Timestamp(body.origin().time) == history[i].system_time)
    }
}

spec fn occupied_at<U>(history: Seq<Event<Recorded, U>>, valid: i64, system: Option<i64>) -> bool {
    exists|i: int| #[trigger] wins(coordinates(history), valid, system, i) && history[i].occupied()
}

fn read_request<'a, U>(read: &Read<'a, U>, key: &ledger::RetryIdentity) -> (out: Round<&'a [u8]>)
    requires key.valid(), round::ordered(read.rows),
    ensures read.explains(key.wire(), out),
{
    let Read { scope, floor, span, restores, rows, valid, system, intent } = *read;
    let mut misses = BTreeSet::new();
    let history: &'a [Event<Recorded, U>] = if restores.checked() && key.expired_horizon(floor).is_none() {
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
    proof {
        if let Ok(Lookup::Found(ReceiptStep::Replay(bytes))) = response {
            assert(provisional == Ok(ReceiptStep::Replay(bytes)));
            assert(exists|i: int| #[trigger] wins(coordinates(history@), valid, system, i) &&
                history@[i].occupied());
            let i = choose|i: int| #[trigger] wins(coordinates(history@), valid, system, i) &&
                history@[i].occupied();
            assert(read.original(key.wire(), i));
        }
    }
    assert forall|i: int| #[trigger] read.original(key.wire(), i) implies
        (response matches Ok(Lookup::Found(ReceiptStep::Replay(_)))) by {
        assert(wins(coordinates(history@), valid, system, i));
        assert(history@[i].op is Put);
    }
    response
}


spec fn same_original<U>(a: Read<'_, U>, b: Read<'_, U>, key: Seq<u8>, i: int, j: int) -> bool {
    let p = a.rows.deep_view()[round::index(a.scope, key)][i];
    let q = b.rows.deep_view()[round::index(b.scope, key)][j];
    p.op matches Operation::Put(left) && q.op matches Operation::Put(right)
        && left.origin() == right.origin() && left.answer() == right.answer()
}

/// Every observation uses its own selected map, checkpoint, witness,
/// visibility cuts and intent. Even an invalid intermediate checkpoint
/// cannot manufacture a successful result for a later observation.
fn read_rounds<'a, U>(reads: &[Read<'a, U>], key: &ledger::RetryIdentity)
    -> (out: Vec<Round<&'a [u8]>>)
    requires
        key.valid(),
        forall|j: int| 0 <= j < reads.len() ==> round::ordered(#[trigger] reads@[j].rows),
    ensures
        out.len() == reads.len(),
        forall|j: int| 0 <= j < reads.len() ==> reads@[j].explains(key.wire(), #[trigger] out@[j]),
        forall|a: int, b: int, i: int, j: int|
            #![trigger reads@[a].original(key.wire(), i), reads@[b].original(key.wire(), j)]
            0 <= a < reads.len() && 0 <= b < reads.len()
            && reads@[a].original(key.wire(), i) && reads@[b].original(key.wire(), j)
            ==> ((out@[a] == out@[b]) <==> same_original(reads@[a], reads@[b], key.wire(), i, j)),
        forall|i: int, j: int| #![trigger reads@[i], out@[j]]
            0 <= i <= j < reads.len() && reads@[j].restores.admitted()
            && ledger::reached(ledger::deadline(key.wire()), reads@[i].floor)
            && (reads@[j].floor matches Some(w) && reads@[i].floor.unwrap().0 <= w.0)
            ==> out@[j] == Ok(Lookup::Found(ReceiptStep::KeyExpired)),
{
    let mut out = Vec::new();
    let mut n = 0;
    while n < reads.len()
        invariant
            key.valid(),
            n <= reads.len(),
            out.len() == n,
            forall|j: int| 0 <= j < reads.len() ==> round::ordered(#[trigger] reads@[j].rows),
            forall|j: int| 0 <= j < n ==> reads@[j].explains(key.wire(), #[trigger] out@[j]),
        decreases reads.len() - n,
    {
        let reply = read_request(&reads[n], key);
        out.push(reply);
        n += 1;
    }
    assert forall|a: int, b: int, i: int, j: int|
        #![trigger reads@[a].original(key.wire(), i), reads@[b].original(key.wire(), j)]
        0 <= a < reads.len() && 0 <= b < reads.len()
        && reads@[a].original(key.wire(), i) && reads@[b].original(key.wire(), j)
        implies ((out@[a] == out@[b]) <==> same_original(reads@[a], reads@[b], key.wire(), i, j)) by {
        replay_equality(reads@[a], reads@[b], key.wire(), i, j, out@[a], out@[b]);
    }
    out
}

/// The same raw replay observation at two arbitrary reads is equivalent
/// to the same original stamp and the same complete ordered answer.
/// No equality between their restore histories or row bodies is needed.
proof fn replay_equality<'a, U>(
    a: Read<'a, U>, b: Read<'a, U>, key: Seq<u8>, i: int, j: int,
    x: Round<&'a [u8]>, y: Round<&'a [u8]>,
)
    requires a.explains(key, x), b.explains(key, y), a.original(key, i), b.original(key, j),
    ensures (x == y) <==> same_original(a, b, key, i, j),
{
    let p = a.rows.deep_view()[round::index(a.scope, key)][i];
    let q = b.rows.deep_view()[round::index(b.scope, key)][j];
    if let (Operation::Put(left), Operation::Put(right)) = (p.op, q.op) {
        assert(left.canonical() && right.canonical());
        if let (Ok(Lookup::Found(ReceiptStep::Replay(s))), Ok(Lookup::Found(ReceiptStep::Replay(t)))) = (x, y) {
            assert(s@ == left.payload() && t@ == right.payload());
            if left.payload() == right.payload() {
                assert(s@.len() == s.len());
                answer::receipt_injective(left.origin(), left.answer(), right.origin(), right.answer());
                assert(s =~= t);
            }
        }
    }
}

/// A successful prefetch at that same cut discharges the only
/// dependency of this comparison. The replacement can contain an
/// arbitrary history, including a refusal, a redaction or no events.
fn repaired_read<U>(
    scope: Scope<'_>, key: &ledger::RetryIdentity, floor: Option<Timestamp>, span: (u64, u32),
    restores: Restores<'_>, mut rows: round::Rows<U>, valid: i64, system: Option<i64>,
    intent: [u8; 32], replacement: round::Fetched<U>,
)
    requires key.valid(), round::ordered(&rows),
{
    let first = read_request(&Read { scope, floor, span, restores, rows: &rows, valid, system, intent }, key);
    if let Ok(Lookup::NeedReads(request)) = first {
        let ghost id = round::index(scope, key.wire());
        assert(request.deep_view() == set![id]);
        assert(!rows.deep_view().contains_key(id));
        round::install(&mut rows, scope, key.as_bytes(), replacement);
        let last = read_request(&Read { scope, floor, span, restores, rows: &rows, valid, system, intent }, key);
        assert(!(last matches Ok(Lookup::NeedReads(_))));
        assert(rows.deep_view()[id] == replacement.events@);
        assert(last == Ok(Lookup::Found(ReceiptStep::Proceed)) <==>
            !occupied_at(replacement.events@, valid, system));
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
    let rows: [Event<Recorded, ()>; 1] = [
        Event { op: Operation::Redacted, position, system_time: time, lower: i64::MIN, upper: i64::MAX },
    ];
    let empty: [Event<Recorded, ()>; 0] = [];
    let prior = retry_after_reopen(scope, key, floor, span, restores, &rows, valid, Some(time.0), intent);
    let absent = retry_after_reopen(scope, key, floor, span, restores, &empty, valid, Some(time.0), intent);
    assert(wins(coordinates(rows@), valid, Some(time.0), 0));
    assert(prior != absent <==> restores.admitted() && !ledger::reached(ledger::deadline(key.wire()), floor));
}

}

fn main() {}
