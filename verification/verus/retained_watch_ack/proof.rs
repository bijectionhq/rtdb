#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;
extern crate self as rtdb_log;
extern crate self as rtdb_history;
extern crate self as rtdb_value;
extern crate self as rtdb_tx;
extern crate self as rtdb_typed;
extern crate self as rtdb_format;
extern crate self as rtdb_fold_core;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_row_deadlines;

// The native Receipt and Evidence declarations are checked directly.
// Payloads which no checked function inspects, compares or constructs
// have separate opaque carriers here. Each may vary independently.
pub struct Payload<const FIELD: usize>(Vec<u8>);
mod hash { pub type Digest = [u8; 32]; }
mod id { pub type TableRef = crate::Payload<31>; }
mod row_deadlines { pub mod reactions { pub type MaskedPlaces = crate::Payload<32>; } }
mod fence { pub type FenceState = crate::Payload<0>; }
mod event { pub type EventAdmission = crate::Payload<1>; }
mod error { pub type Anomaly = crate::Payload<11>; }
mod submit {
    pub use crate::submission_evidence::Evidence;
    pub type Head = crate::Payload<2>;
    pub type Branch = crate::Payload<3>;
    pub type AddResult = crate::Payload<4>;
    pub type RowDeadlineEdited = crate::Payload<5>;
    pub type RowDeadlineCancelled = crate::Payload<6>;
    pub type BoundGroup = crate::Payload<7>;
    pub type Refusal = crate::Payload<8>;
    pub type Guard = crate::Payload<9>;
    pub type CancelledDeadline = crate::Payload<10>;
    pub mod decision { pub type Binding = crate::Payload<30>; }
}
mod transaction_api {
    pub(crate) mod settlement {
        pub(crate) use crate::settlement::request_only;
        pub type Outcome = crate::settlement::Ordered<Vec<usize>, crate::error::Anomaly>;
    }
}

#[path = "../../../rust/crates/typed/src/submit/evidence.rs"]
mod submission_evidence;
#[path = "../../../rust/crates/typed/src/submit/reply_cut.rs"]
mod reply_cut;
#[path = "../../../rust/crates/tx/src/model/receipt.rs"]
mod receipt;

#[path = "../../../rust/crates/tx/src/family/request/canonical.rs"]
mod canonical;
mod transact {
    pub use crate::{canonical::RecordedRequest, judged, receipt::Receipt};
    pub type ResolvedTransact = crate::Payload<24>;
}

#[path = "../../../rust/crates/writer/src/pipeline/writer/stages/binding.rs"]
mod binding;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;
#[path = "../../../rust/crates/value/src/retry_identity/ledger.rs"]
mod ledger;
#[path = "../../../rust/crates/value/src/retry_identity/slot.rs"]
mod slot;
mod retry_identity {
    pub use crate::{ledger::RetryIdentity, slot::same_slot};
}
use retry_identity::RetryIdentity;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
mod coord {
    pub use crate::{cut::{Cut, DatabaseId, TimedCut}, line::{Version, WriterEpoch}};
}

#[path = "../../../rust/crates/value/src/position/key.rs"]
mod position;
#[path = "../../../rust/crates/tx/src/model/identity.rs"]
mod identity;
#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/tx/src/model/slot_order.rs"]
mod slot_order;
#[path = "../../../rust/crates/tx/src/transaction_api/settlement.rs"]
mod settlement;
use identity::TxKey;
#[path = "../../../rust/crates/writer/src/speculation/order.rs"]
mod order;
#[path = "../../../rust/crates/writer/src/speculation/applied.rs"]
mod applied;
#[path = "../../../rust/crates/writer/src/speculation/adoption.rs"]
mod adoption;
mod apply;

#[path = "../../../rust/crates/history/src/frame_header/version_line.rs"]
mod version_line;

#[path = "../../../rust/crates/writer/src/pipeline/writer/stages/reply.rs"]
mod reply;
#[path = "../../../rust/crates/writer/src/pipeline/writer/stages/sparse.rs"]
mod sparse;
mod delay;

#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/log/src/segment_log/record_frame.rs"]
mod record_frame;
#[path = "../../../rust/crates/log/src/segment_log/charge.rs"]
mod charge;

mod segment_log {
    pub use crate::charge::retained_charge;
    pub type IdleTimeSample = crate::Payload<25>;
}

#[path = "../../../rust/crates/writer/src/acknowledged.rs"]
mod acknowledged;
// What the sending seat lends the publish path.
#[path = "../../../rust/crates/log/src/seat/held.rs"]
mod held;
mod seat { pub use crate::held::PacketsHeldNow; }
use held::PacketsHeldNow;
// Whose decisions this database's history holds.
#[path = "../../../rust/crates/value/src/cut_selection.rs"]
mod cut_selection;
#[path = "../../../rust/crates/fold-core/src/ancestry.rs"]
mod ancestry;
// The writer and transaction fold share the native mutable frame.
// The paired payloads below are borrowed without inspecting their internals.
use std::sync::Arc;
use line::Version;
type Binding = Payload<12>;
use transact::ResolvedTransact;
// The one value that holds a record with the rows staged from it, and the batch the pending queue keeps of it.
#[path = "../../../rust/crates/tx/src/transact/judged.rs"]
pub mod judged;
#[path = "../../../rust/crates/tx/src/replay/batch.rs"]
mod batch;
use batch::StagedBatch;
type StagedWrite = Payload<13>;
type DbHead = Payload<14>;
type Record = Payload<16>;
type Sections = Payload<17>;
type FrameCoordinates = Payload<26>;
type FoldedWitness = Payload<27>;
mod lineage { pub type ForkGenesis = crate::Payload<28>; }
use line::WriterEpoch;
#[path = "../../../rust/crates/log/src/segment_log/entry.rs"]
mod entered;
use entered::Entry;

// The writer's Append is checked verbatim. Its log position is
// copied opaquely using RTDB's local carrier for the physical number.
use line::Lsn;
use timestamp::Timestamp;
use std::collections::BTreeMap;
type Admission = Payload<15>;
type RowRemovals = Payload<18>;
type RestoredDeadlines = Payload<29>;
type ExpiryDeadline = Payload<19>;
mod log_entry { pub type GenesisAppend = crate::Payload<20>; }
mod history { pub type IndexHead = crate::Payload<21>; }
mod erasure { pub type LedgerMark = crate::Payload<22>; }
mod speculation { pub type HeadDecision = crate::Payload<23>; }
// The pack rule and the evidence that due packs were kept are checked verbatim.
#[path = "../../../rust/crates/writer/src/pipeline/cut_evidence/packs.rs"]
mod packs;
use packs::{FullEvidence, PackSpan, RolledEvidence, obligations, packs_due};
#[path = "../../../rust/crates/writer/src/pipeline/writer/stages/publish_order.rs"]
mod publish_order;
#[path = "../../../rust/crates/writer/src/pipeline/writer/stages/answer.rs"]
mod answer;
use answer::Answer;
#[path = "../../../rust/crates/writer/src/pipeline/seat/recovery_cause.rs"]
mod recovery_cause;
use recovery_cause::RecoveryCause;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/writer/src/pipeline/writer/recovery/failure.rs"]
mod failure;
#[path = "../../../rust/crates/writer/src/pipeline/seat/occupancy.rs"]
mod occupancy;
// The writer seat's phases and transitions are checked verbatim; their machine step is `phase::seat_step`.
#[path = "../../../rust/crates/writer/src/pipeline/seat/phase.rs"]
mod phase;
use phase::{SeatEvent, SeatModel, ack_step, seat_fresh, seat_step};
// How a submission meets the flush cut in flight is checked verbatim (`CutAction::classify` ensures `cut_action`).
#[path = "../../../rust/crates/writer/src/pipeline/writer/cut_action.rs"]
mod cut_action;
// When a write may take the append's witness interval as its commit time (`WitnessTime::of` ensures `witness_time`).
#[path = "../../../rust/crates/writer/src/pipeline/writer/witness_time.rs"]
mod witness_time;
#[path = "../../../rust/crates/writer/src/pipeline/writer/submitted.rs"]
mod pipeline;
use pipeline::Append;

type InFlight = order::Pending<StagedBatch, Arc<DbHead>>;
type PendingQueue = order::Queue<StagedBatch, Arc<DbHead>>;
#[path = "../../../rust/crates/tx/src/replay/staged.rs"]
mod staged;
use staged::StagedFrame;
#[path = "../../../rust/crates/writer/src/speculation/promotion.rs"]
mod promotion;
#[path = "../../../rust/crates/writer/src/pipeline/writer/stages/queue.rs"]
mod queue;

use acknowledged::{Cut, Frame, Settled, admits_entry, belongs_to, bind, projects, settled, takes_group};
use coord::DatabaseId;
use vstd::prelude::*;

verus! {

/// A lookup consumes the native receipt once. Marking a response cannot
/// fuse distinct original decisions or make one eligible for staging.
fn replay_observation(a: receipt::Receipt, b: receipt::Receipt, db: [u8; 16], version: u64) {
    let first = a.into_replay();
    let second = b.into_replay();
    let local = first.is_request_local();
    let original = first.original_at(db, version);
    assert(local && !original);
    assert(!a.request_local() && !b.request_local() ==> ((first == second) == (a == b)));
    let again = first.into_replay();
    assert(again == first);
}

/// An answer may fill in the refusal implied by a frameless decision.
/// The projector is deterministic on this one error. Its concrete kind
/// comparison and construction of the boxed error stay outside the proof.
fn answer_observation<F: Fn(&error::Anomaly) -> Option<submit::Refusal> + Copy>(
    a: receipt::Receipt, duplicate: receipt::Receipt, project: F,
    expected: Ghost<Option<submit::Refusal>>, db: [u8; 16], version: u64,
)
    requires
        duplicate == a,
        a.missing_refusal() matches Some(e) ==> call_requires(project, (&e,)),
        a.missing_refusal() matches Some(e) ==> forall|r: Option<submit::Refusal>|
            #[trigger] call_ensures(project, (&e,), r) ==> r == expected@,
{
    let before = a.original_at(db, version);
    let first = a.project_answer(project);
    let after = first.original_at(db, version);
    assert(before == after);
    assert(first != a ==> a.missing_refusal() is Some && first.missing_refusal() is None);
    let repeated = first.project_answer(project);
    assert(repeated == first);

    let left = repeated.into_replay();
    let right = duplicate.into_replay().project_answer(project);
    assert(left == right);
    let original = right.original_at(db, version);
    assert(!original);
}

/// The transaction may be absent from a physical append. Only a staged
/// transaction carries both request bytes and the original receipt scope.
struct Staged<'a> {
    version: u64,
    receipt: binding::Request<'a, receipt::Receipt, Option<&'a canonical::RecordedRequest>>,
}

struct Submitted<'a, F> {
    request: binding::Request<'a, RetryIdentity, F>,
    encoded: Ghost<Option<canonical::RecordedRequest>>,
}

spec fn encodes<F: Fn() -> Option<canonical::RecordedRequest>>(waiter: Submitted<F>) -> bool {
    &&& call_requires(waiter.request.body, ())
    &&& forall|r: Option<canonical::RecordedRequest>|
        #[trigger] call_ensures(waiter.request.body, (), r) ==> r == waiter.encoded@
}

spec fn attributed<F>(database: [u8; 16], staged: Option<Staged>, waiter: Submitted<F>) -> bool {
    match staged {
        None => false,
        Some(write) => binding::bound(database, write.version,
            write.receipt, waiter.request, waiter.encoded@),
    }
}

/// Compose the exact count, writer epoch and end check with the production
/// pairing loop and scoped request comparison. Encoders may fail independently.
fn bound_waiters<'a, F: Fn() -> Option<canonical::RecordedRequest>>(
    accepted: &acknowledged::Acknowledged<Option<Staged<'a>>>,
    database: [u8; 16], epoch: WriterEpoch, through: Lsn, waiters: &[Submitted<'a, F>],
)
    requires forall|i: int| 0 <= i < waiters.len() ==> encodes(#[trigger] waiters@[i]),
{
    let test = |write: &Option<Staged<'a>>, waiter: &Submitted<'a, F>| -> (yes: bool)
        requires encodes(*waiter),
        ensures yes == attributed(database, *write, *waiter),
    {
        let Some(tx) = write else { return false; };
        assert(binding::encodes_body(waiter.request.body, waiter.encoded@));
        binding::matches(database, tx.version,
            &tx.receipt, &waiter.request)
    };
    let ghost relation = |w: Option<Staged<'a>>, q: Submitted<'a, F>| attributed(database, w, q);
    let confirmed = accepted.confirms(epoch, through, waiters.len());
    assert(acknowledged::compares(accepted.frame_values(), waiters@, test, relation));
    let bound = accepted.for_waiters(waiters, test);
    let ghost frames = accepted.frame_values();
    assert((confirmed && bound) == (
        epoch == accepted.cut_value().epoch && through == accepted.cut_value().through
        && frames.len() == waiters.len()
        && forall|i: int| 0 <= i < waiters@.len() ==>
            attributed(database, (#[trigger] frames[i]).write, waiters@[i])));
    if confirmed && bound {
        assert forall|i: int| 0 <= i < waiters@.len() implies {
            let frame = (#[trigger] frames[i]).write;
            let tx = frame.unwrap();
            let waiter = waiters@[i];
            &&& frame.is_some() && !tx.receipt.source.request_local()
            &&& tx.receipt.source.basis.database.0 == database && tx.receipt.source.basis.version.0 == tx.version
            &&& tx.receipt.source.key.wire() == waiter.request.source.wire()
            &&& tx.receipt.namespace == waiter.request.namespace
            &&& tx.receipt.admission matches Some(a) ==> waiter.request.admission matches Some(b) && a@ == b@
            &&& tx.receipt.body.is_some() && waiter.encoded@.is_some()
            &&& tx.receipt.body.unwrap().wire() == waiter.encoded@.unwrap().wire()
        } by {}
    }
}

/// For any reopened row, successful publication makes the identity test on
/// the stored transaction agree with the test on the caller. Conversely the
/// caller's own slot distinguishes any different key or namespace.
fn retained_probe<F: Fn() -> Option<canonical::RecordedRequest>>(
    database: [u8; 16], tx: &Staged, caller: &Submitted<F>, row: &[u8], owner: Option<[u8; 32]>,
)
    requires encodes(*caller),
{
    assert(binding::encodes_body(caller.request.body, caller.encoded@));
    let valid = binding::matches(database, tx.version,
        &tx.receipt, &caller.request);
    let supplied = caller.request.source.as_bytes();
    let recorded = tx.receipt.source.key.as_bytes();
    let namespace = caller.request.namespace;
    let reopened = slot::same_slot(recorded, tx.receipt.namespace, row, owner);
    let requested = slot::same_slot(supplied, namespace, row, owner);
    assert(valid ==> reopened == requested);

    let own = slot::same_slot(supplied, namespace, supplied, namespace);
    let probe = slot::same_slot(recorded, tx.receipt.namespace, supplied, namespace);
    assert((own != probe) == (tx.receipt.source.key.wire() != caller.request.source.wire()
        || tx.receipt.namespace != namespace));
    assert(!probe ==> !valid);
}

/// A pending decision names one timed cut. Derive the signed live-index
/// key and physical receipt position through both partial translations.
/// No equality of the proposal, footprint, staged receipt, pending owner,
/// write or caller is assumed.
fn staged_origin<F: Fn() -> Option<canonical::RecordedRequest>>(
    owner: &identity::TxKey, last: cut::TimedCut, proposed: cut::TimedCut, footprint: Option<u64>,
    write: position::TransactionKey, tx: &Staged,
    metadata: cut::TimedCut, previous: Option<position::TransactionKey>, expected: Option<position::TransactionKey>,
    database: [u8; 16], caller: &Submitted<F>, at: u64, offset: i64,
)
    requires encodes(*caller),
{
    let receipt = tx.receipt.source.timed_cut();
    let time = tx.receipt.source.system_time;
    let placed = order::candidate_position(last, proposed, line::Version(tx.version), footprint);
    let owned = owner.matches_staged(proposed, write, tx.receipt.source, tx.receipt.namespace);
    let adopt = identity::matches_cut(proposed, receipt, write);
    assert(adopt.is_none() == (proposed == receipt && proposed.basis.version.0 > i64::MAX));
    assert((placed.is_some() && owned) == (
        proposed.after(last) && proposed == receipt && tx.receipt.source.basis.version.0 == tx.version && !tx.receipt.source.request_local()
        && (footprint.is_none() || footprint == Some(tx.version))
        && write.tx_id.0 as int == tx.version as int && write.system_time == time
        && owner.namespace == tx.receipt.namespace && owner.key.wire() == tx.receipt.source.key.wire()));
    assert(owned ==> adopt == Some(true));

    // The writer's ordered cut can be discarded between placement and
    // promotion. Projecting the batch receipt checks the same metadata,
    // predecessor and issued version, including mismatches and overflow.
    let promoted = tx.receipt.source.promotion_version(metadata, previous, expected);
    assert((owned && promoted == Some(line::Version(tx.version))) == (
        owned && proposed.basis.version.0 == tx.version && metadata == proposed && previous == expected));
    let live = receipt.basis.version().transaction_key(receipt.system_time);
    assert(owned ==> live == Some(write));
    assert(metadata == receipt ==> (identity::agrees(metadata, receipt, write) == (live == Some(write))));

    assert(binding::encodes_body(caller.request.body, caller.encoded@));
    let bound = binding::matches(database, tx.version,
        &tx.receipt, &caller.request);
    let version = tx.receipt.source.basis.position();
    let original = if tx.receipt.source.original_at(database, version) {
        version_line::position(version, offset)
    } else { None };
    assert((original == Some(at)) == (!tx.receipt.source.request_local()
        && tx.receipt.source.basis.database.0 == database
        && tx.receipt.source.basis.version.0 == at + offset));
    assert(tx.receipt.source.request_local() ==> !owned && !bound && original.is_none());
    if placed.is_some() && owned && bound {
        let version = version_line::version(at, offset);
        let key = tx.receipt.source.basis.version().transaction_key(time);
        assert(key == Some(write));
        assert((version == Some(tx.version)) == (original == Some(at)));
        assert((original == Some(at)) == (at + offset == write.tx_id.0 as int));
        assert(owner.namespace == caller.request.namespace && owner.key.wire() == caller.request.source.wire());
    }
}

/// Structural actions on the pending deque. A caller that stops before
/// releasing a checked prefix can leave the queue untouched at that turn.
enum Turn<B, M> {
    Stage(cut::TimedCut, TxKey, B, M),
    Probe(TxKey),
    Edit(usize, B, M),
    Checked(usize, line::Version, bool),
    Anchor(u64, u64, TxKey),
    Withdraw(u64),
}

/// Exercise the production deque operations over arbitrary finite histories.
/// No premises on order, cardinality, gaps, or uniqueness of offered cuts.
fn pending_history<B, M, D: Clone, E, F, G>(
    mut turns: std::collections::VecDeque<Turn<B, M>>, mut durable: D, step: F, invalid: G,
)
    where F: Fn(D, &order::Pending<B, M>) -> Result<adoption::Adopted<D>, E> + Copy,
        G: Fn() -> E + Copy,
    requires
        forall|state: D, p: order::Pending<B, M>| #[trigger] call_requires(step, (state, &p)),
        call_requires(invalid, ()),
{
    hide(order::ordered);
    let mut q = order::Queue::<B, M>::new();
    proof { assert(order::ordered(q@)) by { reveal(order::ordered); } }
    while turns.len() > 0
        invariant
            order::ordered(q@), q.indexed(),
            forall|state: D, p: order::Pending<B, M>| #[trigger] call_requires(step, (state, &p)),
            call_requires(invalid, ()),
        decreases turns.len(),
    {
        let ghost before = q@;
        match turns.pop_front().unwrap() {
            Turn::Stage(cut, key, batch, meta) => {
                let occupied = q.is_deciding(&key);
                let next = order::Pending::new(cut, key, batch, meta);
                let result = order::stage(&mut q, next);
                assert((result == Err(order::Refused::Occupied)) == occupied);
                let staged = result.is_ok();
                assert(staged == (!occupied && forall|i: int| 0 <= i < before.len() ==>
                    (#[trigger] before[i]).cut_value().basis.version.0 < cut.basis.version.0)) by {
                    reveal(order::ordered);
                    if !occupied && before.len() > 0 {
                        let j = before.len() - 1;
                        if staged {
                            assert forall|i: int| 0 <= i < before.len() implies
                                (#[trigger] before[i]).cut_value().basis.version.0 < cut.basis.version.0 by {
                                assert(before[i].cut_value().basis.version.0 <= before[j].cut_value().basis.version.0);
                            }
                        } else {
                            assert(cut.basis.version.0 <= before[j].cut_value().basis.version.0);
                        }
                    }
                }
                assert(!staged ==> q@ == before);
                assert(staged ==> q@.last().parts() == (key, batch, meta));
            },
            Turn::Probe(key) => {
                let found = q.is_deciding(&key);
                assert(found == (exists|i: int| 0 <= i < before.len() && {
                    let k = (#[trigger] before[i]).parts().0;
                    k.namespace == key.namespace && k.key.wire() == key.key.wire()
                }));
                assert forall|i: int, j: int| 0 <= i < j < before.len() implies
                    (#[trigger] before[i]).parts().0.deep_view() != (#[trigger] before[j]).parts().0.deep_view() by {
                    assert(order::names(before)[i] != order::names(before)[j]);
                }
            },
            Turn::Edit(i, batch, meta) => {
                if i < q.entries().len() {
                    let (b, m) = q.edit(i);
                    *b = batch;
                    *m = meta;
                    assert(q@[i as int].parts() ==
                        (before[i as int].parts().0, batch, meta));
                }
                assert(order::names(q@) == order::names(before));
            },
            Turn::Checked(n, through, release) => {
                let end = order::prefix(&q, n, through);
                assert(end.is_some() == order::exact(before, n as int, through));
                if end.is_some() && release {
                    let retired = order::retire(&mut q, n);
                    assert(retired@ + q@ == before);
                    assert(retired@.last().cut_value() == end.unwrap());
                    assert forall|i: int| 0 <= i < retired@.len() implies
                        (#[trigger] retired@[i]).cut_value().basis.version.0 <= through.0 by {
                        assert(retired@[i] == before[i]);
                    }
                    assert forall|i: int| 0 <= i < q@.len() implies
                        (#[trigger] q@[i]).cut_value().basis.version.0 > through.0 by {
                        assert(q@[i] == before[n + i]);
                    }
                } else {
                    assert(q@ == before);
                }
            },
            Turn::Anchor(through, repeat, probe) => {
                apply::anchored(&mut q, through, repeat, &probe, &mut durable, step, invalid, step, invalid);
            },
            Turn::Withdraw(position) => {
                let keys = order::withdraw_from(&mut q, position);
                assert forall|i: int| 0 <= i < before.len() implies
                    ((i < q@.len()) == ((#[trigger] before[i]).cut_value().basis.version.0 < position)) by {
                    if i < q@.len() {
                        assert(q@[i] == before[i]);
                    } else {
                        assert(keys@[i - q@.len()] == before[i].parts().0);
                    }
                }
            },
        }
    }
}

/// In a confirmed writer interval every waiter consumes exactly one slot.
/// Prior misses and mismatches cannot change the slot selected by later keys.
fn sparse_waiter<W>(
    accepted: acknowledged::Acknowledged<W>, epoch: WriterEpoch, through: Lsn,
    rows: std::collections::VecDeque<receipt::Receipt>, database: [u8; 16], offset: i64,
    waiters: &[RetryIdentity], extra: &RetryIdentity,
)
{
    if !accepted.confirms(epoch, through, waiters.len()) { return; }
    let group = accepted.settled();
    let (first, end) = (group.before().0 + 1, group.through().0);
    let mut answers = sparse::slots(rows, first, end, database, offset);
    let ghost valid = sparse::ordered(rows@, rows@.len() as int,
        database, first + offset, end + offset);
    let mut consumed = 0usize;
    while consumed < waiters.len()
        invariant
            consumed <= waiters.len(),
            first as int + waiters.len() == end + 1,
            valid == sparse::ordered(rows@, rows@.len() as int, database, first + offset, end + offset),
            answers.valid(),
            forall|i: int| 0 <= i ==> #[trigger] answers.item(i) ==
                if valid && consumed + i < waiters.len() { sparse::lookup(rows@, first + consumed + i + offset) } else { None },
        decreases waiters.len() - consumed,
    {
        let key = &waiters[consumed];
        let ghost prior = answers;
        let answer = answers.answer(key);
        proof {
            let at = first + consumed + offset;
            let matches = |i: int| sparse::hit(rows@, at, i)
                && rows@[i].key.wire() == key.wire();
            if valid {
                sparse::lookup_exact(rows@, first + offset, end + offset, at);
            }
            assert forall|i: int| valid && #[trigger] matches(i) implies answer == Some(rows@[i]) by {}
            if answer.is_some() {
                let i = choose|i: int| #[trigger] sparse::hit(rows@, at, i);
                assert(matches(i));
            }
            assert(answer.is_some() == (valid && exists|i: int| #[trigger] matches(i)));
        }
        consumed += 1;
        assert forall|i: int| 0 <= i implies #[trigger] answers.item(i) ==
            if valid && consumed + i < waiters.len() { sparse::lookup(rows@, first + consumed + i + offset) } else { None } by {
            assert(answers.item(i) == prior.item(i + 1));
        }
    }
    let miss = answers.answer(extra);
    assert(miss.is_none());
}

/// Even two copies of the same original are ambiguous to a serial waiter.
fn serial_choice(
    rows: Vec<receipt::Receipt>, database: [u8; 16], offset: i64, position: u64,
    requested: &RetryIdentity,
) {
    let selected = reply::unique(rows, database, offset, position, requested);
    let ghost eligible = reply::same_receipt(database, offset, position, *requested);
    assert forall|i: int| 0 <= i < rows@.len() implies
        eligible(#[trigger] rows@[i]) == (rows@[i].key.wire() == requested.wire() && !rows@[i].request_local()
            && rows@[i].basis.database.0 == database && rows@[i].basis.version.0 == position + offset) by {}
    assert(selected.is_some() == (exists|i: int| #[trigger] reply::only(rows@, eligible, i)));
    assert forall|i: int| #[trigger] reply::only(rows@, eligible, i) implies selected == Some(rows@[i]) by {}
    assert forall|i: int, j: int| 0 <= i < j < rows@.len()
        && eligible(#[trigger] rows@[i]) && eligible(#[trigger] rows@[j]) implies selected.is_none() by {
        if selected.is_some() {
            let k = choose|k: int| #[trigger] reply::only(rows@, eligible, k);
            assert(k == i && k == j);
        }
    }
}

/// At every slot after an arbitrary prefix of requests, a well-ordered
/// batch returns exactly what serial selection would return on all its
/// receipts. A malformed batch or exhausted interval withholds the reply.
fn dispatch_agreement(
    rows: Vec<receipt::Receipt>, queue: std::collections::VecDeque<receipt::Receipt>,
    database: [u8; 16], offset: i64, first: u64, end: u64,
    prefix: &[RetryIdentity], requested: &RetryIdentity,
)
    requires rows@ == queue@,
{
    let mut answers = sparse::slots(queue, first, end, database, offset);
    let ghost start = answers;
    let mut n = 0usize;
    while n < prefix.len()
        invariant
            n <= prefix.len(),
            answers.valid(),
            forall|i: int| 0 <= i ==> #[trigger] answers.item(i) == start.item(n + i),
        decreases prefix.len() - n,
    {
        let ghost prior = answers;
        let _ = answers.answer(&prefix[n]);
        n += 1;
        assert forall|i: int| 0 <= i implies #[trigger] answers.item(i) == start.item(n + i) by {
            assert(answers.item(i) == prior.item(i + 1));
        }
    }
    let from_batch = answers.answer(requested);
    let Some(at) = first.checked_add(n as u64) else { assert(from_batch.is_none()); return; };
    if at > end { assert(from_batch.is_none()); return; }
    let serial = reply::unique(rows, database, offset, at, requested);
    proof {
        let valid = sparse::ordered(rows@, rows@.len() as int, database, first + offset, end + offset);
        assert(from_batch == sparse::requested_row(start.item(n as int), *requested));
        if valid {
            let eligible = reply::same_receipt(database, offset, at, *requested);
            sparse::lookup_exact(rows@, first + offset, end + offset, at + offset);
            if from_batch.is_some() {
                let i = choose|i: int| #[trigger] sparse::hit(rows@, at + offset, i);
                assert(from_batch == Some(rows@[i]));
                assert forall|j: int| 0 <= j < rows@.len() && eligible(#[trigger] rows@[j]) implies j == i by {}
                assert(reply::only(rows@, eligible, i));
            } else if serial.is_some() {
                let i = choose|i: int| #[trigger] reply::only(rows@, eligible, i);
                assert(sparse::hit(rows@, at + offset, i));
                assert(false);
            }
        }
        assert(from_batch == if valid { serial } else { None });
    }
}

/// The queue and keeper checks do not share a representation. Any sealing
/// transformation can intervene. Confirmation succeeds exactly when the cut,
/// reply, count and every projected position agree with the drained prefix.
fn drain_and_confirm<Q, W, B, Stamp, Cost, Project>(
    staged: &mut std::collections::VecDeque<queue::Staged<Q, W>>, capacity: usize, limit: u64,
    stamp: Stamp, cost: Cost, items: Ghost<Seq<queue::Item>>,
    cut: Cut, observed: Lsn, frames: Vec<Frame<B>>, tail: [u8; 32],
    project: Project, stamps: Ghost<Seq<acknowledged::Stamp>>, owner: DatabaseId,
)
    where
        Stamp: Fn(&W) -> (Lsn, WriterEpoch),
        Cost: Fn(&queue::Staged<Q, W>) -> u64,
        Project: Fn(&B) -> (Lsn, WriterEpoch),
    requires
        queue::measured(old(staged)@, stamp, cost, items@),
        projects(frames@, project, stamps@),
{
    if staged.len() == 0 { return; }
    let (_, epoch) = stamp(&staged[0].write);
    assert(epoch == items@[0].1);
    let Some((waiters, writes, end)) = queue::drain(staged, capacity, limit, stamp, cost) else {
        assert(staged@ == old(staged)@);
        assert(capacity == 0 || items@[0].0.0 == 0);
        return;
    };
    let ghost n = writes@.len();
    assert(queue::fits(items@, capacity, limit, n as int));
    assert forall|k: int| #[trigger] queue::fits(items@, capacity, limit, k) implies k <= n by {}
    let ghost agrees = cut.epoch == items@[0].1 && cut.through == end && observed == end
        && stamps@.len() == n && forall|i: int| 0 <= i < n ==>
            (#[trigger] stamps@[i]) == (items@[i].0, items@[i].1);
    let accepted = #[verus_spec(with stamps)] acknowledged::bind(cut, observed, frames, tail, project);
    let Some(batch) = accepted else {
        assert(!agrees);
        return;
    };
    let confirmed = batch.confirms(epoch, end, waiters.len());
    assert(confirmed == agrees);
    if confirmed {
        let group = batch.settled();
        let (first, last) = (group.before().0 + 1, group.through());
        assert(group.tenure() == epoch && group.owner() == cut.database);
        assert(first == items@[0].0.0 && last == end);
        let (actual, records, digest) = batch.into_parts();
        let current = belongs_to(&actual, owner, epoch);
        assert(current == (owner == cut.database));
        assert(actual.through == observed && digest@ == tail@);
        assert(records@.len() == waiters@.len());
        assert(staged@ == old(staged)@.skip(n as int));
        assert forall|i: int| 0 <= i < n implies {
            &&& (#[trigger] records@[i]) == frames@[i]
            &&& stamps@[i].0.0 == first + i
            &&& waiters@[i] == old(staged)@[i].work
            &&& writes@[i] == old(staged)@[i].write
        } by {}
    }
}

/// Instantiate the queue projections on arbitrary controls, arbitrary byte
/// estimates and arbitrary waiter identities without a precondition.
fn take_prefix<Q>(
    staged: &mut std::collections::VecDeque<queue::Staged<Q, queue::Item>>, capacity: usize, limit: u64,
) {
    let stamp = |write: &queue::Item| -> (r: (Lsn, WriterEpoch))
        ensures r == (write.0, write.1),
    { (write.0, write.1) };
    let cost = |item: &queue::Staged<Q, queue::Item>| -> (r: u64)
        ensures r == item.write.2,
    { item.write.2 };
    let ghost items = Seq::new(staged@.len(), |i: int| staged@[i].write);
    assert(queue::measured(staged@, stamp, cost, items));
    let result = queue::drain(staged, capacity, limit, stamp, cost);
    if let Some((waiters, writes, through)) = result {
        let ghost n = writes@.len();
        assert(0 < n <= capacity && n <= items.len());
        assert(n == 1 || queue::bytes(items, n as int) <= limit);
        assert(through.0 == items[0].0.0 + n - 1);
        assert(staged@ == old(staged)@.skip(n as int));
        assert forall|i: int| 0 <= i < n implies {
            &&& (#[trigger] writes@[i]).0.0 == items[0].0.0 + i
            &&& writes@[i].1 == items[0].1
            &&& waiters@[i] == old(staged)@[i].work
        } by { assert(items[i] == old(staged)@[i].write); }
    } else {
        assert(staged@ == old(staged)@);
    }
}

/// No assumptions on the count, endpoint, reply, epoch or ordering. The caller
/// supplies exactly the position and epoch it reads from each prepared write.
fn publication<W, Project: Fn(&W) -> (Lsn, WriterEpoch)>(
    cut: Cut, observed: Lsn, frames: Vec<Frame<W>>, tail: [u8; 32], project: Project,
    stamps: Ghost<Seq<acknowledged::Stamp>>, owner: DatabaseId, epoch: WriterEpoch, through: Lsn, count: usize,
)
    requires projects(frames@, project, stamps@),
{
    let accepted = #[verus_spec(with stamps)] acknowledged::bind(cut, observed, frames, tail, project);
    let ghost eligible = observed == cut.through && 0 < frames@.len() <= observed.0
        && forall|i: int| 0 <= i < frames@.len() ==> {
            &&& #[trigger] stamps@[i].0.0 + frames@.len() == observed.0 + i + 1
            &&& stamps@[i].1 == cut.epoch
        };
    assert(accepted.is_some() == eligible);
    if let Some(batch) = accepted {
        let confirmed = batch.confirms(epoch, through, count);
        let before = batch.before();
        let group = batch.settled();
        let (first, end) = (group.before().0 + 1, group.through());
        assert(group.start() == before && group.tenure() == cut.epoch && group.owner() == cut.database);
        let held = batch.frames();
        assert(held@ == frames@);
        let (actual, published, last) = batch.into_parts();
        let belongs = belongs_to(&actual, owner, epoch);
        assert(confirmed == (through == observed && count == frames@.len() && epoch == cut.epoch));
        assert(belongs == (owner == cut.database && epoch == cut.epoch));
        assert(before.0 < observed.0 && before.0 + published@.len() == observed.0);
        assert(first == before.0 + 1 && end == observed);
        assert(confirmed ==> first + count == through.0 + 1);
        assert(last@ == tail@);
        assert forall|i: int| 0 <= i < published@.len() implies {
            &&& before.0 < stamps@[i].0.0 <= observed.0
            &&& stamps@[i].0.0 == first + i
            &&& stamps@[i].0.0 == before.0 + 1 + i
            &&& stamps@[i].1 == actual.epoch
            &&& #[trigger] published@[i].write == frames@[i].write
            &&& published@[i].charge == frames@[i].charge
            &&& published@[i].digest == frames@[i].digest
            &&& published@[i].commit == frames@[i].commit
        } by {}
    }
}

/// Every coordinate comes from the prepared append and its own entry.
/// Positions, epochs and the observed endpoint are otherwise unrestricted.
spec fn stamped(cut: Cut, observed: Lsn, frames: Seq<Frame<Append>>) -> bool {
    &&& observed == cut.through && 0 < frames.len() <= observed.0
    &&& forall|i: int| 0 <= i < frames.len() ==> {
        &&& (#[trigger] frames[i]).write.opened().0.0 + frames.len() == observed.0 + i + 1
        &&& frames[i].write.opened().2.epoch == cut.epoch
        &&& pipeline::placed(frames[i].write, cut.offset)
    }
}

/// The log settled exactly the records sealed from these frames, in order: each at the frame's own position and with the
/// frame's own plaintext commitment.
spec fn sealed_as<R>(frames: Seq<Frame<Append>>, records: Seq<R>, model: spec_fn(R) -> (Lsn, [u8; 32])) -> bool {
    &&& frames.len() == records.len()
    &&& forall|i: int| 0 <= i < frames.len() ==>
        model(#[trigger] records[i]) == (frames[i].write.opened().0, frames[i].commit)
}

/// A strictly ordered integer sequence needs at least one version per step.
proof fn separates(q: Seq<InFlight>, left: int, right: int)
    requires order::ordered(q), 0 <= left <= right < q.len(),
    ensures
        q[left].cut_value().basis.version.0 + right
        <= q[right].cut_value().basis.version.0 + left,
    decreases right - left,
{
    if left < right {
        separates(q, left, right - 1);
        assert(q[right - 1].cut_value().basis.version.0 < q[right].cut_value().basis.version.0);
    }
}

spec fn aligned(q: Seq<InFlight>, rows: Seq<StagedFrame>, offset: i64, i: int) -> bool {
    rows[i].at.0 + offset == q[i].cut_value().basis.version.0 as int
}

/// Alignment at both ends of a contiguous acknowledged interval exhausts
/// the room for gaps. This uses order on pending cuts, not an assumption
/// that the application assigned consecutive versions.
proof fn endpoints(q: Seq<InFlight>, rows: Seq<StagedFrame>, observed: u64, offset: i64)
    requires
        order::ordered(q),
        0 < rows.len() <= q.len(),
        forall|i: int| 0 <= i < rows.len() ==>
            (#[trigger] rows[i]).at.0 + rows.len() == observed + i + 1,
    ensures
        (aligned(q, rows, offset, 0) && aligned(q, rows, offset, rows.len() - 1))
            == forall|i: int| 0 <= i < rows.len() ==> #[trigger] aligned(q, rows, offset, i),
{
    let last = rows.len() - 1;
    if aligned(q, rows, offset, 0) && aligned(q, rows, offset, last) {
        assert forall|i: int| 0 <= i < rows.len() implies #[trigger] aligned(q, rows, offset, i) by {
            separates(q, 0, i);
            separates(q, i, last);
        }
    }
}

fn staged_publication<R, Read: Fn(&R) -> (Lsn, [u8; 32]), I: Fn(&InFlight) -> applied::Opening<'_> + Copy>(
    cut: Cut, observed: Lsn, frames: Vec<Frame<Append>>, tail: [u8; 32],
    settled: &[R], read: Read, model: Ghost<spec_fn(R) -> (Lsn, [u8; 32])>,
    q: &PendingQueue, inspect: I, obs: Ghost<promotion::Observation>, offset: i64, index: usize,
)
    requires order::ordered(q@), obs@.describes(inspect), acknowledged::reads(settled@, read, model@),
{
    let bound = pipeline::bind_settled(cut, observed, frames, tail, settled, read);
    let Some(batch) = bound else {
        assert(!(stamped(cut, observed, frames@) && sealed_as(frames@, settled@, model@)));
        return;
    };
    let (actual, mut records, digest) = batch.into_parts();
    let Some(rows) = promotion::pair(q, records.as_mut_slice(), inspect) else {
        assert(!obs@.covered(q@, frames@));
        assert(records@ == frames@);
        return;
    };
    assert(stamped(cut, observed, frames@) && sealed_as(frames@, settled@, model@) && obs@.covered(q@, frames@));
    assert(actual == cut && digest@ == tail@);
    assert(order::exact(q@, rows@.len() as int, frames@.last().write.opened().1));
    assert forall|i: int| 0 <= i < rows@.len() implies {
        let row = #[trigger] rows@[i];
        &&& row.at.0 + rows@.len() == observed.0 + i + 1
        &&& row.entry.epoch == cut.epoch
        &&& row.charge == frames@[i].charge
        &&& *row.entry == frames@[i].write.opened().2
        &&& q@[i].cut_value().basis.version == frames@[i].write.opened().1
    } by {}
    proof { endpoints(q@, rows@, observed.0, offset); }
    if index < rows.len() {
        let row = &rows[index];
        let version = Version(q.entries()[index].position());
        let logical = version_line::version(row.at.0, offset);
        let physical = version_line::position(version.0, offset);
        assert((logical == Some(version.0)) == (physical == Some(row.at.0)));
        assert((logical == Some(version.0)) == aligned(q@, rows@, offset, index as int));
        assert(aligned(q@, rows@, offset, 0) && aligned(q@, rows@, offset, rows@.len() - 1)
            ==> logical == Some(version.0) && physical == Some(row.at.0));
    }
}

/// For each write inside a group, not only for its last one, the rows promotion installs at position `p` are the rows of
/// the record the log acknowledged at `p`. `sealed` relates an entry to the commitment of the record sealed from it,
/// which `encode_one_captured` supplies: its body is `log_entry::encode_continuing` over the entry codec, whose decoding is
/// `entry::reopen` and `codec::laws::entry_round_trip`. `staged_from` is the contract of the transaction crate's `stage`,
/// which every decision carries from its construction. Everything between those two boundaries is decided by the functions
/// called here.
fn installed_is_acknowledged<R, Read, I, Matches>(
    cut: Cut, observed: Lsn, frames: Vec<Frame<Append>>, tail: [u8; 32],
    settled: &[R], read: Read, model: Ghost<spec_fn(R) -> (Lsn, [u8; 32])>,
    q: &PendingQueue, inspect: I, obs: Ghost<promotion::Observation>,
    matches: Matches, same: Ghost<spec_fn(StagedBatch, Entry<Record>) -> bool>,
    sealed: Ghost<spec_fn(Entry<Record>, [u8; 32]) -> bool>,
)
    where
        Read: Fn(&R) -> (Lsn, [u8; 32]), I: Fn(&InFlight) -> applied::Opening<'_> + Copy,
        Matches: Fn(&StagedFrame<'_>) -> bool,
    requires
        order::ordered(q@), obs@.describes(inspect), acknowledged::reads(settled@, read, model@),
        forall|row: StagedFrame| #[trigger] call_requires(matches, (&row,)),
        forall|row: StagedFrame, yes: bool| #[trigger] call_ensures(matches, (&row,), yes)
            ==> yes == (same@)(*row.batch, *row.entry),
        forall|i: int| 0 <= i < frames@.len() ==> (sealed@)((#[trigger] frames@[i]).write.opened().2, frames@[i].commit),
{
    let acknowledged = pipeline::bind_settled(cut, observed, frames, tail, settled, read);
    let Some(batch) = acknowledged else { return; };
    let (_, mut records, _) = batch.into_parts();
    let Some(rows) = promotion::pair(q, records.as_mut_slice(), inspect) else { return; };
    assert(staged::matches_frames(rows@, matches, same@));
    let installed = staged::bound(rows.as_slice(), matches);
    let Some(installed) = installed else { return; };
    let writes = installed.as_slice();
    assert(writes@.len() == frames@.len() == settled@.len());
    assert forall|i: int| 0 <= i < writes@.len() implies {
        let row = rows@[i];
        let record = (model@)(settled@[i]);
        &&& record.0.0 + writes@.len() == observed.0 + i + 1
        &&& row.at == record.0
        &&& (sealed@)(*row.entry, record.1)
        &&& (same@)(*row.batch, *row.entry)
        &&& *(#[trigger] writes@[i]) == *row.batch.staged()
        &&& judged::staged_from(row.batch.record(), row.batch.staged())
    } by {
        assert(obs@.paired(q@[i], frames@[i], rows@[i]));
        assert((model@)(settled@[i]) == (frames@[i].write.opened().0, frames@[i].commit));
        assert(*writes@[i] == *rows@[i].batch.staged());
    }
}

/// The publish path's stage order, composed as `publish_staged_with_evidence` threads it. A group is confirmed for
/// acknowledgement exactly when its sending seat held its own packets before install, the writer at its own epoch is current after
/// install, the packs its commit from `before` on `segment`, whose records start after `base`, makes due were kept by that
/// writer for the group's database (those of every segment fenced before `segment`, and the full packs of `segment` through
/// the group's own end), and the seat held the same packets again afterwards. The due packs are decided by
/// the shared rule over the group's own end, so no caller chooses which obligations to discharge. The confirmed token
/// names that group: its database, interval and epoch.
fn publish_stages(
    group: &Settled, first: PacketsHeldNow, current: Option<WriterEpoch>, before: Lsn, segment: u128, base: Lsn,
    rolled: Option<RolledEvidence>, full: Option<FullEvidence>, second: PacketsHeldNow,
) -> (out: Option<publish_order::ConfirmedNow>)
    ensures
        out.is_some() == (publish_order::holds_group(first, *group) && current == Some(group.tenure())
            && (obligations(before.0, group.end().0, base.0).0 ==>
                (rolled matches Some(r) && publish_order::fenced_packs(r, *group, segment)))
            && (obligations(before.0, group.end().0, base.0).1 ==>
                (full matches Some(f) && f.covers() == publish_order::own_packs(*group, segment)))
            && publish_order::holds_group(second, *group)),
        out matches Some(confirmed) ==> confirmed.group() == *group,
{
    let owned = match publish_order::owned(group, first) { Some(owned) => owned, None => return None };
    let installed = owned.installed();
    let authorized = match installed.authorized(current) { Some(authorized) => authorized, None => return None };
    let due = authorized.due(before, segment, base);
    let (rolled_due, full_due) = (due.rolled(), due.full());
    assert(rolled_due == (before.0 <= base.0));
    let kept = match due.kept(rolled, full) { Some(kept) => kept, None => return None };
    let again = match publish_order::owned(group, second) { Some(owned) => owned, None => return None };
    let confirmed = kept.confirmed(again);
    if let Some(confirmed) = &confirmed {
        let end = confirmed.acknowledge(Some(group.epoch()), Lsn(0));
        assert(end == Some(group.end()));
    }
    confirmed
}

/// From the judged entries to an applied answer, over the production functions in the order the writer calls them.
/// Whatever the log reports, an original receipt is answered only when the log settled the record sealed from the entry
/// at the receipt's own position, that entry was granted the receipt's own version, the sending seat held the group's packets
/// before and after installing it, and the serving writer's acknowledged end is the group's end. The receipt names the
/// database whose log holds the group. No premise says any of those hold, and the line that maps the receipt's version to its
/// position is the one the group was appended on.
fn answered_is_judged<R, Read: Fn(&R) -> (Lsn, [u8; 32])>(
    cut: Cut, head: Lsn, frames: Vec<Frame<Append>>, tail: [u8; 32],
    settled: &[R], read: Read, model: Ghost<spec_fn(R) -> (Lsn, [u8; 32])>,
    first: PacketsHeldNow, current: Option<WriterEpoch>, segment: u128, base: Lsn,
    rolled: Option<RolledEvidence>, full: Option<FullEvidence>, second: PacketsHeldNow,
    serving: Option<WriterEpoch>, acknowledged: Lsn,
    receipt: receipt::Receipt,
) -> (out: Option<Answer>)
    requires acknowledged::reads(settled@, read, model@),
    ensures
        out matches Some(answer) ==> {
            let i = receipt.basis.version.0 - cut.offset - (cut.through.0 - frames@.len()) - 1;
            &&& answer.receipt_value() == receipt && !receipt.request_local()
            &&& receipt.basis.database == cut.database
            &&& head == cut.through && sealed_as(frames@, settled@, model@)
            &&& 0 <= i < frames@.len()
            &&& frames@[i].write.opened().0.0 + cut.offset == receipt.basis.version.0
            &&& frames@[i].write.opened().1.0 == receipt.basis.version.0
            &&& model@(settled@[i]) == (frames@[i].write.opened().0, frames@[i].commit)
            &&& first.owner() == cut.database && first.tenure() == cut.epoch && first.at() == cut.through
            &&& second.owner() == cut.database && second.tenure() == cut.epoch && second.at() == cut.through
            &&& serving == Some(cut.epoch) && acknowledged.0 <= cut.through.0
        },
{
    let ghost cut_v = cut;
    let ghost receipt_v = receipt;
    let bound = pipeline::bind_settled(cut, head, frames, tail, settled, read);
    let batch = match bound { Some(batch) => batch, None => return None };
    let group = batch.settled();
    let confirmed = match publish_stages(&group, first, current, group.before(), segment, base, rolled, full, second) {
        Some(confirmed) => confirmed,
        None => return None,
    };
    let end = match confirmed.acknowledge(serving, acknowledged) { Some(end) => end, None => return None };
    let released = match confirmed.released(end) {
        Some(released) => released,
        None => { assert(false); return None; },
    };
    let answer = Answer::acknowledged(&released, receipt);
    proof {
        if answer.is_some() {
            let i = receipt_v.basis.version.0 - cut_v.offset - (cut_v.through.0 - frames@.len()) - 1;
            assert(0 <= i < frames@.len());
            assert(frames@[i].write.opened().0.0 + frames@.len() == cut_v.through.0 + i + 1);
            assert(model@(settled@[i]) == (frames@[i].write.opened().0, frames@[i].commit));
            assert(pipeline::placed(frames@[i].write, cut_v.offset));
        }
    }
    answer
}

/// **The reply sent for a first write names the cut of the record that this write appended, and only once that record is
/// durable.** From the judged entries to the reply, over the production functions in the order they run. The pending decision
/// owns the receipt, which promotion checks for each row of a group. The log settled the entry at the reply's own position,
/// the sending seat still held the group and the writer's acknowledged end reached the group's end. The reply then names that
/// position, never the group's, the time of the staged write, and the cut that the decision's evidence states. The key a SQL
/// session reports is that of the staged write.
fn the_sent_reply_names_its_own_record<R, Read: Fn(&R) -> (Lsn, [u8; 32])>(
    cut: Cut, head: Lsn, frames: Vec<Frame<Append>>, tail: [u8; 32],
    settled: &[R], read: Read, model: Ghost<spec_fn(R) -> (Lsn, [u8; 32])>,
    first: PacketsHeldNow, current: Option<WriterEpoch>, segment: u128, base: Lsn,
    rolled: Option<RolledEvidence>, full: Option<FullEvidence>, second: PacketsHeldNow,
    serving: Option<WriterEpoch>, acknowledged: Lsn,
    receipt: receipt::Receipt, owner: &TxKey, pending: coord::TimedCut, write: position::TransactionKey,
    namespace: Option<[u8; 32]>, stands: reply_cut::Stands<coord::TimedCut>,
) -> (out: Option<(coord::TimedCut, Option<position::TransactionKey>)>)
    requires acknowledged::reads(settled@, read, model@),
    ensures
        out matches Some((reply, sql)) ==> {
            let i = reply.basis.version.0 - cut.offset - (cut.through.0 - frames@.len()) - 1;
            &&& reply.basis.database == cut.database
            &&& 0 <= i < frames@.len() && head == cut.through
            &&& frames@[i].write.opened().1.0 == reply.basis.version.0
            &&& model@(settled@[i]) == (frames@[i].write.opened().0, frames@[i].commit)
            &&& second.owner() == cut.database && second.tenure() == cut.epoch && second.at() == cut.through
            &&& serving == Some(cut.epoch)
            &&& reply == pending && reply.system_time == write.system_time
            &&& !(stands is Unrecorded) && (stands matches reply_cut::Stands::At(stated) ==> stated == reply)
            &&& sql == Some(write)
        },
{
    let ghost original = receipt;
    if !owner.matches_staged(pending, write, &receipt, namespace) { return None; }
    let answer = match answered_is_judged(cut, head, frames, tail, settled, read, model, first, current, segment, base,
        rolled, full, second, serving, acknowledged, receipt)
    {
        Some(answer) => answer,
        None => return None,
    };
    let sent = answer.into_receipt();
    assert(sent == original);
    let same = |a: &coord::TimedCut, b: &coord::TimedCut| -> (yes: bool)
        ensures yes == (*a == *b),
    {
        a.basis.database.same(b.basis.database) && a.basis.version.0 == b.basis.version.0
            && a.system_time.0 == b.system_time.0
    };
    let sql = sent.basis.version().transaction_key(sent.system_time);
    assert(sql == Some(write)) by {
        assert(sent.basis.version.0 as int == write.tx_id.0 as int);
        assert(sent.basis.version.0 as i64 == write.tx_id.0);
    }
    match reply_cut::named(stands, sent.timed_cut(), same) {
        Some(reply) => Some((reply, sql)),
        None => None,
    }
}

/// A decision that appended nothing is answered only at a cut of the acknowledged database at or below its end, and never as a replay. What
/// comes back unanswered is the same receipt.
fn unappended_waits(receipt: receipt::Receipt, acknowledged: &answer::AcknowledgedEnd) {
    match Answer::unappended(receipt, acknowledged) {
        Ok(answer) => {
            assert(receipt.basis.database == acknowledged.end().database && !receipt.replayed
                && receipt.basis.version.0 <= acknowledged.end().version.0);
            let left = answer.into_receipt();
            assert(left == receipt);
        }
        Err(kept) => {
            assert(kept == receipt);
            assert(receipt.replayed || receipt.basis.database != acknowledged.end().database
                || acknowledged.end().version.0 < receipt.basis.version.0);
        }
    }
}

/// A receipt read back from the applied rows answers only when its decision is on this database's history and applied. The
/// parent's own decisions after the fork, and those of an unrelated database, have versions this prefix also reaches, and
/// they are refused. A cut the prefix covers is one it holds, and none it still waits for.
fn stored_receipts_are_this_historys(origin: coord::Cut, end: &answer::AcknowledgedEnd<'_>) {
    let holds = end.holds(origin);
    let covers = end.covers(origin);
    let awaits = end.awaits(origin);
    assert(covers ==> holds && !awaits);
    assert(awaits ==> !holds);
    assert(holds && origin.database != end.end().database ==>
        ancestry::inherited(end.lineage(), origin.database.0, origin.version.0)) by {
        if end.end().database.0 == origin.database.0 { assert(end.end().database == origin.database); }
    }
    proof {
        let (rows, id, p) = (end.lineage(), origin.database.0, origin.version.0);
        if rows.len() == 1 && origin.database != end.end().database && rows[0].forked_at < p {
            if end.end().database.0 == id { assert(end.end().database == origin.database); }
            if ancestry::inherited(rows, id, p) {
                let i = choose|i: int| #[trigger] ancestry::path(rows, id, p, i);
                assert(i == 0 && p <= rows[0].forked_at);
            }
            assert(!holds);
        }
    }
}

/// Every failed attempt is answered in exactly one way, and a batch the log may hold is never answered as refused.
fn failed_append_answers(kind: failure::AttemptFailureKind) {
    let refused = kind.is_definite();
    let unknown = matches!(kind.write_state().effect(), outcome::OutcomeEffect::MayHaveApplied);
    assert(refused == !unknown);
    assert(kind is Indefinite || kind is MayHold || kind is Reserving ==> unknown && !refused);
}

/// One step of a writer's acknowledged end: the seat serving under `step.0` acknowledges the confirmed group `step.1`.
pub type AckStep = (Option<u64>, (u64, u64));

/// The end and epoch of a group, as a step of the acknowledged end takes them.
spec fn step_of(group: Settled) -> (u64, u64) { (group.end().0, group.tenure().0) }

/// The acknowledged end of the writer of epoch `epoch` after the run: the left fold of production's one step
/// `publish_order::ack_move` (Lean `SuccessorCut.ackedEnd`, the fold of `ackMove`, link area `acknowledged_end`).
spec fn acked_end(start: u64, epoch: u64, run: Seq<AckStep>) -> u64
    decreases run.len(),
{
    if run.len() == 0 {
        start
    } else {
        let step = run.last();
        publish_order::ack_move(epoch, acked_end(start, epoch, run.drop_last()), step.0, step.1.0, step.1.1)
    }
}

/// Each production acknowledgement is one step of `acked_end`: on the writer the seat serves, the end
/// `ConfirmedNow::acknowledge` returns is the end after the step, and a refusal leaves it in place.
fn acknowledge_step(
    confirmed: &publish_order::ConfirmedNow, epoch: WriterEpoch, start: u64, run: Ghost<Seq<AckStep>>, acknowledged: Lsn,
) -> (out: Option<Lsn>)
    requires acknowledged.0 == acked_end(start, epoch.0, run@),
    ensures
        acked_end(start, epoch.0, run@.push((Some(epoch.0), step_of(confirmed.group())))) == match out {
            Some(end) => end.0,
            None => acknowledged.0,
        },
{
    let out = confirmed.acknowledge(Some(epoch), acknowledged);
    proof {
        let next = run@.push((Some(epoch.0), step_of(confirmed.group())));
        assert(next.drop_last() =~= run@);
        assert(next.last() == (Some(epoch.0), step_of(confirmed.group())));
    }
    out
}

/// The acknowledged end only advances along a run.
proof fn acked_monotone(start: u64, epoch: u64, run: Seq<AckStep>, k: int)
    requires 0 <= k <= run.len(),
    ensures acked_end(start, epoch, run.take(k)) <= acked_end(start, epoch, run),
    decreases run.len(),
{
    if k < run.len() {
        acked_monotone(start, epoch, run.drop_last(), k);
        assert(run.drop_last().take(k) =~= run.take(k));
    } else {
        assert(run.take(k) =~= run);
    }
}

/// A run in which the seat never serves under the writer's epoch leaves its end where it was.
proof fn acked_frozen(start: u64, epoch: u64, before: Seq<AckStep>, after: Seq<AckStep>)
    requires forall|i: int| 0 <= i < after.len() ==> (#[trigger] after[i]).0 != Some(epoch),
    ensures acked_end(start, epoch, before + after) == acked_end(start, epoch, before),
    decreases after.len(),
{
    if after.len() == 0 {
        assert(before + after =~= before);
    } else {
        let rest = after.drop_last();
        assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]).0 != Some(epoch) by {
            assert(rest[i] == after[i]);
        }
        acked_frozen(start, epoch, before, rest);
        assert((before + after).drop_last() =~= before + rest);
        assert((before + after).last() == after[after.len() - 1]);
    }
}

/// The seat after a run of events.
spec fn seat_after(s: SeatModel, evs: Seq<SeatEvent>) -> SeatModel
    decreases evs.len(),
{
    if evs.len() == 0 { s } else { seat_step(seat_after(s, evs.drop_last()), evs.last()) }
}

/// The acknowledgement steps of a run of events, one per event.
spec fn seat_trace(s: SeatModel, evs: Seq<SeatEvent>) -> Seq<AckStep>
    decreases evs.len(),
{
    if evs.len() == 0 {
        Seq::empty()
    } else {
        seat_trace(s, evs.drop_last()).push(ack_step(seat_after(s, evs.drop_last()), evs.last()))
    }
}

/// Every live writer is unique and spent: the serving writer's epoch lies at or below the mark and no taken token holds
/// it, and every taken token's epoch lies at or below the mark.
spec fn seat_owned(s: SeatModel) -> bool {
    &&& match s.1 { Some(e) => s.0.spent(e) && !s.2.contains(e), None => true }
    &&& forall|e: u64| #[trigger] s.2.contains(e) ==> s.0.spent(e)
}

/// The writer of `epoch` is gone: its epoch is spent, no writer serves under it and no token holds it.
spec fn seat_gone(s: SeatModel, epoch: u64) -> bool {
    s.0.spent(epoch) && s.1 != Some(epoch) && !s.2.contains(epoch)
}

proof fn seat_owned_step(s: SeatModel, ev: SeatEvent)
    requires seat_owned(s),
    ensures seat_owned(seat_step(s, ev)),
{
    let (marks, serving, held) = s;
    match ev {
        SeatEvent::Occupy(e) => {
            if serving is None && marks.admits(e) {
                let next = seat_step(s, ev);
                assert(next.0.spent(e));
                if held.contains(e) { assert(marks.spent(e)); }
                assert forall|x: u64| #[trigger] next.2.contains(x) implies next.0.spent(x) by {
                    assert(marks.spent(x));
                }
            }
        }
        SeatEvent::Withdraw => {}
        SeatEvent::Take => {
            if let Some(e) = serving {
                let next = seat_step(s, ev);
                assert forall|x: u64| #[trigger] next.2.contains(x) implies next.0.spent(x) by {
                    assert(next.2.contains(x) == (x == e || held.contains(x)));
                    if x != e { assert(held.contains(x)); }
                }
            }
        }
        SeatEvent::Reoccupy(e, fits) => {
            if held.contains(e) {
                let next = seat_step(s, ev);
                assert(marks.spent(e));
                assert(next.2.contains(e) == (e != e && held.contains(e)));
                assert(!next.2.contains(e));
                if let Some(x) = next.1 {
                    if x != e { assert(serving == Some(x)); assert(!held.contains(x)); }
                }
                assert forall|x: u64| #[trigger] next.2.contains(x) implies next.0.spent(x) by {
                    assert(next.2.contains(x) == (x != e && held.contains(x)));
                    assert(held.contains(x));
                }
            }
        }
        SeatEvent::Ack(_, _) => {}
    }
}

proof fn seat_owned_after(s: SeatModel, evs: Seq<SeatEvent>)
    requires seat_owned(s),
    ensures seat_owned(seat_after(s, evs)),
    decreases evs.len(),
{
    if evs.len() > 0 {
        seat_owned_after(s, evs.drop_last());
        seat_owned_step(seat_after(s, evs.drop_last()), evs.last());
    }
}

/// A gone writer stays gone: the mark admits no start at its spent epoch, a take moves only the serving writer, which is
/// not it, and a reoccupy puts back only a token the seat holds, which is not its.
proof fn seat_gone_step(s: SeatModel, ev: SeatEvent, epoch: u64)
    requires seat_gone(s, epoch),
    ensures seat_gone(seat_step(s, ev), epoch),
{
    let (marks, serving, held) = s;
    match ev {
        SeatEvent::Occupy(e) => {
            if serving is None && marks.admits(e) {
                assert(e != epoch);
                assert(seat_step(s, ev).0.spent(epoch));
            }
        }
        SeatEvent::Withdraw => {}
        SeatEvent::Take => {
            if let Some(e) = serving {
                assert(e != epoch);
                assert(seat_step(s, ev).2.contains(epoch) == (epoch == e || held.contains(epoch)));
            }
        }
        SeatEvent::Reoccupy(e, fits) => {
            if held.contains(e) {
                assert(e != epoch);
                assert(seat_step(s, ev).2.contains(epoch) == (epoch != e && held.contains(epoch)));
            }
        }
        SeatEvent::Ack(_, _) => {}
    }
}

proof fn seat_trace_len(s: SeatModel, evs: Seq<SeatEvent>)
    ensures seat_trace(s, evs).len() == evs.len(),
    decreases evs.len(),
{
    if evs.len() > 0 {
        seat_trace_len(s, evs.drop_last());
    }
}

/// After the writer of `epoch` is gone, no step of any later run is taken under its epoch.
proof fn seat_gone_after(s: SeatModel, evs: Seq<SeatEvent>, epoch: u64)
    requires seat_gone(s, epoch),
    ensures
        seat_gone(seat_after(s, evs), epoch),
        forall|i: int| 0 <= i < evs.len() ==> (#[trigger] seat_trace(s, evs)[i]).0 != Some(epoch),
    decreases evs.len(),
{
    if evs.len() > 0 {
        let prior = evs.drop_last();
        seat_gone_after(s, prior, epoch);
        seat_gone_step(seat_after(s, prior), evs.last(), epoch);
        seat_trace_len(s, prior);
        assert forall|i: int| 0 <= i < evs.len() implies (#[trigger] seat_trace(s, evs)[i]).0 != Some(epoch) by {
            if i < prior.len() {
                assert(seat_trace(s, evs)[i] == seat_trace(s, prior)[i]);
            } else {
                assert(seat_trace(s, evs)[i] == ack_step(seat_after(s, prior), evs.last()));
            }
        }
    }
}

/// A run splits at any point: the seat after `a + b` is the seat after `b` from the seat after `a`, and so are the steps.
proof fn seat_split(s: SeatModel, a: Seq<SeatEvent>, b: Seq<SeatEvent>)
    ensures
        seat_after(s, a + b) == seat_after(seat_after(s, a), b),
        seat_trace(s, a + b) == seat_trace(s, a) + seat_trace(seat_after(s, a), b),
    decreases b.len(),
{
    if b.len() == 0 {
        assert(a + b =~= a);
        assert(seat_trace(s, a) + seat_trace(seat_after(s, a), b) =~= seat_trace(s, a));
    } else {
        seat_split(s, a, b.drop_last());
        assert((a + b).drop_last() =~= a + b.drop_last());
        assert((a + b).last() == b.last());
        assert(seat_trace(s, a + b) =~= seat_trace(s, a) + seat_trace(seat_after(s, a), b));
    }
}

/// `RTDB.System.SuccessorCut.final_acknowledgement`: every end the writer of epoch `epoch` acknowledged, before or after
/// its withdrawal, is at most the end it held when it withdrew. `before` is the seat's run from its first open up to the
/// withdrawal (`quarantine_writer` reads the end there, before `withdraw_writer`), with the writer of `epoch` serving.
/// Ownership is no premise: the seat's run itself shows that the withdrawn writer's epoch is spent and held by no token
/// (`seat_owned`), so after the withdrawal no event serves it again (`seat_gone_after`).
proof fn final_acknowledgement(start: u64, epoch: u64, before: Seq<SeatEvent>, after: Seq<SeatEvent>, k: int)
    requires
        0 <= k <= before.len() + 1 + after.len(),
        seat_after(seat_fresh(), before).1 == Some(epoch),
    ensures
        acked_end(start, epoch, seat_trace(seat_fresh(), before.push(SeatEvent::Withdraw) + after).take(k))
            <= acked_end(start, epoch, seat_trace(seat_fresh(), before)),
{
    let fresh = seat_fresh();
    assert(seat_owned(fresh));
    seat_owned_after(fresh, before);
    let at = seat_after(fresh, before);
    let whole = before.push(SeatEvent::Withdraw);
    assert(whole.drop_last() =~= before);
    assert(whole.last() == SeatEvent::Withdraw);
    let gone = seat_step(at, SeatEvent::Withdraw);
    assert(seat_after(fresh, whole) == gone);
    assert(seat_gone(gone, epoch));
    seat_gone_after(gone, after, epoch);
    seat_trace_len(gone, after);
    seat_trace_len(fresh, before);
    seat_split(fresh, whole, after);
    let head = seat_trace(fresh, before);
    let tail = seq![(None::<u64>, (0u64, 0u64))] + seat_trace(gone, after);
    assert(seat_trace(fresh, whole) == head.push((None::<u64>, (0u64, 0u64))));
    assert(seat_trace(fresh, whole + after) =~= head + tail);
    assert forall|i: int| 0 <= i < tail.len() implies (#[trigger] tail[i]).0 != Some(epoch) by {
        if i > 0 {
            assert(tail[i] == seat_trace(gone, after)[i - 1]);
        }
    }
    acked_monotone(start, epoch, head + tail, k);
    acked_frozen(start, epoch, head, tail);
}

/// A residency releases its seat exactly when no writer at its epoch holds it and no adapter handoff left it
/// redirecting to a successor; a seat that holds the residency's writer is never released.
fn residency_release(seat: occupancy::SeatOccupancy, epoch: u64) {
    let holds = seat.holds(epoch);
    let releases = seat.releases(epoch);
    assert(releases == (!holds && !(seat is HandedOff)));
    assert(!(holds && releases));
}

/// The shared pack rule over concrete commits: the first record of a fresh segment owes the fenced packs and no full
/// pack, a commit inside one pack owes nothing, the commit that fills a pack owes it, and the next one does not again.
fn pack_rule() {
    assert(obligations(10, 11, 10) == (true, false)) by (compute);
    assert(obligations(11, 200, 10) == (false, false)) by (compute);
    assert(obligations(265, 266, 10) == (false, true)) by (compute);
    assert(obligations(266, 300, 10) == (false, false)) by (compute);
    let fresh = packs_due(10, 11, 10);
    assert(fresh.0 && !fresh.1);
    let inside = packs_due(11, 200, 10);
    assert(!inside.0 && !inside.1);
    let fills = packs_due(265, 266, 10);
    assert(!fills.0 && fills.1);
    let next = packs_due(266, 300, 10);
    assert(!next.0 && !next.1);
}

fn one_record<W>(write: W, stored: &[u8], identity: [u8; 32], commit: [u8; 32]) {
    let frame = Frame::new(write, stored, identity, commit);
    assert(frame.write == write && frame.digest == identity && frame.commit == commit);
    assert(frame.charge > 0);
    assert(frame.charge == if stored.len() == 0 { 1 } else { stored.len() as u64 });
}

fn input_entries_use_one_writer_epoch_and_contiguous_positions() {
    let (own, other) = (WriterEpoch(5), WriterEpoch(4));
    let next = admits_entry(Lsn(10), 1, Lsn(11), own, own);
    let zero = admits_entry(Lsn(0), 0, Lsn(0), own, own);
    let gap = admits_entry(Lsn(10), 1, Lsn(12), own, own);
    let foreign = admits_entry(Lsn(10), 1, Lsn(11), own, other);
    let exhausted = admits_entry(Lsn(u64::MAX), 1, Lsn(0), own, own);
    assert(next && !zero && !gap && !foreign && !exhausted);
}

/// A record reserved on a settled writer holds the one position that an authority opened at the acknowledged end admits.
fn a_settled_writer_appends_a_record_of_its_own(head: Lsn, acknowledged: Lsn, next: Lsn, in_flight: usize, epoch: WriterEpoch) {
    if settled(head, acknowledged, next, in_flight) {
        assert(in_flight == 0);
        let admitted = admits_entry(Lsn(acknowledged.0 + 1), 0, next, epoch, epoch);
        assert(admitted);
    }
    let behind = settled(Lsn(9), Lsn(9), Lsn(13), 3);
    assert(!behind);
}

/// A resolution that waits gets its turn after at most as many landings as there were writes in flight. No group is taken
/// meanwhile, so `next` stays, each landing leaves fewer writes, and the last one leaves the writer settled. Each write
/// holds one position. That every batch in flight lands or fails is the log's promise and not proved here.
fn an_owed_resolution_gets_its_turn(start: u64, next: u64, writes: usize)
    requires start < next, writes as int == next as int - start as int - 1,
{
    let mut head = start;
    let mut in_flight = writes;
    while in_flight > 0
        invariant start <= head < next, in_flight as int == next as int - head as int - 1,
        decreases in_flight,
    {
        let now = settled(Lsn(head), Lsn(head), Lsn(next), in_flight);
        let taken = takes_group(true, now);
        assert(!taken);
        head = head + 1;
        in_flight = in_flight - 1;
    }
    let now = settled(Lsn(head), Lsn(head), Lsn(next), in_flight);
    let taken = takes_group(true, now);
    assert(now && taken);
}

}

fn main() {}
