#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;
extern crate self as logkeeper_law;
extern crate self as rtdb_value;

// The law is read from the immutable, common Logkeeper revision in
// Cargo and Lake. The RTDB deadline and journal modules are production.
mod equality;
pub use equality::{ties, told_by_eq};
mod segment;
mod settlement;
mod mutation;
mod acceptance;
mod head;
mod head_record;
mod big_endian;
mod batch_wire;
mod append_claim;
mod batch_seal;
mod positions;
mod database;
mod root_reference;
mod clock_bounds;
mod identity_fields;
mod segment_header;
mod sign_kind;
mod signed_positions;
mod signed_payload;
mod member_votes;
mod fence_check;
mod checkpoint_record;
use clock_bounds as clock;
use identity_fields as identity;
pub use acceptance::{FenceEnd, FenceReply, bytes_eq, certificate_admits, digest_eq, fence_end, store_answer_counts};
pub use head::held_fence_reply;
pub use segment::{
    ResealAdmission, SealSpan, cutoff_valid, reseal_admission, seal_holds, seal_link,
    seal_span_valid, seals_equivocate, stamp_in_ends,
};
pub use database::DbRef;
pub use root_reference::RootReference;
pub use segment_header::SegmentHeader;
pub use fence_check::FenceCertificate;
pub use checkpoint_record::{Checkpoint, CheckpointEvidence, NO_ROOT};
// As in the Logkeeper roots harness, the header fields carrying the
// feed key and writer node are opaque. No decoder or decision consumes
// their representations here.
pub type FeedKey = Vec<u8>;
pub type NodeId = u128;
pub type KeyDigest = [u8; 32];
pub use append_claim::{Digest32, MAX_APPEND_RECORDS};
pub use batch_wire::BatchSeal;
pub use positions::Lsn;
pub use head::{HeadShape, MAX_HEAD_ANNEX, Refusal, prepare_annex, settle_annex, settled_write, settle_unknown_seal, annex_status};
pub use segment::CasDecision;
use head_record::{HeadRecord, HeadVersion};
mod lease;
mod witnessed_time;
pub use witnessed_time::*;
pub use settlement::*;
pub use mutation::{TaggedSettlement, settle_tagged_mutation};
pub use lease::*;
pub use segment::timer_precision;

#[path = "../../../../rust/crates/value/src/lapse/deadline.rs"]
mod lapse_deadline;

#[path = "../../../../rust/crates/log/src/restorable_floor/release.rs"]
mod release;

#[path = "../../../../rust/crates/log/src/scoped_head/cut.rs"]
mod cut;

#[path = "../../../../rust/crates/log/src/scoped_head/revision.rs"]
mod revision;

#[path = "../../../../rust/crates/log/src/scoped_head/evidence.rs"]
mod evidence;

#[path = "../../../../rust/crates/log/src/scoped_head/restore.rs"]
mod restore;

#[path = "../../../../rust/crates/log/src/scoped_head/annex_step.rs"]
mod annex_step;

#[path = "../../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../../rust/crates/value/src/coord/cut.rs"]
mod basis_cut;
pub mod coord {
    pub use crate::{basis_cut::{Cut, DatabaseId, TimedCut}, line::{Lsn, Version, WriterEpoch}};
}

#[path = "../../../../rust/crates/scalar/src/big_endian.rs"]
mod head_word;

#[path = "../../../../rust/crates/log/src/head_annex/control.rs"]
mod control;

#[path = "../../../../rust/crates/log/src/head_annex/collection.rs"]
mod collection;

#[path = "../../../../rust/crates/log/src/time/deadline.rs"]
mod deadline;

#[path = "../../../../rust/crates/log-release/src/trim_cut.rs"]
mod trim_cut;

#[path = "../../../../rust/crates/log/src/released_record.rs"]
mod released_record;

#[path = "../../../../rust/crates/reclaim/src/history.rs"]
mod production;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/frontier.rs"]
mod frontier;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/register.rs"]
mod register;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/boundary.rs"]
mod boundary;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/edit.rs"]
mod edit;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/parked/identity.rs"]
mod parked;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/basis.rs"]
mod basis;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/validation.rs"]
mod validation;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/codec.rs"]
mod codec;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/create_doubt.rs"]
mod create_doubt;
#[path = "../../../../rust/crates/reclaim-ledger/src/collection/readback.rs"]
mod readback;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/winners.rs"]
mod winners;

#[path = "../../../../rust/crates/fold-persisted/src/durable_roots/retained/selection.rs"]
mod selection;

#[path = "../../../../rust/crates/reclaim-ledger/src/seal_archive/kept.rs"]
mod kept;

#[path = "../../../../rust/crates/reclaim-ledger/src/root_history/publication.rs"]
mod publication;

#[path = "../../../../rust/crates/reclaim-ledger/src/root_history/search.rs"]
mod search;

#[path = "../../../../rust/crates/reclaim-ledger/src/root_history/coverage.rs"]
mod coverage;

#[path = "../../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;

#[path = "../../../../rust/crates/tx/src/replay/visit.rs"]
mod visit;

#[path = "../../../../rust/crates/reclaim-ledger/src/root_history/projection.rs"]
mod projection;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/retirement.rs"]
mod retirement;

#[path = "../../../../verification/verus/reclaim_kernel/laws.rs"]
mod laws;
mod deliveries;
mod rollback;

use deadline::WitnessedDeadline;
use annex_step::History;
use frontier::{ends_at, first_in, follows, result_matches, result_of, row_deadlines, row_links, terminal};
use laws::{
    Scan, admissible_cut, backed_range, collection_receipt_matches_journal, released_range, sampled, sampled_range, terminal_trace,
};
use retirement::{Row, SegmentRetirementState::Settled};
use publication::Publication;
use register::{Coverage, CoveredRoot, RegisteredRoot};
use timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// Trim an advanced writer, build an older checkpoint and restart it.
/// The first coverage check uses precisely the publication visible in the
/// original history at that opening, including when a later one is resident.
fn publication_restart(
    entries: &mut Vec<Publication>, floor: u64, cut: u64, wanted: Publication,
) -> (ok: bool)
    requires publication::ordered(old(entries)@), publication::first_cut(floor) <= cut,
    ensures
        ok == publication::observes(old(entries)@, cut, wanted),
        forall|other: Seq<Publication>| publication::ordered(other)
            && #[trigger] publication::same_from(old(entries)@, other, publication::first_cut(floor))
            ==> final(entries)@.len() <= other.len()
                && (final(entries)@.len() == other.len() ==> final(entries)@ == other),
{
    publication::trim(entries, floor);
    let opening = publication::latest(entries, cut);
    let recovered = publication::resume(opening, cut);
    assert(recovered.is_some());
    let restored = recovered.unwrap();
    proof {
        let first = publication::first_cut(floor);
        assert(publication::observes(old(entries)@, cut, wanted) == publication::observes(entries@, cut, wanted));
        assert forall|other: Seq<Publication>| publication::ordered(other)
            && #[trigger] publication::same_from(old(entries)@, other, first)
            implies entries@.len() <= other.len()
                && (entries@.len() == other.len() ==> entries@ == other) by {
            assert forall|at: u64, p: Publication| at >= first implies
                #[trigger] publication::observes(entries@, at, p) == #[trigger] publication::observes(other, at, p) by {
                assert(publication::observes(old(entries)@, at, p) == publication::observes(entries@, at, p));
                assert(publication::observes(old(entries)@, at, p) == publication::observes(other, at, p));
            }
            publication::least(entries@, other, first);
        }
    }
    publication::refers_to(&restored, wanted)
}

/// Ask for exactly one cut on a fresh register. This gives a concrete
/// distinguishing experiment for every difference in the projection.
fn writer_probe(
    history: &coverage::RootHistory, root: RegisteredRoot, image: [u8; 32],
) -> (accepted: bool)
    requires coverage::ordered(history.covered@),
    ensures accepted == register::accepts(coverage::lookup(history.covered@, root.0), root, image),
{
    let empty = register::RootRegister {
        epoch: 0, covered: Vec::new(), pending: Vec::new(),
    };
    let required = std::collections::BTreeSet::new();
    proof { projection::key_order(); }
    let (book, _) = empty.for_writer(1, history, Some(root), None, &required);
    let mut inspected = Ghost(0nat);
    let entry = book.published_image(root, &image, &mut inspected);
    proof {
        assert(winners::demands(required@, Some(root), None).contains(root.0));
        assert(coverage::lookup(empty.covered@, root.0).is_none());
        assert(coverage::lookup(book.covered@, root.0) ==
            register::observed(coverage::lookup(history.covered@, root.0)));
        book.read_position(root);
    }
    entry.is_some()
}

spec fn catalog_queries(left: Seq<CoveredRoot>, right: Seq<CoveredRoot>) -> bool {
    forall|root: RegisteredRoot, image: [u8; 32]|
        #[trigger] register::accepts(coverage::lookup(left, root.0), root, image) ==
        #[trigger] register::accepts(coverage::lookup(right, root.0), root, image)
}

spec fn same_observations(left: Seq<CoveredRoot>, right: Seq<CoveredRoot>) -> bool {
    forall|p: u64| #[trigger] register::observed(coverage::lookup(left, p)) ==
        #[trigger] register::observed(coverage::lookup(right, p))
}

proof fn writer_residual(left: Seq<CoveredRoot>, right: Seq<CoveredRoot>)
    ensures catalog_queries(left, right) == same_observations(left, right),
{
    if catalog_queries(left, right) {
        assert forall|p: u64| #[trigger] register::observed(coverage::lookup(left, p)) ==
            #[trigger] register::observed(coverage::lookup(right, p)) by {
            let a = coverage::lookup(left, p);
            let b = coverage::lookup(right, p);
            if let Some(record) = a {
                let i = choose|i: int| coverage::holds(left, p, i);
                assert(record.root.0 == p);
            }
            if let Some(record) = b {
                let j = choose|j: int| coverage::holds(right, p, j);
                assert(record.root.0 == p);
            }
            assert forall|root: RegisteredRoot, image: [u8; 32]| #[trigger] register::accepts(a, root, image) ==
                #[trigger] register::accepts(b, root, image) by {
                if root.0 == p {
                    assert(register::accepts(coverage::lookup(left, root.0), root, image) ==
                        register::accepts(coverage::lookup(right, root.0), root, image));
                }
            }
            register::observation_iff(a, b);
        }
    }
    if same_observations(left, right) {
        assert forall|root: RegisteredRoot, image: [u8; 32]|
            #[trigger] register::accepts(coverage::lookup(left, root.0), root, image) ==
            #[trigger] register::accepts(coverage::lookup(right, root.0), root, image) by {
            register::observation_iff(coverage::lookup(left, root.0), coverage::lookup(right, root.0));
        }
    }
}

/// Retry over a history that may have different publication and
/// coverage times. Agreement on the single-cut experiments suffices
/// for every demand set, epoch, pair of uploads and valid predecessor.
fn writer_equivalence(
    prior: &register::RootRegister, left: &coverage::RootHistory, right: &coverage::RootHistory,
    epoch: u64, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    required: &std::collections::BTreeSet<u64>,
) -> (out: (register::RootRegister, register::RootRegister, Option<RegisteredRoot>, Option<RegisteredRoot>))
    requires
        prior.consistent(), prior.epoch <= epoch, vstd::std_specs::btree::btree_set_inv(required),
        coverage::ordered(left.covered@), coverage::ordered(right.covered@),
        catalog_queries(left.covered@, right.covered@),
    ensures
        out.0.consistent(), out.1.consistent(),
        out.0.epoch == epoch, out.1.epoch == epoch, out.2 == out.3,
        out.0.covered@ == out.1.covered@, out.0.pending@ == out.1.pending@,
{
    let (book, reply) = prior.for_writer(epoch, left, newest, staging, required);
    let (retry, answer) = book.for_writer(epoch, right, newest, staging, required);
    proof {
        writer_residual(left.covered@, right.covered@);
        winners::repeat(prior.covered@, prior.epoch == epoch, left.covered@,
            winners::demands(required@, newest, staging), &book, right.covered@, retry.covered@);
        if let Some(root) = newest { book.same_winner(&retry, root.0); }
    }
    (book, retry, reply, answer)
}

/// Two writers take over the same register without seeing each other's
/// result. Their histories may record different publication and coverage
/// times. The stored fields then agree in value and order, so whichever
/// conditional write lands first, the other proposes the same register.
fn independent_writers(
    prior: &register::RootRegister, left: &coverage::RootHistory, right: &coverage::RootHistory,
    epoch: u64, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    required: &std::collections::BTreeSet<u64>,
) -> (out: (register::RootRegister, register::RootRegister, Option<RegisteredRoot>, Option<RegisteredRoot>))
    requires
        prior.consistent(), prior.epoch <= epoch, vstd::std_specs::btree::btree_set_inv(required),
        coverage::ordered(left.covered@), coverage::ordered(right.covered@),
        catalog_queries(left.covered@, right.covered@),
    ensures
        out.0.consistent(), out.1.consistent(),
        out.0.epoch == epoch, out.1.epoch == epoch, out.2 == out.3,
        out.0.covered@ == out.1.covered@, out.0.pending@ == out.1.pending@,
{
    let (first, reply) = prior.for_writer(epoch, left, newest, staging, required);
    let (second, answer) = prior.for_writer(epoch, right, newest, staging, required);
    proof {
        writer_residual(left.covered@, right.covered@);
        winners::independent(prior.covered@, prior.epoch == epoch,
            winners::demands(required@, newest, staging), left.covered@, right.covered@,
            first.covered@, second.covered@);
        assert forall|r: RegisteredRoot| #[trigger] first.withheld(r) == #[trigger] second.withheld(r) by {
            first.same_publications(&second, r);
        }
        first.same_pending(&second);
        if let Some(root) = newest { first.same_winner(&second, root.0); }
    }
    (first, second, reply, answer)
}

/// Reading the stored bytes returns the register and the write that
/// produced them.
fn stored_register(book: &register::RootRegister, write: [u8; 16]) -> (out: (register::RootRegister, [u8; 16]))
    ensures book.same(out.0), out.1 == write,
{
    let bytes = book.to_bytes(&write);
    let read = register::RootRegister::from_bytes(&bytes);
    assert(book.encoded(write) == bytes@);
    let (held, stamp) = read.unwrap();
    proof { book.injective(&held, write, stamp); }
    (held, stamp)
}

/// No second byte string reads as the same register and write.
fn canonical_register(bytes: &[u8]) -> (out: Option<Vec<u8>>)
    ensures
        out matches Some(again) ==> again@ == bytes@,
        out is None ==> forall|book: register::RootRegister, write: [u8; 16]|
            #[trigger] book.encoded(write) != bytes@,
{
    let (book, write) = register::RootRegister::from_bytes(bytes)?;
    Some(book.to_bytes(&write))
}

/// Assumption on the object store. A conditional write changes the key
/// only while the exact bytes read earlier still stand, or while the key
/// is absent for a create, and then installs exactly the bytes sent.
spec fn conditional_write(
    before: Option<Seq<u8>>, after: Option<Seq<u8>>, predecessor: Option<Seq<u8>>, proposal: Seq<u8>,
) -> bool {
    before == predecessor && after == Some(proposal)
}

/// Any change by another edit deletes the key or stores a register
/// under another write identity.
spec fn other_write(after: Option<Seq<u8>>, write: [u8; 16]) -> bool {
    after matches Some(bytes) ==>
        exists|book: register::RootRegister, peer: [u8; 16]| peer != write && #[trigger] book.encoded(peer) == bytes
}

/// Successive contents of one key, from the predecessor to the readback.
spec fn key_history(
    cells: Seq<Option<Seq<u8>>>, predecessor: Option<Seq<u8>>, write: [u8; 16], proposal: Seq<u8>,
) -> bool {
    &&& cells.len() > 0 && cells[0] == predecessor && other_write(predecessor, write)
    &&& forall|i: int| 0 <= i < cells.len() - 1 ==>
        conditional_write(#[trigger] cells[i], cells[i + 1], predecessor, proposal) || other_write(cells[i + 1], write)
}

/// A missing register cannot credit an unanswered create. It permits a fresh
/// decision only while the original attempt still has budget.
fn absent_after_create<A>(before: create_doubt::CreateDoubt, proposal: &[u8], answer: A) -> (out: readback::Resume<A>)
    ensures
        out is Decide <==> before.sends_open() + 1 < create_doubt::CREATES,
        out is Decide || out is Exhausted,
{
    let mut doubt = before;
    let next = doubt.read(false, true);
    let settled = readback::settle(None, proposal, None);
    readback::resume(Some((settled, answer)), next)
}

/// Settle a proposed register from one readback after any interleaving.
/// The answer is `Landed` exactly when the key holds this proposal. Its
/// write then took effect over the predecessor it was computed from.
fn register_readback(
    book: &register::RootRegister, write: [u8; 16], predecessor: Option<&[u8]>, observed: Option<&[u8]>,
    Ghost(cells): Ghost<Seq<Option<Seq<u8>>>>,
) -> (out: TaggedSettlement)
    requires
        key_history(cells, readback::seen(predecessor), write, book.encoded(write)),
        cells.last() == readback::seen(observed),
    ensures
        (out == TaggedSettlement::Landed) == (readback::seen(observed) == Some(book.encoded(write))),
        out == TaggedSettlement::Landed ==> exists|i: int| 0 <= i < cells.len() - 1
            && conditional_write(#[trigger] cells[i], cells[i + 1], readback::seen(predecessor), book.encoded(write)),
        forall|other: register::RootRegister, peer: [u8; 16]|
            readback::seen(observed) == Some(#[trigger] other.encoded(peer)) ==>
                ((out == TaggedSettlement::Landed) == (book.same(other) && peer == write)),
        out == TaggedSettlement::Resend ==>
            predecessor is Some && readback::seen(observed) == readback::seen(predecessor),
        out == TaggedSettlement::Superseded && predecessor is Some ==>
            readback::seen(observed) != readback::seen(predecessor),
{
    let proposal = book.to_bytes(&write);
    let out = readback::settle(predecessor, &proposal, observed);
    proof {
        assert forall|other: register::RootRegister, peer: [u8; 16]|
            readback::seen(observed) == Some(#[trigger] other.encoded(peer)) implies
                ((out == TaggedSettlement::Landed) == (book.same(other) && peer == write)) by {
            book.injective(&other, write, peer);
        }
        if out == TaggedSettlement::Landed {
            let own = Some(book.encoded(write));
            assert(!other_write(own, write)) by {
                if other_write(own, write) {
                    let (other, peer) = choose|other: register::RootRegister, peer: [u8; 16]|
                        peer != write && #[trigger] other.encoded(peer) == book.encoded(write);
                    book.injective(&other, write, peer);
                }
            }
            let i = cells.len() - 2;
            assert(conditional_write(cells[i], cells[i + 1], readback::seen(predecessor), book.encoded(write)));
        }
    }
    out
}

/// The writer that loses the race reads the winner's stored register and
/// repeats its edit. Its own history and the winner's answer alike, so the
/// edit changes nothing, sends no second write and returns the same reply.
fn losing_writer(
    prior: &register::RootRegister, left: &coverage::RootHistory, right: &coverage::RootHistory,
    epoch: u64, newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    required: &std::collections::BTreeSet<u64>, write: [u8; 16],
) -> (out: (register::RootRegister, register::RootRegister, Option<RegisteredRoot>, Option<RegisteredRoot>))
    requires
        prior.consistent(), prior.epoch <= epoch, vstd::std_specs::btree::btree_set_inv(required),
        coverage::ordered(left.covered@), coverage::ordered(right.covered@),
        catalog_queries(left.covered@, right.covered@),
    ensures out.0.same(out.1), out.2 == out.3,
{
    let (first, reply) = prior.for_writer(epoch, left, newest, staging, required);
    let (second, own_reply) = prior.for_writer(epoch, right, newest, staging, required);
    let (held, _) = stored_register(&first, write);
    proof {
        let wanted = winners::demands(required@, newest, staging);
        writer_residual(left.covered@, right.covered@);
        winners::independent(prior.covered@, prior.epoch == epoch, wanted,
            left.covered@, right.covered@, first.covered@, second.covered@);
        assert forall|r: RegisteredRoot| #[trigger] first.withheld(r) == #[trigger] second.withheld(r) by {
            first.same_publications(&second, r);
        }
        first.same_pending(&second);
        first.same_holds(&held, required@, newest, staging);
    }
    let (next, answer) = held.for_writer(epoch, right, newest, staging, required);
    proof {
        let wanted = winners::demands(required@, newest, staging);
        winners::repeat(prior.covered@, prior.epoch == epoch, right.covered@, wanted,
            &second, right.covered@, next.covered@);
        if let Some(root) = newest {
            first.same_winner(&second, root.0);
            second.same_winner(&next, root.0);
        }
    }
    (held, next, reply, answer)
}

/// Two successors of one register always hold different epochs, and each
/// brings its own uploads and required positions. Both resume the
/// installed seals first. If the later one lands first, the earlier one
/// is fenced. If the earlier one lands first, the later one overwrites
/// it with the same register and reply it would have stored alone.
fn rival_takeovers(
    prior: &register::RootRegister, left: &mut coverage::RootHistory, right: &mut coverage::RootHistory,
    lower: u64, epoch: u64,
    early: (Option<RegisteredRoot>, Option<RegisteredRoot>), before: &std::collections::BTreeSet<u64>,
    newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>, required: &std::collections::BTreeSet<u64>,
) -> (out: (register::RootRegister, register::RootRegister, Option<RegisteredRoot>, Option<RegisteredRoot>))
    requires
        prior.consistent(), prior.epoch < lower, lower < epoch,
        vstd::std_specs::btree::btree_set_inv(before), vstd::std_specs::btree::btree_set_inv(required),
        coverage::ordered(old(left).covered@), coverage::ordered(old(right).covered@),
        catalog_queries(old(left).covered@, old(right).covered@),
    ensures
        out.0.epoch == epoch, epoch > lower, out.0.same(out.1), out.2 == out.3,
{
    let ghost (opened_left, opened_right) = (*left, *right);
    proof { prior.resume_input(left); prior.resume_input(right); }
    prior.resume_seals(left);
    prior.resume_seals(right);
    proof {
        prior.resume_result(&opened_left, left);
        prior.resume_result(&opened_right, right);
        writer_residual(opened_left.covered@, opened_right.covered@);
        assert forall|p: u64| #[trigger] register::observed(coverage::lookup(left.covered@, p)) ==
            #[trigger] register::observed(coverage::lookup(right.covered@, p)) by {
            assert(register::observed(coverage::lookup(opened_left.covered@, p)) ==
                register::observed(coverage::lookup(opened_right.covered@, p)));
        }
        assert forall|p: u64| #[trigger] winners::offered(prior.covered@, false, p) is Some implies
            register::observed(coverage::lookup(right.covered@, p)) == winners::offered(prior.covered@, false, p) by {
            prior.seal_at(p);
        }
    }
    let (first, _) = prior.for_writer(lower, left, early.0, early.1, before);
    let (second, reply) = first.for_writer(epoch, right, newest, staging, required);
    let (direct, alone) = prior.for_writer(epoch, right, newest, staging, required);
    proof {
        winners::superseded(prior.covered@, left.covered@, right.covered@,
            winners::demands(before@, early.0, early.1), winners::demands(required@, newest, staging),
            first.covered@, second.covered@, direct.covered@);
        assert forall|r: RegisteredRoot| #[trigger] second.withheld(r) == #[trigger] direct.withheld(r) by {
            second.same_publications(&direct, r);
        }
        second.same_pending(&direct);
        if let Some(root) = newest {
            second.winner_record(root.0);
            direct.winner_record(root.0);
        }
    }
    (second, direct, reply, alone)
}

/// A lost writer reply followed by reopening the checkpoint and applying
/// the just-published seals must preserve the reply and all register fields.
#[verifier::spinoff_prover]
fn writer_retry(
    prior: &register::RootRegister, checkpoint: &coverage::RootCheckpoint, through: u64, epoch: u64,
    newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    required: &std::collections::BTreeSet<u64>,
) -> (out: Option<(register::RootRegister, Option<RegisteredRoot>)>)
    requires vstd::std_specs::btree::btree_set_inv(required),
    ensures
        out.is_some() == (prior.consistent() && prior.epoch <= epoch &&
            publication::stored(checkpoint.publication, through) && coverage::opens(checkpoint.covered@, through)),
        out matches Some((book, reply)) ==> {
            &&& book.consistent() && book.epoch == epoch
            &&& winners::selects(prior.covered@, prior.epoch == epoch, checkpoint.covered@,
                winners::demands(required@, newest, staging), book.covered@)
            &&& forall|other: Seq<u64>| #[trigger] winners::same_positions(winners::positions(book.covered@),
                winners::demands(required@, newest, staging), other) ==>
                book.covered@.len() <= other.len() && (book.covered@.len() == other.len() ==>
                    winners::positions(book.covered@).to_set() == other.to_set() && other.no_duplicates())
            &&& reply == winners::reply(prior.covered@, prior.epoch == epoch, checkpoint.covered@, newest)
            &&& reply == match newest { Some(root) => book.occupant(root.0), None => None }
            &&& forall|r: RegisteredRoot| #[trigger] book.withheld(r) ==
                (((prior.epoch == epoch && prior.withheld(r) && required@.contains(r.0))
                    || newest == Some(r) || staging == Some(r)) && book.lookup(r).is_none())
        },
{
    hide(boundary::positioned);
    hide(coverage::ordered);
    if !prior.valid_entries() || !prior.permits(epoch) { return None; }
    let history = checkpoint.open(through)?;
    let (book, reply) = prior.for_writer(epoch, &history, newest, staging, required);
    let recovered = registered_recovery(&book, checkpoint, through).unwrap();
    let (retry, answer) = book.for_writer(epoch, &recovered, newest, staging, required);
    proof {
        assert(retry.epoch == book.epoch && retry.covered@ == book.covered@ && retry.pending@ == book.pending@
            && answer == reply
            && answer == winners::reply(prior.covered@, prior.epoch == epoch, checkpoint.covered@, newest)
            && answer == match newest { Some(root) => retry.occupant(root.0), None => None }) by {
            assert forall|p: u64| coverage::lookup(book.covered@, p).is_none() implies
                #[trigger] register::observed(coverage::lookup(recovered.covered@, p)) ==
                #[trigger] register::observed(coverage::lookup(history.covered@, p)) by {
                book.winner_record(p);
                assert(coverage::lookup(recovered.covered@, p) == book.recovered(history.covered@, p));
            }
            winners::repeat(prior.covered@, prior.epoch == epoch, history.covered@,
                winners::demands(required@, newest, staging), &book, recovered.covered@, retry.covered@);
            if let Some(root) = newest { book.same_winner(&retry, root.0); }
        }
        let wanted = winners::demands(required@, newest, staging);
        assert forall|other: Seq<u64>| #[trigger] winners::same_positions(winners::positions(book.covered@),
            wanted, other) implies book.covered@.len() <= other.len() && (book.covered@.len() == other.len() ==>
                winners::positions(book.covered@).to_set() == other.to_set() && other.no_duplicates()) by {
            winners::least_positions(prior.covered@, prior.epoch == epoch, history.covered@,
                wanted, book.covered@, other);
        }
        assert forall|r: RegisteredRoot| #[trigger] retry.withheld(r) ==
            (((prior.epoch == epoch && prior.withheld(r) && required@.contains(r.0))
                || newest == Some(r) || staging == Some(r)) && retry.lookup(r).is_none()) by {
            book.same_publications(&retry, r);
            assert(book.withheld(r) == (((prior.epoch == epoch && prior.withheld(r) && required@.contains(r.0))
                || newest == Some(r) || staging == Some(r)) && book.lookup(r).is_none()));
        }
    }
    Some((retry, answer))
}

/// A refused checkpoint can leave a staged hold but cannot publish.
/// A retry on the same installed register must select the very same
/// root without changing any hold or publication. An incumbent retains
/// its own object constraint, even if its catalog equals the upload.
fn boundary_retry(
    register: &mut register::RootRegister, epoch: u64, database: u128,
    root: RegisteredRoot, checkpoint: &Checkpoint, candidate: [u8; 32],
) -> (out: Option<(RegisteredRoot, bool)>)
    ensures
        final(register).consistent() == old(register).consistent(),
        if old(register).consistent() && old(register).epoch <= epoch && !old(register).newer(root.0) {
            &&& out.is_some() == coverage::bound(database, root, *checkpoint)
            &&& out.is_none() ==> old(register).staged(*final(register), epoch, root)
                && final(register).withheld(root) == (old(register).occupant(root.0) != Some(root))
        } else { out.is_none() && *final(register) == *old(register) },
        out.is_some() ==> final(register).epoch == epoch,
        out matches Some((winner, _)) ==> winner == old(register).answer(root),
        out matches Some((winner, _)) ==> final(register).withheld(root) == (winner != root),
        out matches Some((winner, _)) ==> final(register).occupant(root.0) == Some(winner),
        out matches Some((_, accepted)) ==> accepted == match old(register).occupant(root.0) {
            Some(held) => register::allows(old(register).lookup(held), candidate),
            None => candidate == checkpoint.root,
        },
{
    if !register.valid_entries() { return None; }
    if !register.permits(epoch) { return None; }
    let staged = register.stage(epoch, root)?;
    let ghost protected = *register;
    proof { old(register).stage_consistent(&protected, epoch, root); }
    let staged_valid = register.valid_entries();
    assert(staged_valid);
    let record = CoveredRoot::from_checkpoint(database, root, checkpoint)?;
    let installed = register.boundary(epoch, record, true).unwrap();
    let ghost landed = *register;
    proof {
        protected.promotion_consistent(&landed, epoch, record);
        protected.may_retry(&landed, epoch, record);
        assert(installed == staged);
    }
    let installed_valid = register.valid_entries();
    assert(installed_valid);
    let reply = register.boundary(epoch, record, true).unwrap();
    proof {
        landed.promotion_consistent(register, epoch, record);
        landed.may_retry(register, epoch, record);
        landed.retry_preserves(register, epoch, record);
        assert(installed == reply);
    }
    let mut inspected = Ghost(0nat);
    let admitted = register.published_image(reply, &candidate, &mut inspected).is_some();
    Some((reply, admitted))
}

/// Parking writes one installed head. Waking can instead find a winner
/// already at its cut, or refuse to displace a newer cut. Checkpoint
/// validation precedes any register edit in both paths.
fn installed_checkpoint(
    register: &mut register::RootRegister, epoch: u64, database: u128,
    root: RegisteredRoot, checkpoint: &Checkpoint, park: bool, candidate: [u8; 32],
) -> (out: Option<(RegisteredRoot, bool)>)
    ensures
        out.is_some() == (coverage::bound(database, root, *checkpoint)
            && old(register).consistent() && old(register).epoch <= epoch
            && (park || !old(register).newer(root.0))),
        out.is_none() ==> *final(register) == *old(register),
        out.is_some() ==> final(register).consistent() && final(register).epoch == epoch,
        out matches Some((winner, _)) ==> final(register).occupant(root.0) == Some(winner),
        out matches Some((winner, accepted)) ==> if park {
            &&& winner == root && accepted == (candidate == checkpoint.root)
            &&& final(register).pending@.len() == 0
            &&& final(register).covered@ == seq![CoveredRoot {
                root, evidence: Coverage::Seal { object: checkpoint.root },
            }.observation()]
        } else {
            &&& winner == old(register).answer(root)
            &&& accepted == match old(register).occupant(root.0) {
                Some(held) => register::allows(old(register).lookup(held), candidate),
                None => candidate == checkpoint.root,
            }
        },
{
    let record = CoveredRoot::from_checkpoint(database, root, checkpoint)?;
    if !register.valid_entries() || !register.permits(epoch) { return None; }
    let winner = if park {
        register.park(epoch, record);
        root
    } else {
        let held = register.boundary(epoch, record, false)?;
        proof { old(register).promotion_consistent(register, epoch, record); }
        held
    };
    let valid = register.valid_entries();
    assert(valid);
    let mut inspected = Ghost(0nat);
    let admitted = register.published_image(winner, &candidate, &mut inspected).is_some();
    Some((winner, admitted))
}

/// Decide a drop, then let another writer edit the same register before
/// the drop lands. Whatever the edit is, a covered root still lies at or
/// beyond every record that the basis lets go. A log call destroys only
/// what `TrimCut::covers` admits.
fn trim_then_edit(
    register: register::RootRegister, evidence: basis::TrimEvidence, opened: Lsn,
    epoch: u64, change: edit::RootEdit<'_>,
) -> (out: Option<(trim_cut::TrimCut, edit::Edited)>)
    requires register.consistent(), change.offered(),
    ensures
        out matches Some((given, edited)) ==> {
            &&& given.named() == evidence.named()
            &&& given.end() == opened.0
            &&& forall|at: u64| at <= given.end() ==>
                #[trigger] boundary::answers(edited.held().covered@, Some(at))
        },
        out.is_none() ==> !evidence.selected_by(register) || opened.0 != evidence.named().through.0
            || register.epoch > epoch
            || change.regresses(register, epoch) || change.released(register),
{
    let ghost before = register.covered@;
    let inspected = evidence.checkpoint();
    let ghost requested = *inspected;
    let given = register.select(evidence)?.basis(opened)?;
    assert(given.named() == requested);
    match register.edited(epoch, change) {
        Ok(edited) => {
            proof {
                let after = edited.held().covered@;
                basis::carried_on(before, after, given.end());
                assert forall|at: u64| at <= given.end() implies #[trigger] boundary::answers(after, Some(at)) by {
                    basis::lower(after, given.end(), at);
                }
            }
            Some((given, edited))
        }
        Err(_) => None,
    }
}

/// A takeover whose replay carries the logged entries is never refused, when
/// it opened from a published root or from one the register still holds.
fn carried_takeover(
    register: register::RootRegister, epoch: u64, history: &coverage::RootHistory,
    newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    required: &std::collections::BTreeSet<u64>, withheld: Option<RegisteredRoot>,
) -> (out: Option<edit::Edited>)
    requires
        register.consistent(), register.epoch <= epoch, coverage::ordered(history.covered@),
        vstd::std_specs::btree::btree_set_inv(required),
        winners::carried(register.covered@, register.epoch == epoch, history.covered@),
        withheld matches Some(root) ==> register.holding(root),
    ensures out matches Some(edited) && edited.held().consistent(),
{
    match register.edited(epoch, edit::RootEdit::Writer { history, newest, staging, required, withheld }) {
        Ok(edited) => Some(edited),
        Err(edit::Refused::Fenced) => { assert(false); None }
        Err(edit::Refused::Regressed) => { assert(false); None }
        Err(edit::Refused::Released) => { assert(false); None }
    }
}

/// The replay recorded the log's coverage records. `controls` gives, for a
/// position, the root cut that the log's record there covers. Both parts are
/// supplied. The opened image's history reaches the records at or before the
/// start, and each step recorded what the record at its position covers.
spec fn recorded_from(visited: visit::Visited, controls: Map<u64, u64>) -> bool {
    &&& forall|at: u64| controls.contains_key(at) && at <= visited.origin() ==>
        visited.recorded().contains_key(visited.origin())
            && #[trigger] controls[at] <= visited.recorded()[visited.origin()]
    &&& forall|at: u64| controls.contains_key(at) && visited.origin() < at <= visited.end() ==>
        visited.recorded().contains_key(at) && visited.recorded()[at] == #[trigger] controls[at]
}

/// Every entry an earlier writer registered from the log has a coverage
/// record, at or before `end`, of a root at or beyond it. The edit that
/// wrote the entry took it from an applied record (`RootEdit::brings`), and
/// recovery keeps every applied record.
spec fn logged_before(prior: Seq<register::RegisteredEntry>, controls: Map<u64, u64>, end: u64) -> bool {
    forall|i: int| 0 <= i < prior.len() ==> winners::eligible(#[trigger] prior[i], false)
        || exists|at: u64| at <= end && controls.contains_key(at) && prior[i].root.0 <= #[trigger] controls[at]
}

/// The newest covered cut of a history.
spec fn crest(s: Seq<CoveredRoot>) -> Option<u64> {
    if s.len() > 0 { Some(s.last().root.0) } else { None }
}

/// A takeover's edit is never refused after a finished replay. The replay
/// itself supplies `winners::carried`: its newest covered cut reaches every
/// coverage record it visited, so it reaches every logged entry.
fn replayed_takeover(
    visited: visit::Visited, applied: u64, floor: u64,
    register: register::RootRegister, epoch: u64, history: &coverage::RootHistory,
    newest: Option<RegisteredRoot>, staging: Option<RegisteredRoot>,
    required: &std::collections::BTreeSet<u64>, withheld: Option<RegisteredRoot>, controls: Ghost<Map<u64, u64>>,
) -> (out: Option<edit::Edited>)
    requires
        register.consistent(), register.epoch <= epoch, coverage::ordered(history.covered@),
        vstd::std_specs::btree::btree_set_inv(required),
        recorded_from(visited, controls@), logged_before(register.covered@, controls@, applied),
        withheld matches Some(root) ==> register.holding(root),
    ensures
        out.is_some() == (applied == visited.end() && visited.cut() <= visited.end()
            && algebra_join::mark_covers(crest(history.covered@), visited.winner())),
        out matches Some(edited) ==> edited.held().consistent(),
{
    let covered = match coverage::newest(history.covered.as_slice(), u64::MAX) {
        Some(root) => Some(root.0),
        None => None,
    };
    proof {
        let s = history.covered@;
        if s.len() > 0 {
            let last = s.len() - 1;
            assert(s[last].root.0 <= u64::MAX);
            assert(covered.is_some());
            let i = choose|i: int| 0 <= i < s.len() && s[i].root.0 == covered.unwrap();
            assert(s[last].root.0 <= covered.unwrap());
            if i < last { assert(s[i].root.0 < s[last].root.0); }
        }
        assert(covered == crest(s));
    }
    let replayed = visited.replayed(applied, floor, covered)?;
    let top = replayed.covered();
    proof {
        let prior = register.covered@;
        let all = register.epoch == epoch;
        assert forall|i: int| 0 <= i < prior.len() implies winners::eligible(#[trigger] prior[i], all)
            || exists|j: int| 0 <= j < history.covered@.len()
                && prior[i].root.0 <= (#[trigger] history.covered@[j]).root.0 by {
            if !winners::eligible(prior[i], all) {
                assert(!winners::eligible(prior[i], false));
                let at = choose|at: u64| at <= applied && controls@.contains_key(at)
                    && prior[i].root.0 <= #[trigger] controls@[at];
                let seen = if at <= visited.origin() { visited.origin() } else { at };
                assert(replayed.recorded().contains_key(seen));
                assert(controls@[at] <= replayed.recorded()[seen]);
                assert(algebra_join::mark_covers(top, Some(replayed.recorded()[seen])));
                let j = history.covered@.len() - 1;
                assert(history.covered@[j].root.0 == top.unwrap());
                assert(prior[i].root.0 <= history.covered@[j].root.0);
            }
        }
        assert(winners::carried(prior, all, history.covered@));
    }
    carried_takeover(register, epoch, history, newest, staging, required, withheld)
}

/// A sealed head that the register admitted registers its stored root. The check
/// comes before the seal, so an unchanged register cannot refuse afterwards.
/// No `other` writer of the database can use the admission.
fn admitted_park(
    register: register::RootRegister, epoch: u64, other: u64, database: u128, root: RegisteredRoot,
    checkpoint: &Checkpoint,
) -> (out: Option<edit::Edited>)
    requires register.consistent(), register.epoch <= epoch,
    ensures
        out.is_some() == (coverage::bound(database, root, *checkpoint) && !register.newer(root.0)),
{
    let admission = match register.admit_park(database, epoch, root.0) {
        Ok(admission) => admission,
        Err(edit::Refused::Fenced) => { assert(false); return None; }
        Err(edit::Refused::Regressed) => return None,
        Err(edit::Refused::Released) => { assert(false); return None; }
    };
    let foreign = admission.names(database, other, root.0);
    assert(foreign == (other == epoch));
    let stored = parked::ParkedObject::written(database, epoch, checkpoint);
    let record = match stored.registration(database, epoch, root, checkpoint, admission) {
        Ok(record) => record,
        Err(parked::ParkRefusal::Checkpoint) => return None,
        Err(parked::ParkRefusal::Admission | parked::ParkRefusal::Storage) => { assert(false); return None; }
    };
    match register.edited(epoch, edit::RootEdit::Park(record)) {
        Ok(edited) => Some(edited),
        Err(edit::Refused::Fenced) => { assert(false); None }
        Err(edit::Refused::Regressed) => { assert(false); None }
        Err(edit::Refused::Released) => { assert(false); None }
    }
}

/// Every covered root taken from the log names a publication in `put`.
spec fn put_first(covered: Seq<CoveredRoot>, put: Set<Publication>) -> bool {
    forall|i: int| 0 <= i < covered.len() ==> published_in(#[trigger] covered[i], put)
}

spec fn published_in(record: CoveredRoot, put: Set<Publication>) -> bool {
    match record.evidence {
        Coverage::Log { publication, .. } => put.contains((publication, record.root)),
        _ => true,
    }
}

spec fn listed_in(publications: Seq<Publication>, put: Set<Publication>) -> bool {
    forall|i: int| 0 <= i < publications.len() ==> put.contains(#[trigger] publications[i])
}

/// A fold that looks up only old winners and the one it installs adds no
/// other claim about a publication.
proof fn still_put_first(before: Seq<CoveredRoot>, after: Seq<CoveredRoot>, record: CoveredRoot, put: Set<Publication>)
    requires
        put_first(before, put), published_in(record, put), coverage::ordered(after),
        forall|at: u64| (#[trigger] coverage::lookup(after, at)) matches Some(held) ==>
            held == record || coverage::lookup(before, at) == Some(held),
    ensures put_first(after, put),
{
    assert forall|i: int| 0 <= i < after.len() implies published_in(#[trigger] after[i], put) by {
        let at = after[i].root.0;
        coverage::found(after, at, i);
        assert(coverage::lookup(after, at) == Some(after[i]));
        if after[i] != record {
            assert(coverage::lookup(before, at) == Some(after[i]));
            let j = choose|j: int| coverage::holds(before, at, j);
            assert(before[j] == after[i]);
        }
    }
}

/// A writer's evidence that the root object was stored dies with it. The
/// log keeps what shows it: each coverage record names the position of the
/// root's publication record, and `put` holds the publications that were
/// appended from a stored object. So long as every publication the replay
/// reads is one of them, each root that the replay covers was stored
/// first. The coverage record needs no premise of its own: one that names
/// no such publication is refused. The history that a root object freezes
/// carries the same fact to the next opening.
fn replayed_object(
    read: coverage::RootHistory, entry: Publication, at: u64, named: u64, root: RegisteredRoot,
    through: u64, required: &std::collections::BTreeSet<u64>, put: Ghost<Set<Publication>>,
) -> (out: (coverage::RootHistory, Option<coverage::RootHistory>))
    requires
        coverage::ordered(read.covered@), publication::ordered(read.publications@),
        vstd::std_specs::btree::btree_set_inv(required),
        put_first(read.covered@, put@), listed_in(read.publications@, put@), put@.contains(entry),
    ensures
        put_first(out.0.covered@, put@), listed_in(out.0.publications@, put@),
        out.1 matches Some(opened) ==> put_first(opened.covered@, put@) && listed_in(opened.publications@, put@),
{
    let mut history = read;
    let ghost prior = read.publications@;
    let _ = publication::record(&mut history.publications, entry);
    proof {
        assert forall|i: int| 0 <= i < history.publications@.len() implies
            put@.contains(#[trigger] history.publications@[i]) by {
            if i < prior.len() { assert(history.publications@[i] == prior[i]); }
            else { assert(history.publications@[i] == entry); }
        }
    }
    let ghost before = history.covered@;
    let ghost record = CoveredRoot { root, evidence: Coverage::Log { publication: named, covered: at } };
    let accepted = coverage::cover(&mut history.covered, &history.publications, at, named, root);
    proof {
        if accepted {
            let last = history.publications@.len() - 1;
            assert(history.publications@[last] == (named, root));
            assert(published_in(record, put@));
            if coverage::lookup(before, root.0) is None {
                assert(coverage::installs(before, history.covered@, record));
                still_put_first(before, history.covered@, record, put@);
            }
        }
        history.checkpoint_input(required);
    }
    let image = history.checkpoint(through, required);
    proof {
        history.checkpoint_result(through, required, &image);
        assert forall|p: u64|
            (#[trigger] coverage::lookup(image.covered@, p)) is Some implies
            coverage::lookup(history.covered@, p) == coverage::lookup(image.covered@, p) by {
            let held = coverage::lookup(image.covered@, p)->Some_0;
            assert(projection::visible(history.covered@, through, p) == Some(held));
        }
        if image.covered@.len() > 0 {
            let first = image.covered@[0];
            coverage::found(image.covered@, first.root.0, 0);
            let k = choose|k: int| coverage::holds(history.covered@, first.root.0, k);
            assert(history.covered@[k] == first);
            still_put_first(history.covered@, image.covered@, first, put@);
        }
        if let Some(p) = image.publication {
            assert(publication::observes(history.publications@, through, p));
            let k = choose|k: int| publication::wins(history.publications@, through, k)
                && history.publications@[k] == p;
            assert(put@.contains(history.publications@[k]));
            assert(put@.contains(p));
        }
    }
    let opened = image.open(through);
    proof {
        if let Some(next) = &opened {
            assert forall|i: int| 0 <= i < next.publications@.len() implies
                put@.contains(#[trigger] next.publications@[i]) by {
                assert(i == 0 && next.publications@.last() == next.publications@[0]);
                assert(publication::tip(next.publications@) == Some(next.publications@[0]));
            }
        }
    }
    (history, opened)
}

/// What a writer's edit can bring into the register. A sealed entry names
/// an object that a checkpoint certifies, and an imported birth lies at cut
/// zero. Any other entry names a root whose object was stored before its
/// publication was appended.
proof fn brought_object(edit: edit::RootEdit<'_>, entry: register::RegisteredEntry, put: Set<Publication>)
    requires
        edit.offered(), edit.brings(entry),
        edit matches edit::RootEdit::Writer { history, .. } ==> put_first(history.covered@, put),
    ensures
        entry.evidence is Seal || entry.root.0 == 0 || exists|at: u64| put.contains((at, entry.root)),
{
    if let edit::RootEdit::Writer { history, .. } = edit {
        let s = history.covered@;
        let j = choose|j: int| 0 <= j < s.len() && (#[trigger] s[j]).observation() == entry;
        assert(s[j].well_formed() && published_in(s[j], put));
        assert(entry.root == s[j].root);
        if let Coverage::Log { publication, .. } = s[j].evidence {
            assert(put.contains((publication, entry.root)));
        }
    }
}

/// Freeze, lose the older journal, open the image and shrink the set
/// of required positions. Compare with freezing directly from the
/// original history and with any other proposed ordered checkpoint.
fn checkpoint_projection(
    history: &coverage::RootHistory, through: u64,
    required: &std::collections::BTreeSet<u64>, keep: &std::collections::BTreeSet<u64>,
    alternative: &[CoveredRoot],
) -> (out: coverage::RootCheckpoint)
    requires
        coverage::ordered(history.covered@), publication::ordered(history.publications@),
        vstd::std_specs::btree::btree_set_inv(required), vstd::std_specs::btree::btree_set_inv(keep),
        keep@.subset_of(required@),
    ensures
        publication::stored(out.publication, through),
        forall|p: Publication| #[trigger] publication::observes(history.publications@, through, p)
            == (out.publication == Some(p)),
        projection::answers(history.covered@, through, keep@, out.covered@),
        projection::answers(history.covered@, through, keep@, alternative@) ==> {
            &&& out.covered@.len() <= alternative@.len()
            &&& out.covered@.len() == alternative@.len() ==> out.covered@ == alternative@
        },
{
    proof {
        history.checkpoint_input(required);
        history.checkpoint_input(keep);
    }
    let full = history.checkpoint(through, required);
    let direct = history.checkpoint(through, keep);
    proof {
        history.checkpoint_result(through, required, &full);
        history.checkpoint_result(through, keep, &direct);
        assert(full.publication == direct.publication) by {
            if let Some(p) = full.publication { assert(publication::observes(history.publications@, through, p)); }
            if let Some(p) = direct.publication { assert(publication::observes(history.publications@, through, p)); }
        }
    }
    let opened = full.open(through).unwrap();
    proof { opened.checkpoint_input(keep); }
    let narrowed = opened.checkpoint(through, keep);
    proof {
        opened.checkpoint_result(through, keep, &narrowed);
        projection::narrow(history.covered@, through, required@, full.covered@, keep@, narrowed.covered@);
        assert forall|at: u64| #[trigger] coverage::lookup(narrowed.covered@, at)
            == #[trigger] coverage::lookup(direct.covered@, at) by {}
        coverage::extensional(narrowed.covered@, direct.covered@);
        let publications = opened.publications@;
        if let Some(p) = full.publication {
            assert(publications.len() == 1 && publications[0] == p);
            assert(publication::wins(publications, through, 0));
            assert(publication::observes(publications, through, p));
        } else if let Some(p) = narrowed.publication {
            assert(publications.len() == 0);
            assert(publication::observes(publications, through, p));
        }
        assert(narrowed.publication == direct.publication);
        if projection::answers(history.covered@, through, keep@, alternative@) {
            projection::least(history.covered@, through, keep@, narrowed.covered@, alternative@);
        }
    }
    narrowed
}

spec fn early_basis(digest: [u8; 32]) -> CoveredRoot {
    CoveredRoot { root: (1, digest), evidence: Coverage::Log { publication: 2, covered: 3 } }
}

spec fn common_basis() -> CoveredRoot {
    CoveredRoot { root: (4, ZERO_DIGEST), evidence: Coverage::Log { publication: 5, covered: 6 } }
}

/// Two committed publication and coverage pairs. Keep the second
/// basis fixed while varying the catalog of the first.
fn two_bases(digest: [u8; 32]) -> (out: (coverage::RootCheckpoint, coverage::RootCheckpoint))
    ensures
        out.0.publication == Some((5, (4, ZERO_DIGEST))),
        out.1.publication == out.0.publication,
        coverage::ordered(out.0.covered@),
        forall|p: u64| #[trigger] coverage::lookup(out.0.covered@, p)
            == (if p == 4 { Some(common_basis()) } else { None }),
        coverage::lookup(out.1.covered@, 1) == Some(early_basis(digest)),
{
    let mut history = coverage::RootHistory { covered: Vec::new(), publications: Vec::new() };
    let older = (1u64, digest);
    let newer = (4u64, ZERO_DIGEST);
    let published = publication::record(&mut history.publications, (2, older));
    let covered = coverage::cover(&mut history.covered, &history.publications, 3, 2, older);
    assert(published && covered);
    let ghost first = history.covered@;
    let published = publication::record(&mut history.publications, (5, newer));
    let covered = coverage::cover(&mut history.covered, &history.publications, 6, 5, newer);
    assert(published && covered);
    let none = std::collections::BTreeSet::<u64>::new();
    let mut both = std::collections::BTreeSet::<u64>::new();
    let ghost before = both;
    let added = both.insert(1);
    proof {
        projection::key_order();
        vstd::std_specs::btree::lemma_btree_set_insert_ensures_if_obeys_cmp_concrete_eq(
            &before, &both, 1, added);
        history.checkpoint_input(&none);
        history.checkpoint_input(&both);
    }
    let slim = history.checkpoint(6, &none);
    let wide = history.checkpoint(6, &both);
    proof {
        history.checkpoint_result(6, &none, &slim);
        history.checkpoint_result(6, &both, &wide);
        assert(publication::wins(history.publications@, 6, 1));
        assert(publication::observes(history.publications@, 6, (5, newer)));
        assert(coverage::lookup(first, 4).is_none());
        assert(coverage::lookup(history.covered@, 4) == Some(common_basis()));
        assert(coverage::lookup(history.covered@, 1) == Some(early_basis(digest)));
        assert forall|p: u64| p > 4 implies #[trigger] projection::visible(history.covered@, 6, p).is_none() by {
            assert(coverage::lookup(first, p).is_none());
            assert(coverage::lookup(history.covered@, p).is_none());
        }
        assert(projection::latest(history.covered@, 6, 4));
        assert forall|p: u64| #[trigger] coverage::lookup(slim.covered@, p) ==
            (if p == 4 { Some(common_basis()) } else { None }) by {
            projection::unique_latest(history.covered@, 6, 4, p);
        }
    }
    (slim, wide)
}

/// The subset condition is necessary. A wider request cannot be
/// answered from the original checkpoint alone in general.
fn widening_witness(left: [u8; 32], right: [u8; 32])
    -> (out: (coverage::RootCheckpoint, coverage::RootCheckpoint,
              coverage::RootCheckpoint, coverage::RootCheckpoint))
    requires left != right,
    ensures
        out.0.publication == out.1.publication && out.0.covered@ == out.1.covered@,
        out.2.publication == out.3.publication && out.2.covered@ != out.3.covered@,
        coverage::lookup(out.2.covered@, 1) == Some(early_basis(left)),
        coverage::lookup(out.3.covered@, 1) == Some(early_basis(right)),
{
    let (a, ax) = two_bases(left);
    let (b, bx) = two_bases(right);
    proof { coverage::extensional(a.covered@, b.covered@); }
    (a, b, ax, bx)
}

/// An opening and its observed register may arrive from independent
/// persistence. Check both before using either. A retry sees precisely
/// the same ordered evidence.
fn registered_recovery(
    register: &register::RootRegister, checkpoint: &coverage::RootCheckpoint, through: u64,
) -> (out: Option<coverage::RootHistory>)
    ensures
        out.is_some() == (register.consistent() && publication::stored(checkpoint.publication, through)
            && coverage::opens(checkpoint.covered@, through)),
        out matches Some(history) ==> {
            &&& publication::ordered(history.publications@)
            &&& history.publications@.len() <= 1
            &&& publication::tip(history.publications@) == checkpoint.publication
            &&& coverage::ordered(history.covered@)
            &&& forall|at: u64| #[trigger] coverage::lookup(history.covered@, at)
                == register.recovered(checkpoint.covered@, at)
        },
{
    let mut history = checkpoint.open(through)?;
    if !register.valid_entries() { return None; }
    let ghost opened = history;
    proof { register.resume_input(&history); }
    register.resume_seals(&mut history);
    proof { register.resume_result(&opened, &history); }
    let ghost once = history;
    register.resume_seals(&mut history);
    proof {
        register.resume_result(&once, &history);
        assert forall|at: u64| #[trigger] coverage::lookup(history.covered@, at)
            == #[trigger] coverage::lookup(once.covered@, at) by {}
        coverage::extensional(history.covered@, once.covered@);
        assert(history.publications@ == once.publications@);
    }
    Some(history)
}

spec fn same_opening(left: Option<coverage::RootHistory>, right: Option<coverage::RootHistory>) -> bool {
    match (left, right) {
        (Some(a), Some(b)) => a.publications@ == b.publications@ && a.covered@ == b.covered@,
        (None, None) => true,
        _ => false,
    }
}

spec fn same_recovery(a: register::RootRegister, b: register::RootRegister) -> bool {
    &&& a.consistent() == b.consistent()
    &&& a.consistent() ==> forall|at: u64| #[trigger] a.installed(at) == #[trigger] b.installed(at)
}

/// One concrete experiment distinguishes exactly the registers that
/// some opening can distinguish. This language observes rejection and
/// the complete recovered fold, excluding validation work and other
/// register operations such as epoch checks and inventory reads.
fn recovery_residual(
    a: &register::RootRegister, b: &register::RootRegister,
    checkpoint: &coverage::RootCheckpoint, through: u64,
) -> (out: (Option<coverage::RootHistory>, Option<coverage::RootHistory>,
            Option<coverage::RootHistory>, Option<coverage::RootHistory>))
    ensures
        same_opening(out.0, out.1) == same_recovery(*a, *b),
        same_recovery(*a, *b) ==> same_opening(out.2, out.3),
{
    let empty = coverage::RootCheckpoint { covered: Vec::new(), publication: None };
    let x = registered_recovery(a, &empty, 0);
    let y = registered_recovery(b, &empty, 0);
    let left = registered_recovery(a, checkpoint, through);
    let right = registered_recovery(b, checkpoint, through);
    proof {
        assert(coverage::opens(empty.covered@, 0));
        if let (Some(s), Some(t)) = (&x, &y) {
            assert forall|at: u64| #[trigger] coverage::lookup(s.covered@, at) == a.installed(at)
                && #[trigger] coverage::lookup(t.covered@, at) == b.installed(at) by {
                assert(coverage::lookup(empty.covered@, at).is_none());
            }
            if same_opening(x, y) {
                assert forall|at: u64| #[trigger] a.installed(at) == #[trigger] b.installed(at) by {
                    assert(coverage::lookup(s.covered@, at) == coverage::lookup(t.covered@, at));
                }
            }
            if same_recovery(*a, *b) {
                assert(s.publications@ =~= t.publications@);
                assert forall|at: u64| #[trigger] coverage::lookup(s.covered@, at) ==
                    #[trigger] coverage::lookup(t.covered@, at) by { assert(a.installed(at) == b.installed(at)); }
                coverage::extensional(s.covered@, t.covered@);
            }
        }
        if same_recovery(*a, *b) {
            if let (Some(s), Some(t)) = (&left, &right) {
                assert(s.publications@ =~= t.publications@);
                assert forall|at: u64| #[trigger] coverage::lookup(s.covered@, at) ==
                    #[trigger] coverage::lookup(t.covered@, at) by { assert(a.installed(at) == b.installed(at)); }
                coverage::extensional(s.covered@, t.covered@);
            }
        }
    }
    (x, y, left, right)
}

/// Checkpoint replay can meet a competing installed predecessor either
/// before or after processing the hot coverage frame. Both paths keep
/// exactly the installed digest and leave every other position untouched.
fn successor_coverage(
    publications: &mut Vec<Publication>, roots: &[CoveredRoot], floor: u64,
    cut: u64, published: u64, covered: u64, root: RegisteredRoot,
    winner: RegisteredRoot, database: u128, checkpoint: &Checkpoint,
) -> (out: Option<(bool, Vec<CoveredRoot>)>)
    requires
        publication::ordered(old(publications)@), publication::first_cut(floor) <= cut,
        cut < covered, root.0 == winner.0,
    ensures
        out.is_some() == (coverage::opens(roots@, cut) && coverage::bound(database, winner, *checkpoint)),
        out matches Some((accepted, replayed)) ==> {
            &&& accepted == publication::observes(old(publications)@, cut, (published, root))
            &&& coverage::installs(roots@, replayed@,
                CoveredRoot { root: winner, evidence: Coverage::Seal { object: checkpoint.root } })
        },
{
    publication::trim(publications, floor);
    let opening = publication::latest(publications, cut);
    let references = publication::resume(opening, cut).unwrap();
    let mut history = coverage::RootHistory { covered: coverage::resume(roots, cut)?, publications: references };
    let _ = coverage::cover(&mut history.covered, &history.publications, covered, published, root);
    let ghost hot = history.covered@;
    let installed = CoveredRoot::from_checkpoint(database, winner, checkpoint)?;
    history.resume_seal(installed);
    proof {
        assert(publication::observes(old(publications)@, cut, (published, root))
            == publication::observes(publications@, cut, (published, root)));
        assert(coverage::lookup(history.covered@, root.0) == Some(installed));
        assert forall|at: u64| at != winner.0 implies
            #[trigger] coverage::lookup(history.covered@, at) == coverage::lookup(roots@, at) by {
            assert(coverage::lookup(hot, at) == coverage::lookup(roots@, at));
        }
    }
    let accepted = coverage::cover(&mut history.covered, &history.publications, covered, published, root);
    Some((accepted, history.covered))
}

const ZERO_DIGEST: [u8; 32] = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

/// Every exact reader over raw fields and an unrestricted suffix needs
/// eight distinct answers from the descriptor. For each shape, the raw
/// fields followed by the chosen suffix are the same 56 zero octets.
spec fn zero_cut(n: int) -> cut::RecordedCut {
    cut::RecordedCut {
        frame_digest: if n >= 4 { Some(ZERO_DIGEST) } else { None },
        pending: if n == 2 || n == 3 || n == 6 || n == 7 { Some((Lsn(0), 0)) } else { None },
        time_micros: if n == 1 || n == 3 || n == 5 || n == 7 { Some(0) } else { None },
    }
}

spec fn padding(n: int) -> Seq<u8> {
    Seq::new((56 - 8 * n) as nat, |_: int| 0u8)
}

proof fn zero_shape(n: int)
    requires 0 <= n < 8,
    ensures
        cut::words(zero_cut(n)) == n,
        cut::body(zero_cut(n)).skip(1) + padding(n) == padding(0),
{
    assert((0u64 >> 56u64) == 0 && (0u64 >> 48u64) == 0 && (0u64 >> 40u64) == 0
        && (0u64 >> 32u64) == 0 && (0u64 >> 24u64) == 0
        && (0u64 >> 16u64) == 0 && (0u64 >> 8u64) == 0) by (bit_vector);
    assert(head_word::bytes(0) =~= padding(6));
    assert(ZERO_DIGEST@ =~= padding(3));
    let cut = zero_cut(n);
    assert(cut::words(cut) == n);
    cut::size(cut, padding(n));
    assert(cut::body(cut).skip(1) + padding(n) =~= padding(0));
}

proof fn cut_descriptors<I>(
    x: int, y: int,
    descriptor: spec_fn(cut::RecordedCut) -> I,
    read: spec_fn(I, Seq<u8>) -> cut::RecordedCut,
)
    requires
        0 <= x < 8, 0 <= y < 8, x != y,
        forall |c: cut::RecordedCut, tail: Seq<u8>|
            #[trigger] read(descriptor(c), cut::body(c).skip(1) + tail) == c,
    ensures descriptor(zero_cut(x)) != descriptor(zero_cut(y)),
{
    zero_shape(x);
    zero_shape(y);
    let a = zero_cut(x);
    let b = zero_cut(y);
    assert(read(descriptor(a), cut::body(a).skip(1) + padding(x)) == a);
    assert(read(descriptor(b), cut::body(b).skip(1) + padding(y)) == b);
}

/// The production preparation can be reopened in the original
/// context, returning all and only the attached bytes.
fn prepared_cut(
    through: u64, private: bool, cut: cut::RecordedCut, attachment: &[u8],
) -> (result: Option<(cut::RecordedCut, Vec<u8>)>)
    ensures
        result is Some <==> {
            &&& through == 0 || cut.pending is None
            &&& attachment@.len() == 0 || (through != 0 && private && cut.frame_digest is Some)
        },
        result matches Some((held, tail)) ==> {
            &&& held.pending is None
            &&& held.frame_digest == (if through == 0 { None } else { cut.frame_digest })
            &&& held.time_micros == (if through == 0 { None } else { cut.time_micros })
            &&& tail@ == attachment@
        },
{
    let bytes = cut::prepare(through, private, cut, attachment)?;
    let (held, tail) = cut::reopen(through, private, &bytes)?;
    proof {
        cut::injective(held, cut::normalized(through, cut), tail@, attachment@);
    }
    let mut suffix = Vec::new();
    suffix.extend_from_slice(tail);
    Some((held, suffix))
}

/// The stamp is written after all evidence and the opaque cut and head
/// suffix. Reading the stamped image must return the issuing writer,
/// both evidence bodies, exactly its own predecessor and the whole suffix.
fn evidence_readback(
    prior: Option<&[u8]>, epoch: u64, source: evidence::BirthEvidence<'_>, suffix: &[u8],
) -> (out: Option<(Vec<u8>, u64, Option<(u64, [u8; 32])>)>)
    ensures
        out is Some <==> evidence::representable(epoch, source)
            && revision::readable(prior) && revision::start(prior) < u128::MAX,
        out matches Some((bytes, read, predecessor)) ==> {
            &&& revision::number(bytes@) == revision::start(prior) + 1
            &&& bytes@.len() == evidence::size(epoch, source) + suffix@.len()
            &&& bytes@.len() == 53 + source.birth@.len() + source.restores@.len()
                + (if predecessor is Some { 32int } else { 0int }) + suffix@.len()
            &&& read == epoch && evidence::encoded_epoch(bytes@) == epoch
            &&& predecessor == match source.epoch_predecessor {
                Some((bound, digest)) if bound == epoch => Some((epoch, digest)),
                _ => None,
            }
            &&& evidence::content(bytes@.skip(45)) == source.birth@
            &&& evidence::content(evidence::remaining(bytes@.skip(45))) == source.restores@
            &&& bytes@.skip(evidence::size(epoch, source)) == suffix@
        },
{
    let write = [0u8; 16];
    let mut bytes = evidence::header(write, epoch, source)?;
    bytes.extend_from_slice(suffix);
    let ghost draft = bytes@;
    assert(draft =~= evidence::packed(write@, epoch, source) + suffix@);
    if revision::stamp(prior, &mut bytes).is_err() { return None; }
    proof {
        evidence::recover(write@, epoch, source, suffix@);
        evidence::after_stamp(draft, bytes@);
        assert(draft.skip(evidence::size(epoch, source)) =~= suffix@);
        let offset = evidence::size(epoch, source);
        assert(draft.skip(offset) =~= draft.skip(45).skip(offset - 45));
        assert(bytes@.skip(offset) =~= bytes@.skip(45).skip(offset - 45));
    }
    let (birth, read, tail) = evidence::split_birth(&bytes)?;
    assert(tail@ == suffix@);
    assert(birth.birth@ == source.birth@ && birth.restores@ == source.restores@);
    let predecessor = birth.epoch_predecessor;
    proof {
        if let Some((_, digest)) = predecessor {
            if let Some((_, expected)) = evidence::matching(epoch, source) {
                assert(digest =~= expected);
            }
        }
    }
    Some((bytes, read, predecessor))
}

/// Stamp a public scope, claim it and reopen the resulting bytes. The
/// epoch read by a retry and the one in its seal ticket must come from
/// the original scope. The outer comparison advances the revision once
/// more without changing either field of the saved identity.
fn nested_ticket(
    prior: Option<&[u8]>, epoch: u64, source: evidence::BirthEvidence<'_>, suffix: &[u8],
    retry: [u8; 32], candidate: &[u8], expected: u64,
) -> (out: Option<(Vec<u8>, [u8; restore::TURN], bool)>)
    ensures
        out is Some <==> {
            let bytes = evidence::size(epoch, source) + suffix@.len();
            &&& evidence::representable(epoch, source) && revision::readable(prior)
            &&& revision::start(prior) + 2 <= u128::MAX
            &&& bytes <= u32::MAX && 73 + bytes <= isize::MAX
        },
        out matches Some((claimed, input, resumed)) ==> {
            &&& claimed@.len() == 73 + evidence::size(epoch, source) + suffix@.len()
            &&& revision::number(claimed@) == revision::start(prior) + 2
            &&& input@.take(32) == retry@
            &&& head_word::value(input@.skip(32)) == epoch
            &&& revision::ordinal(head_word::value(input@.skip(40)), head_word::value(input@.skip(48)))
                == revision::start(prior) + 1
            &&& resumed == (candidate@ == retry@ && expected == epoch)
        },
{
    let (base, _, _) = evidence_readback(prior, epoch, source, suffix)?;
    let held = restore::PendingRestore { retry, base: &base, working: &base };
    let empty = [0u8; 16];
    let mut claimed = restore::encode(empty, &held)?;
    let ghost draft = claimed@;
    proof { restore::recover(empty@, retry@, base@, base@); }
    if revision::stamp(Some(&base), &mut claimed).is_err() { return None; }
    proof { rollback::frame_after_stamp(draft, claimed@, retry@, base@, base@, empty@); }
    let pending = restore::decode(&claimed)?;
    assert(pending.base@ == base@ && pending.working@ == base@);
    let input = restore::issue(&pending)?;
    proof { rollback::binding(pending, input@); }
    let resumed = restore::resumes(&pending, candidate, expected);
    Some((claimed, input, resumed))
}

/// Both views retain the base revision. A working edit changes the
/// outer stamp, leaving exactly the original reservation in force.
fn restore_readback(
    write: [u8; 16], pending: &restore::PendingRestore<'_>, base: bool,
    requested: &[u8], same_database: bool,
) -> (result: Option<bool>)
    ensures
        result is Some <==> 0 < pending.base@.len() <= u32::MAX
            && pending.working@.len() > 0
            && 73 + pending.base@.len()
                + (if pending.working@ == pending.base@ { 0int } else { pending.working@.len() as int })
                <= isize::MAX,
        result matches Some(allowed) ==> allowed == (
            same_database && restore::matches_turn(*pending, requested@)
        ),
{
    let bytes = restore::encode(write, pending)?;
    proof {
        restore::recover(write@, pending.retry@, pending.base@, pending.working@);
    }
    let private = restore::marked(&bytes);
    assert(private);
    let Some((selected, Some(held))) = restore::select(&bytes, base) else {
        assert(false);
        return None;
    };
    assert(selected@ == if base { pending.base@ } else { pending.working@ });
    assert(held.base@ == pending.base@);
    assert(held.retry@ == pending.retry@);
    Some(restore::owns(Some(&held), Some(requested), same_database))
}

/// A park admitted by the same handle that supplied the private read
/// selects the original claim. An exposure cannot substitute another retry.
fn working_selection(
    pending: &restore::PendingRestore<'_>, supplied: &[u8], same_database: bool,
    retry: [u8; 32], observed: u64, expected: u64, pool: bool, head: bool, annex: bool,
) {
    let Some(issued) = restore::issue(pending) else { return; };
    let park = restore::park_input(same_database, &issued, Some(supplied));
    let owned = restore::owns(Some(pending), Some(supplied), same_database);
    assert(park == owned);
    let check = restore::checks_seal(Some(false), observed, expected);
    let selected = restore::selected_image(pending.retry, retry, observed, expected, pool, head, annex);
    assert(selected ==> check && pending.retry@ == retry@ && pool && head && annex);
}

/// Every prefix containing the private tag, up through the end of the
/// base, either is the entire claim or refuses both views. In particular
/// removing the whole working image of an edit cannot release it.
fn partial_restore(
    write: [u8; 16], pending: &restore::PendingRestore<'_>, end: usize,
) -> (out: Option<bool>)
    requires
        restore::representable(pending.base@, pending.working@),
        20 <= end <= 73 + pending.base@.len(),
    ensures
        out is Some <==> pending.base@ == pending.working@ && end == 73 + pending.base@.len(),
        out matches Some(released) ==> released,
{
    let Some(bytes) = restore::encode(write, pending) else { assert(false); return None; };
    proof {
        restore::recover(write@, pending.retry@, pending.base@, pending.working@);
    }
    let raw = &bytes[..end];
    proof {
        assert(raw@.take(20) =~= bytes@.take(20));
        if end >= 73 {
            assert(raw@[20] == bytes@[20]);
            assert(raw@.skip(69).take(4) =~= bytes@.skip(69).take(4));
            assert(head_word::value32(raw@.skip(69)) == head_word::value32(bytes@.skip(69)));
            assert(restore::original(bytes@).len() == head_word::value32(bytes@.skip(69)));
        }
        if end == bytes.len() { assert(raw@ =~= bytes@); }
    }
    let public = restore::select(raw, true);
    let working = restore::select(raw, false);
    let release = restore::unstarted(raw);
    assert(public.is_some() == working.is_some());
    assert(public.is_some() == release.is_some());
    let (_, _) = working?;
    Some(release.is_some())
}

/// LAW: no writer appends under a restore's mark. What a writer finds when it opens the stored head, by the two steps that the
/// register's gate takes in this order: it selects a view, and it asks whether the writer's turn owns the mark. A head that
/// does not open is appended under by nobody.
///
/// Without a turn, a marked head never opens. With one, it opens only for the turn that was issued for this very mark, and
/// shows the private head, never the public one. A head without a mark opens for no turn, so a turn ends with its mark.
/// The turn that ends a database at the parked base is another input, which appends nothing. `restore::ends` judges it.
fn opens_for_writer<'a>(bytes: &'a [u8], turn: Option<&[u8]>, same_database: bool) -> (out: Option<&'a [u8]>)
    ensures
        restore::wrapped(bytes@) && turn is None ==> out is None,
        !restore::wrapped(bytes@) && turn is Some ==> out is None,
        out matches Some(selected) ==> {
            &&& (!restore::wrapped(bytes@) ==> selected@ == bytes@)
            &&& (restore::wrapped(bytes@) ==> {
                &&& restore::fits(bytes@) && same_database
                &&& selected@ == restore::current(bytes@)
                &&& turn matches Some(input) && input@ == restore::ticket(bytes@.subrange(37, 69), restore::original(bytes@))
            })
        },
{
    let (selected, held) = restore::select(bytes, false)?;
    let held = match &held { Some(pending) => Some(pending), None => None };
    if !restore::owns(held, turn, same_database) { return None; }
    Some(selected)
}

/// LAW: a mark that comes ends the access of every writer that had the head open before it, and a mark that goes ends the
/// access of its turn. `turn` is what the writer held at both looks.
fn a_mark_changes_hands(before: &[u8], after: &[u8], turn: Option<&[u8]>, same_database: bool) -> (out: (bool, bool))
    requires
        restore::wrapped(before@) != restore::wrapped(after@),
    ensures
        !(out.0 && out.1),
{
    (opens_for_writer(before, turn, same_database).is_some(), opens_for_writer(after, turn, same_database).is_some())
}

/// At the framing boundary write is an arbitrary stamp, including the
/// placeholder before a comparison. The phase is the only byte that
/// separates a complete claim from an edit stripped of its working head.
proof fn claim_boundary(
    write: Seq<u8>, retry: Seq<u8>, base: Seq<u8>, working: Seq<u8>,
)
    requires write.len() == 16, retry.len() == 32, restore::representable(base, working), base != working,
    ensures ({
        let claim = restore::frame(write, retry, base, base);
        let edit = restore::frame(write, retry, base, working);
        let short = edit.take(claim.len() as int);
        &&& claim.len() == 73 + base.len()
        &&& edit.len() == claim.len() + working.len()
        &&& short.take(20) == claim.take(20) && short.skip(21) == claim.skip(21)
        &&& short[20] != claim[20]
        &&& restore::fits(claim) && !restore::fits(short)
    }),
{
    let claim = restore::frame(write, retry, base, base);
    let edit = restore::frame(write, retry, base, working);
    let short = edit.take(claim.len() as int);
    restore::recover(write, retry, base, base);
    restore::recover(write, retry, base, working);
    reveal(restore::frame);
    assert(short.take(20) =~= claim.take(20));
    assert(short.skip(21) =~= claim.skip(21));
    assert(short[20] != claim[20]);
    assert(short.skip(69).take(4) =~= edit.skip(69).take(4));
    assert(head_word::value32(short.skip(69)) == head_word::value32(edit.skip(69)));
    assert(restore::original(edit).len() == head_word::value32(edit.skip(69)));
}

/// The private frame and a checked empty fence must name one turn and
/// one segment. Held fields come from the working head under the tag of
/// the conditional write. The two projections still require authentic
/// Logkeeper decoding, signature verification and a matched storage tag.
fn cancel_original(
    write: [u8; 16], pending: &restore::PendingRestore<'_>, requested: &[u8],
    same_database: bool, held: (u128, u64), fenced: (u128, u64),
    end: u64, same_genesis: bool, same_writer: bool,
) -> (result: Option<bool>)
    ensures
        result is Some <==> 0 < pending.base@.len() <= u32::MAX
            && pending.working@.len() > 0
            && 73 + pending.base@.len()
                + (if pending.working@ == pending.base@ { 0int } else { pending.working@.len() as int })
                <= isize::MAX,
        result matches Some(allowed) ==> allowed == (
            same_database && restore::matches_turn(*pending, requested@)
            && held.0 == fenced.0 && held.1 == fenced.1 && end as int + 1 == held.1
            && same_genesis && same_writer
        ),
{
    let owned = restore_readback(write, pending, false, requested, same_database)?;
    Some(owned && restore::cancels(held, fenced, end, same_genesis, same_writer))
}

/// The private image is recovered from one register read. The first
/// position and certified end come from the log. Erasure needs the
/// same base in either case that cancellation must distinguish.
fn eraser_readback(
    write: [u8; 16], pending: &restore::PendingRestore<'_>, through: u64,
    seen: restore::RestoreObservation,
) -> (out: Option<Vec<u8>>)
    ensures
        out is Some <==> restore::representable(pending.base@, pending.working@) && match seen {
            restore::RestoreObservation::Parked(at) => {
                if pending.working@ == pending.base@ {
                    at == through
                } else {
                    through + 1 == at < u64::MAX
                }
            },
            restore::RestoreObservation::Fenced { first, end } => {
                &&& pending.working@ != pending.base@
                &&& through + 1 == first < u64::MAX
                &&& through <= end <= first
            },
        },
        out matches Some(image) ==> image@ == pending.base@,
{
    let bytes = restore::encode(write, pending)?;
    proof {
        restore::recover(write@, pending.retry@, pending.base@, pending.working@);
    }
    let held = restore::decode(&bytes)?;
    let unchanged = restore::untouched(&held);
    let selected = restore::capture(held.base, through, unchanged, seen)?;
    let mut image = Vec::new();
    image.extend_from_slice(selected);
    Some(image)
}

/// Keep the database, retry, epoch and positive base fixed. A caller has
/// an empty fence for first. It can arrive before cancellation or after
/// the same retry installed second with a different genesis. The numeric
/// empty test accepts both. Any state representation answering just that
/// one cancellation correctly must distinguish the two working segments.
fn two_restore_segments<I>(
    first: u128, second: u128, base: u64,
    Ghost(project): Ghost<spec_fn(u128) -> I>,
    Ghost(answer): Ghost<spec_fn(I, u128) -> bool>,
) -> (observed: (bool, bool, bool))
    requires first != second, 0 < base,
    ensures
        observed.0 && observed.1 && !observed.2,
        answer(project(first), first) == observed.1 && answer(project(second), first) == observed.2
            ==> project(first) != project(second),
{
    let end = base - 1;
    let numeric = restore::empty(base, end);
    let earlier = restore::cancels((first, base), (first, base), end, true, true);
    let later = restore::cancels((second, base), (first, base), end, false, true);
    (numeric, earlier, later)
}

/// Every write over the marked object raises its revision, so the input of an End that was judged on an earlier object does
/// not name a later one. A restore that moved in between keeps its head.
proof fn an_end_names_one_object(judged: Seq<u8>, later: Seq<u8>)
    requires judged.len() >= 37, later.len() >= 37, revision::number(judged) < revision::number(later),
    ensures judged.subrange(21, 37) != later.subrange(21, 37),
{
    let (first, second) = (judged.subrange(21, 37), later.subrange(21, 37));
    if first == second {
        assert forall|i: int| 0 <= i < 8 implies #[trigger] judged.skip(21)[i] == later.skip(21)[i] by {
            assert(first[i] == judged.skip(21)[i] && second[i] == later.skip(21)[i]);
        }
        assert forall|i: int| 0 <= i < 8 implies #[trigger] judged.skip(29)[i] == later.skip(29)[i] by {
            assert(first[8 + i] == judged.skip(29)[i] && second[8 + i] == later.skip(29)[i]);
        }
        assert(big_endian::value(judged.skip(21)) == big_endian::value(later.skip(21)));
        assert(big_endian::value(judged.skip(29)) == big_endian::value(later.skip(29)));
        assert(false);
    }
}

/// The persisted signed batch survives the Logkeeper wire unchanged.
fn signed_batch(batch: &BatchSeal) -> (held: BatchSeal)
    ensures held == *batch,
{
    proof { batch_wire::sizes(); }
    let bytes = batch.bytes();
    let Some(held) = BatchSeal::decode(&bytes) else {
        assert(false);
        return *batch;
    };
    proof { batch.same_encoding(&held); }
    held
}

/// The two calls are the only publication choices on a parked image.
fn parked_receipt(
    base: restore::Parked, next: restore::Parked, predecessor: u64, writer: u64, seal: u64,
    marker: u64, first: u64, batch: &BatchSeal,
) -> (out: (Option<u64>, Option<u64>))
    ensures
        out.0 is None || out.1 is None,
        out.0 is Some <==> {
            &&& 0 < predecessor <= base.version && writer == base.version + 1
            &&& writer < seal && seal == next.version
            &&& base.masking <= base.through && base.through + 1 == next.through && next.through < u64::MAX
            &&& next.masking == base.masking
        },
        out.0 matches Some(epoch) ==> epoch == predecessor,
        out.1 is Some <==> {
            &&& 0 < predecessor <= base.version && writer == base.version + 1
            &&& writer < seal && seal == next.version
            &&& base.masking <= base.through && base.through + 1 == marker && marker < u64::MAX
            &&& next.masking == marker && next.through == marker && first == marker
            &&& batch.previous_last.0 == base.through && batch.last.0 == marker
            &&& batch.chain@ == next.chain@
        },
        out.1 matches Some(epoch) ==> epoch == writer,
{
    let held = signed_batch(batch);
    let stamp = restore::serving_epoch(base, next, predecessor, writer, seal, None);
    let rewind = restore::serving_epoch(base, next, predecessor, writer, seal, Some((marker, first, &held)));
    let authority = restore::next_writer(base.version);
    assert((stamp is Some || rewind is Some) ==> authority == Some(writer));
    assert(rewind is Some ==> rewind == authority);
    (stamp, rewind)
}

/// A witnessed genesis attached to the parked cut can only accompany
/// a dependency stamp. Every supplied position, mask, frame and batch
/// must match the one new position or the evidence is inadmissible.
fn born_stamp(
    base: restore::Parked, next: restore::Parked, predecessor: u64, writer: u64, seal: u64,
    first: u64, inherited: u64, cut_digest: Option<[u8; 32]>, frame: [u8; 32], batch: &BatchSeal,
) -> (out: Option<u64>)
    ensures
        out is Some <==> {
            &&& 0 < predecessor <= base.version && writer == base.version + 1
            &&& writer < seal && seal == next.version
            &&& base.masking <= base.through && base.through + 1 == next.through && next.through < u64::MAX
            &&& next.masking == base.masking && inherited == base.masking && cut_digest == Some(frame)
            &&& first == next.through && batch.last.0 == first && batch.previous_last.0 == base.through
            &&& batch.chain@ == next.chain@
        },
        out matches Some(epoch) ==> epoch == predecessor,
{
    let held = signed_batch(batch);
    if !restore::birth_stamp(next.through, next.chain, next.masking, cut_digest, first, inherited, frame, &held) {
        return None;
    }
    let rewind = restore::serving_epoch(base, next, predecessor, writer, seal, Some((first, first, &held)));
    assert(rewind is None);
    restore::serving_epoch(base, next, predecessor, writer, seal, None)
}

/// Hold every projection except the last masking position fixed.
/// Even the single question of publishing without a rewind separates
/// the two images. The opposite publication has the opposite result.
fn masking_witness<I>(
    prior: u64, batch: &BatchSeal,
    Ghost(project): Ghost<spec_fn(u64) -> I>,
    Ghost(answer): Ghost<spec_fn(I) -> Option<u64>>,
) -> (out: ((Option<u64>, Option<u64>), (Option<u64>, Option<u64>)))
    requires
        prior <= batch.previous_last.0,
        batch.previous_last.0 + 1 == batch.last.0, batch.last.0 < u64::MAX,
    ensures
        out.0 == (Some(1u64), None),
        out.1 == (None, Some(2u64)),
        answer(project(prior)) == out.0.0 && answer(project(batch.last.0)) == out.1.0
            ==> project(prior) != project(batch.last.0),
{
    let marker = batch.last.0;
    let base = restore::Parked {
        version: 1, through: batch.previous_last.0, masking: prior, chain: batch.previous,
    };
    let next = restore::Parked { version: 3, through: marker, masking: prior, chain: batch.chain };
    let masked = restore::Parked { masking: marker, ..next };
    (
        parked_receipt(base, next, 1, 2, 3, marker, marker, batch),
        parked_receipt(base, masked, 1, 2, 3, marker, marker, batch),
    )
}

/// For any legal predecessor, the next hot writer can still park
/// either outcome at its only position. The version bound is tight.
/// An empty writer can be replaced again exactly when that replacement
/// would itself retain a parking and an ending version.
fn private_writer(
    pending: &restore::PendingRestore<'_>, base: restore::Parked, version: u64, epoch: u64,
    hot: Option<(u64, u64)>, first: u64, masking: u64, working: &[u8],
) -> (out: Option<(u64, bool)>)
    ensures
        out is Some <==> {
            &&& 0 < restore::prior(pending.base@) <= base.version && base.masking <= base.through
            &&& version + 3 <= u64::MAX
            &&& first == base.through + 1 && first < u64::MAX && masking == base.masking
            &&& match hot {
                None => version == base.version && epoch == restore::prior(pending.base@)
                    && pending.base@ == pending.working@,
                Some((start, mask)) => base.version < version && epoch == base.version + 1
                    && start == first && mask == masking,
            }
        },
        out matches Some((writer, again)) ==> writer == base.version + 1
            && (again == (version + 4 <= u64::MAX)),
{
    let writer = restore::staging_epoch(pending, base, version, epoch, hot, None)?;
    let authority = restore::next_writer(base.version);
    assert(authority == Some(writer));
    if !restore::installed(base, None, true, first, masking) { return None; }
    let next = restore::PendingRestore {
        retry: pending.retry, base: pending.base, working,
    };
    let current = Some((first, masking));
    let stamp = restore::staging_epoch(&next, base, version + 1, writer, current, Some((first, masking)));
    let rewind = restore::staging_epoch(&next, base, version + 1, writer, current, Some((first, first)));
    assert(stamp == Some(writer) && rewind == Some(writer));
    let again = restore::staging_epoch(&next, base, version + 1, writer, current, None);
    assert(again is Some ==> again == Some(writer));
    Some((writer, again.is_some()))
}

/// A successful private park closes the seal sequence. Reopening its
/// bytes under the same claim can neither wake nor park again. The only
/// possible epoch follows from the actual batch and the parked cut.
fn private_park(
    pending: &restore::PendingRestore<'_>, base: restore::Parked, version: u64, epoch: u64,
    first: u64, masking: u64, through: u64, mask: u64, chain: [u8; 32],
    working: &[u8], batch: &BatchSeal,
) -> (out: Option<(Option<u64>, Option<u64>)>)
    ensures
        out is Some <==> {
            &&& 0 < restore::prior(pending.base@) <= base.version < version && version + 2 <= u64::MAX
            &&& base.masking <= base.through && base.through + 1 == first && first < u64::MAX
            &&& epoch == base.version + 1 && masking == base.masking
            &&& through == first && (mask == masking || mask == first)
        },
        out matches Some((stamp, rewind)) ==> {
            &&& stamp == if mask == masking { Some(restore::prior(pending.base@)) } else { None }
            &&& rewind == if mask == first && batch.previous_last.0 == base.through
                && batch.last.0 == first && batch.chain@ == chain@ { Some(epoch) } else { None }
        },
{
    let park = Some((through, mask));
    let writer = restore::staging_epoch(pending, base, version, epoch, Some((first, masking)), park)?;
    let installed = restore::installed(base, park, false, through, mask);
    assert(installed);
    let sealed = version + 1;
    let next = restore::PendingRestore {
        retry: pending.retry, base: pending.base, working,
    };
    let wake = restore::staging_epoch(&next, base, sealed, writer, None, None);
    let repeat = restore::staging_epoch(&next, base, sealed, writer, None, park);
    assert(wake is None && repeat is None);
    let image = restore::Parked { version: sealed, through, masking: mask, chain };
    Some(parked_receipt(base, image, restore::predecessor(pending)?, writer, sealed, through, first, batch))
}

/// Logkeeper reserves its final position. A successful wake also
/// leaves two RTDB versions, for a later park and the End. Admit exactly their
/// intersection even at the last two values of either counter.
fn private_start(
    pending: &restore::PendingRestore<'_>, base: restore::Parked, working: &[u8],
) -> (out: Option<(u64, bool)>)
    ensures
        out is Some <==> {
            &&& 0 < restore::prior(pending.base@) <= base.version && pending.base@ == pending.working@
            &&& base.masking <= base.through && base.through + 1 < u64::MAX
            &&& base.version + 3 <= u64::MAX
        },
        out matches Some((writer, again)) ==> writer == base.version + 1
            && (again == (base.version + 4 <= u64::MAX)),
{
    let room = restore::wake_room(base.version, base.through);
    let plan = head::transition(
        HeadShape::Cold { through: base.through }, head::NextShape::Hot { handover: None }, head::Recovered::NotRun,
    );
    assert(room == (base.version + 3 <= u64::MAX && plan is Ok));
    let Ok(head::Transition::Install { base: first }) = plan else { return None; };
    private_writer(pending, base, base.version, restore::predecessor(pending)?, None, first, base.masking, working)
}

/// Pass Logkeeper's actual replacement base into the RTDB check.
/// An installed replacement requires an empty fence, independently
/// of whether the caller or a prior owner knew its outcome.
fn private_replacement(
    pending: &restore::PendingRestore<'_>, base: restore::Parked, version: u64, epoch: u64,
    hot: (u64, u64), recovered: head::Cut, recovered_mask: u64, working: &[u8],
) -> (out: Option<(u64, bool)>)
    ensures
        out is Some <==> {
            &&& 0 < restore::prior(pending.base@) <= base.version < version
            &&& base.masking <= base.through && base.through + 1 == hot.0 && hot.0 < u64::MAX
            &&& epoch == base.version + 1 && version + 3 <= u64::MAX && hot.1 == base.masking
            &&& recovered.through == base.through && recovered_mask == hot.1
        },
        out is Some ==> recovered.through + 1 == hot.0,
        out matches Some((writer, again)) ==> writer == epoch && (again == (version + 4 <= u64::MAX)),
{
    let wake = head::NextShape::Hot { handover: None };
    let initial = head::transition(HeadShape::Hot, wake, head::Recovered::NotRun);
    assert(initial == Ok(head::Transition::Fence));
    let plan = head::transition(HeadShape::Hot, wake, head::Recovered::Fenced(recovered));
    let Ok(head::Transition::Install { base: first }) = plan else { return None; };
    let result = private_writer(pending, base, version, epoch, Some(hot), first, recovered_mask, working);
    let empty = restore::empty(hot.0, recovered.through);
    assert(result is Some ==> empty);
    result
}

/// Logkeeper checks the parked endpoint and chain. Its planner raises
/// the requested masking position to the recovered one and clips it at
/// through. RTDB must still recognize the exact requested singleton.
fn fenced_park(
    pending: &restore::PendingRestore<'_>, base: restore::Parked, version: u64, epoch: u64,
    hot: (u64, u64), ask: head::Cut, masking: u64, recovered: head::Cut, recovered_mask: u64,
    working: &[u8], batch: &BatchSeal,
) -> (out: Option<(Option<u64>, Option<u64>)>)
    ensures
        out is Some <==> {
            &&& 0 < restore::prior(pending.base@) <= base.version < version && version + 2 <= u64::MAX
            &&& base.masking <= base.through && base.through + 1 == hot.0 && hot.0 < u64::MAX
            &&& epoch == base.version + 1 && hot.1 == base.masking
            &&& ask.through == hot.0 && recovered.through == hot.0 && ask.chain@ == recovered.chain@
            &&& masking == hot.0 || (masking == hot.1 && recovered_mask <= hot.1)
        },
        out matches Some((stamp, rewind)) ==> {
            &&& stamp == if masking == hot.1 { Some(restore::prior(pending.base@)) } else { None }
            &&& rewind == if masking == hot.0 && batch.previous_last.0 == base.through
                && batch.last.0 == hot.0 && batch.chain@ == recovered.chain@ { Some(epoch) } else { None }
        },
{
    let park = head::NextShape::Park { cut: ask };
    let initial = head::transition(HeadShape::Hot, park, head::Recovered::NotRun);
    assert(initial == Ok(head::Transition::Fence));
    let plan = head::transition(HeadShape::Hot, park, head::Recovered::Fenced(recovered));
    let Ok(head::Transition::Park { through }) = plan else { return None; };
    let raised = if masking < recovered_mask { recovered_mask } else { masking };
    let installed = if through < raised { through } else { raised };
    if !restore::installed(base, Some((ask.through, masking)), false, through, installed) { return None; }
    private_park(pending, base, version, epoch, hot.0, hot.1, through, installed, ask.chain, working, batch)
}

/// Every accepted word has the required control bit, no unknown bits
/// and no pending append without a neutral digest. Readback is canonical.
fn bounded_control_word(flags: u16) {
    let read = control::read_control_flags(flags);
    proof {
        assert((flags & 0xf700u16 == 0x0200u16 || flags & 0xf700u16 == 0x0300u16
            || flags & 0xf700u16 == 0x0700u16) == (
            flags & 0xf000u16 == 0 && flags & 0x0200u16 != 0
                && (flags & 0x0400u16 != 0 ==> flags & 0x0100u16 != 0)
        )) by (bit_vector);
        assert((read is Some) == (flags & 0xf000u16 == 0 && flags & 0x0200u16 != 0
            && (flags & 0x0400u16 != 0 ==> flags & 0x0100u16 != 0)));
    }
    if let Some(pending) = read {
        let bits = control::control_flags(pending);
        assert(bits == flags & 0xf700u16);
    }
}

/// Neither collection, deadlines nor an end order can affect this field.
fn bounded_control_roundtrip(pending: Option<bool>, other: u16)
    requires other & 0xf700u16 == 0,
{
    let bits = control::control_flags(pending);
    let flags = other | bits;
    proof {
        assert((other | bits) & 0xf700u16 == bits && (other | bits) & 0x08ffu16 == other)
            by (bit_vector) requires
                bits == 0x0200u16 || bits == 0x0300u16 || bits == 0x0700u16, other & 0xf700u16 == 0;
        assert(flags & 0x08ffu16 == other);
    }
    let recovered = control::read_control_flags(flags);
    assert(recovered == Some(pending));
}

/// The kind octet in a bounded annex and in its control record
/// determines exactly which preparation the register must check.
fn control_octet(
    value: u8, moving: bool, ending: bool, resuming: bool,
) -> (admitted: bool)
    ensures admitted == (
        1 <= value <= 4 && moving == (value == 2) && ending == (value == 3) && resuming == (value == 4)
    ),
{
    match control::decode(value) {
        None => false,
        Some(kind) => {
            let encoded = kind.wire();
            assert(encoded == value);
            control::admitted(Some(kind), moving, ending, resuming)
        }
    }
}

/// A stored end order forces a terminal preparation even when the caller
/// offers arbitrary control bytes. Neither a direct write nor an open slot
/// can coexist with that order after both checks succeed.
fn ordered_annex_requires_terminal(
    value: u8, moving: bool, ending: bool, resuming: bool, slots: bool,
) {
    let prepared = control_octet(value, moving, ending, resuming);
    match control::decode(value) {
        None => { assert(!prepared); },
        Some(kind) => {
            let ordered = control::valid_order(kind, true, slots);
            assert((prepared && ordered) == (
                value == 3 && !moving && ending && !resuming && !slots
            ));
            if prepared && ordered {
                let direct = control::admitted(Some(kind), false, false, false);
                assert(!direct);
            }
        },
    }
}

/// Each of the four kinds has a different observable preparation.
/// In particular no reserved operation can be selected by a direct write.
fn control_roundtrip(kind: control::ControlKind) -> (value: u8)
    ensures
        1 <= value <= 4,
        (value == 1) == (kind is Standing),
        (value == 2) == (kind is Move),
        (value == 3) == (kind is Terminal),
        (value == 4) == (kind is Resume),
{
    let value = kind.wire();
    let recovered = control::decode(value);
    assert(recovered == Some(kind));
    let direct = control::admitted(recovered, false, false, false);
    assert(direct == (kind is Standing));
    value
}

/// The fence, adoption and finish of a Move each leave room for the rest
/// of the sequence, including End. A Resume also needs a Park after the
/// conclusion on its hot head. Exercise the actual admission at each cut.
fn completion_budget(version: u64) {
    let moving = control::has_room(version, control::ControlKind::Move, false, true);
    let resuming = control::has_room(version, control::ControlKind::Resume, false, true);
    assert(moving == (version + 4 <= u64::MAX));
    assert(resuming == (version + 5 <= u64::MAX));
    if moving {
        let adoption = control::has_room(version + 1, control::ControlKind::Move, true, true);
        let finish = control::has_room(version + 2, control::ControlKind::Standing, false, true);
        assert(adoption && finish && version + 3 < u64::MAX);
    }
    if resuming {
        let seated = control::has_room(version + 1, control::ControlKind::Resume, false, false);
        let finish = control::has_room(version + 2, control::ControlKind::Standing, false, false);
        let parked = control::has_room(version + 3, control::ControlKind::Standing, false, true);
        assert(seated && finish && parked && version + 4 < u64::MAX);
    }
}

/// After the public object opens and the register and database match,
/// the sole control path compares its exposed fields before advancing.
/// A pending resume on a parked head blocks a move. Its own conclusion
/// can follow installation on the hot successor. Either edit must carry
/// the earlier collection claim and floor exactly. A selection is
/// admitted only with the versions that conclude it and end the database.
fn control_basis(
    kind: control::ControlKind,
    shape: head::HeadShape, current: annex_step::ControlBasis, expected: annex_step::ControlBasis,
    stored: (u64, u64, u64), observed: (u64, u64, u64),
    same_pool: bool, same_head: bool, same_annex: bool, same_cut: bool,
    old: History, new: History, encoded_len: usize,
) -> (result: Option<u64>)
    requires encoded_len <= MAX_HEAD_ANNEX,
    ensures
        result is Some <==> (
            stored == observed && same_pool && same_head && same_annex && same_cut
            && current == expected && !(shape is End) && (shape is Cold || current is Resuming)
            && stored.0 + 1 + control::kept(kind, current is Moving, shape is Cold) <= u64::MAX && old == new
        ),
        result matches Some(v) ==> v == observed.0 + 1,
{
    let observed_here = annex_step::observes(stored, observed, same_pool, same_head, same_annex, same_cut);
    if !observed_here {
        return None;
    }
    let keep = head::transition(shape, head::NextShape::SetAnnex, head::Recovered::NotRun);
    let authorized = annex_step::selects(
        current, expected, matches!(shape, head::HeadShape::Cold { .. }), matches!(shape, head::HeadShape::End { .. }),
    );
    proof {
        assert(observed == stored);
        assert(authorized == (current == expected && keep == Ok(head::Transition::KeepHead)
            && (shape is Cold || current is Resuming)));
    }
    if !authorized {
        return None;
    }
    if !control::has_room(
        stored.0, kind, matches!(current, annex_step::ControlBasis::Moving(_)), matches!(shape, head::HeadShape::Cold { .. }),
    ) || !annex_step::sealed(Some(old), new) {
        return None;
    }
    // Control space covers the open head's reserve. The encoded annex
    // fits the byte limit independently of the selection.
    proof {
        assert(head::reserved(head::kept_state(shape))
            <= control::kept(kind, current is Moving, shape is Cold));
    }
    match prepare_annex(shape, stored.0, observed.0, encoded_len) {
        Ok(next) => Some(next),
        Err(_) => None,
    }
}

spec fn reflects_shape<H, S: Fn(&H) -> HeadShape>(shape: S, view: spec_fn(H) -> HeadShape) -> bool {
    &&& forall|h: &H| #[trigger] call_requires(shape, (h,))
    &&& forall|h: &H, s: HeadShape| #[trigger] call_ensures(shape, (h,), s) ==> s == view(*h)
}

fn annex_len(data: &Vec<u8>) -> (length: usize)
    ensures length == data@.len(),
{
    data.len()
}

fn annex_view(data: &Vec<u8>) -> (view: &[u8])
    ensures view@ == data@,
{
    data.as_slice()
}

spec fn answers<D, K, H>(
    version: u64, nonce: u128, requested: Seq<u8>, observed: HeadRecord<D, K, H, Vec<u8>>,
    view: spec_fn(H) -> HeadShape, reply: Verdict<CasDecision>,
) -> bool {
    let next = observed.version.0 == version;
    let matched = observed.nonce == nonce && !(view(observed.head) is End) && requested == observed.annex@;
    &&& (reply == Verdict::Decided(CasDecision::Won)) == (next && matched)
    &&& (reply == Verdict::Decided(CasDecision::Lost)) == (next && !matched)
    &&& (reply == Verdict::<CasDecision>::Pending) == !next
}

/// Settle against the original staged record before dropping its nonce.
fn annex_reply<D, K, H, S: Fn(&H) -> HeadShape>(
    sent: &HeadRecord<D, K, H, Vec<u8>>, observed: HeadRecord<D, K, H, Vec<u8>>,
    shape: S, Ghost(view): Ghost<spec_fn(H) -> HeadShape>,
) -> (reply: Verdict<CasDecision>)
    requires sent.version.0 > 0, reflects_shape(shape, view),
    ensures answers(sent.version.0, sent.nonce, sent.annex@, observed, view, reply),
{
    sent.judge(&observed, shape, annex_view)
}

/// One Logkeeper proposal supplies both the RTDB receiver's input and
/// the record used to judge any ambiguous reply. Delivery and readback
/// may observe different heads. The two collection sections are the
/// decoded projections checked independently by RTDB.
fn annex_delivery<D: PartialEq, K: PartialEq, H: PartialEq, S: Fn(&H) -> HeadShape + Copy>(
    original: HeadRecord<D, K, H, Vec<u8>>, expected: HeadVersion, requested: Vec<u8>,
    current: &HeadRecord<D, K, H, Vec<u8>>, observed: HeadRecord<D, K, H, Vec<u8>>,
    shape: S, Ghost(view): Ghost<spec_fn(H) -> HeadShape>, prior: History, new: History,
) -> (out: Result<(bool, Verdict<CasDecision>), Refusal>)
    requires
        told_by_eq::<D>(), told_by_eq::<K>(), told_by_eq::<H>(),
        reflects_shape(shape, view),
    ensures
        head::annex_status(view(original.head), original.version.0, expected.0,
            requested@.len() as usize, match out { Ok(_) => Ok(()), Err(r) => Err(r) }),
        out.is_ok() == (!(view(original.head) is End) && original.version == expected
            && requested@.len() <= head::MAX_HEAD_ANNEX
            && expected.0 + 1 + head::reserved(head::kept_state(view(original.head))) <= u64::MAX),
        out matches Ok((accepted, reply)) ==> {
            &&& accepted == (
                deliveries::matches_source(view(current.head), (current.version.0, current.nonce),
                    (original.version.0, original.nonce))
                && current.db == original.db && current.feed_key == original.feed_key
                && current.head == original.head && annex_step::permitted(prior, new)
            )
            &&& answers((expected.0 + 1) as u64, original.nonce, requested@, observed, view, reply)
        },
{
    let mut sent = original;
    sent.stage(expected, requested, shape, annex_len)?;
    let now = shape(&current.head);
    let admitted = annex_step::accepts(
        (current.version.0, current.nonce), (sent.version.0, sent.nonce),
        matches!(now, HeadShape::End { .. }),
        current.db == sent.db, current.feed_key == sent.feed_key, current.head == sent.head,
    );
    proof {
        assert(admitted == (!(now is End) && current.version.0 == expected.0
            && current.nonce == sent.nonce && current.db == sent.db && current.feed_key == sent.feed_key
            && current.head == sent.head));
    }
    let accepted = admitted && annex_step::direct(prior, new);
    let reply = annex_reply(&sent, observed, shape, Ghost(view));
    Ok((accepted, reply))
}

fn open_shape(parked: &Option<u64>) -> (s: HeadShape)
    ensures s == match parked { Some(at) => HeadShape::Cold { through: *at }, None => HeadShape::Hot },
{
    match parked { Some(at) => HeadShape::Cold { through: *at }, None => HeadShape::Hot }
}

/// The two receiver paths have opposite nonce requirements. For any
/// immediate successor passing its identity check the Logkeeper sender
/// can decide the outcome using the original proposal. Other admission
/// gates may veto a well-identified proposal before its conditional put.
fn competing_successor<D: PartialEq, K: PartialEq, H: PartialEq, S: Fn(&H) -> HeadShape + Copy>(
    current: HeadRecord<D, K, H, Vec<u8>>, observed: HeadRecord<D, K, H, Vec<u8>>,
    requested: Vec<u8>, sealed: bool, shape: S, Ghost(view): Ghost<spec_fn(H) -> HeadShape>,
) -> (out: Result<(bool, Verdict<CasDecision>), Refusal>)
    requires
        told_by_eq::<D>(), told_by_eq::<K>(), told_by_eq::<H>(),
        reflects_shape(shape, view),
    ensures
        out.is_ok() == (!(view(current.head) is End) && requested@.len() <= head::MAX_HEAD_ANNEX
            && current.version.0 + 1 + head::reserved(head::kept_state(view(current.head))) <= u64::MAX),
        out matches Ok((accepted, reply)) ==> {
            &&& accepted == (observed.version.0 == current.version.0 + 1 && if sealed {
                observed.nonce != current.nonce
            } else {
                observed.nonce == current.nonce && observed.db == current.db
                    && observed.feed_key == current.feed_key && observed.head == current.head
            })
            &&& accepted ==> reply == Verdict::Decided(
                if !sealed && observed.annex@ == requested@ { CasDecision::Won } else { CasDecision::Lost }
            )
            &&& answers((current.version.0 + 1) as u64, current.nonce, requested@, observed, view, reply)
        },
{
    let ended = matches!(shape(&current.head), HeadShape::End { .. });
    let accepted = if sealed {
        annex_step::successor(current.version.0, observed.version.0, ended)
            && current.prepare_nonce(observed.nonce).is_some()
    } else {
        annex_step::accepts(
            (current.version.0, current.nonce), (observed.version.0, observed.nonce), ended,
            current.db == observed.db, current.feed_key == observed.feed_key, current.head == observed.head,
        )
    };
    let expected = current.version;
    let mut proposal = current;
    proposal.stage(expected, requested, shape, annex_len)?;
    let reply = annex_reply(&proposal, observed, shape, Ghost(view));
    Ok((accepted, reply))
}

/// A cold wake preserves placement and a cold rehome preserves the
/// image. Each can carry the same version and annex as a direct write.
/// A repeated nonce would turn either into a false win. Both ends deny
/// exactly that draw. Any projection of the nonce supporting this
/// readback language must separate every unequal pair.
fn seal_probe<I>(
    source: u128, draw: u128, through: u64, wake: bool,
    Ghost(project): Ghost<spec_fn(u128) -> I>,
    Ghost(answer): Ghost<spec_fn(I) -> Verdict<CasDecision>>,
) -> (out: (bool, bool, Verdict<CasDecision>))
    requires !wake || through < u64::MAX - 1,
    ensures
        out.0 == (draw != source) && out.1 == out.0,
        out.2 == Verdict::Decided(if draw == source { CasDecision::Won } else { CasDecision::Lost }),
        out.1 && answer(project(source)) == Verdict::Decided(CasDecision::Won)
            && answer(project(draw)) == out.2 ==> project(source) != project(draw),
{
    let ghost view = |parked: Option<u64>| match parked {
        Some(through) => HeadShape::Cold { through },
        None => HeadShape::Hot,
    };
    let original = HeadRecord {
        db: 3u64, feed_key: 5u64, version: HeadVersion(1), nonce: source, head: Some(through), annex: Vec::new(),
    };
    let current = HeadRecord {
        db: 3u64, feed_key: 5u64, version: HeadVersion(1), nonce: source, head: Some(through), annex: Vec::new(),
    };
    let direct = HeadRecord {
        db: 3u64, feed_key: 5u64, version: HeadVersion(2), nonce: source, head: Some(through), annex: Vec::new(),
    };
    let none = History { floor: 0, collected: 0, held: None };
    let result = annex_delivery(
        original, HeadVersion(1), Vec::new(), &current, direct, open_shape, Ghost(view), none, none,
    );
    assert(result == Ok::<_, Refusal>((true, Verdict::Decided(CasDecision::Won))));
    let next = if wake { head::NextShape::Hot { handover: None } } else { head::NextShape::Move };
    let plan = head::transition(open_shape(&current.head), next, head::Recovered::NotRun);
    assert(plan == Ok::<_, Refusal>(if wake {
        head::Transition::Install { base: (through + 1) as u64 }
    } else {
        head::Transition::Rehome { through }
    }));
    let ready = current.prepare_nonce(draw).is_some();
    let rival = HeadRecord {
        db: if wake { 3u64 } else { 4u64 }, feed_key: 5u64, version: HeadVersion(2), nonce: draw,
        head: if wake { None } else { Some(through) }, annex: Vec::new(),
    };
    let Ok((accepted, reply)) = competing_successor(
        current, rival, Vec::new(), true, open_shape, Ghost(view),
    ) else {
        return (false, false, Verdict::Pending);
    };
    (ready, accepted, reply)
}

/// This is the journal admission check, before a fresh head witness.
/// The two bounds of a single keeper round need no ordering assumption.
/// Its lower bound alone determines expiry.
fn witnessed_candidate(
    entries: &[(u128, Row<WitnessedDeadline>)], lower: Timestamp, upper: Timestamp,
    candidate: u64, previous: u64, archive_bound: u64,
    Ghost(scan): Ghost<Scan<u128, WitnessedDeadline>>,
) -> (accepted: Option<u64>)
    ensures
        (accepted is Some) == (previous < candidate && admissible_cut(entries@, |id: u128| id,
            |until: WitnessedDeadline| until.instant().0 <= lower.0, archive_bound)),
        accepted matches Some(version) ==> {
            let links = row_links(entries@, |id: u128| id);
            let past = |d: WitnessedDeadline| d.instant().0 <= lower.0;
            &&& version == candidate && previous < version
            &&& (archive_bound <= 1 || (exists|base: u64|
                #[trigger] first_in(links, links.len() as int, Some(base))
                    && released_range(entries@, past, base, archive_bound)
                    && (sampled(scan, entries@) ==> backed_range(scan, entries@, past, base, archive_bound))))
        },
{
    let key = |id: u128| -> (value: u128)
        ensures value == id,
    { id };
    let expired = |until: WitnessedDeadline| -> (yes: bool)
        ensures yes == (until.instant().0 <= lower.0),
    {
        matches!(until.judge_interval(lower, upper), DeadlineVerdict::Past)
    };
    let accepted = collection_receipt_matches_journal(
        entries, key, expired, candidate, previous, archive_bound, 0,
    );
    let mut j: usize = 0;
    while j < entries.len()
        invariant
            j <= entries@.len(),
            frontier::total(key), frontier::total(expired),
            frontier::projects(key, |id: u128| id),
            frontier::projects(expired, |d: WitnessedDeadline| d.instant().0 <= lower.0),
            forall|k: int| 0 <= k < j ==> #[trigger] call_ensures(key, (entries@[k].0,), entries@[k].0),
            forall|k: int| 0 <= k < j ==> match (#[trigger] entries@[k]).1.state {
                Settled(d) => call_ensures(expired, (d,), d.instant().0 <= lower.0),
                _ => true,
            },
        decreases entries@.len() - j,
    {
        let _ = key(entries[j].0);
        if let Settled(d) = entries[j].1.state {
            let _ = expired(d);
        }
        j += 1;
    }
    proof {
        let id_fn = |id: u128| id;
        let past = |d: WitnessedDeadline| d.instant().0 <= lower.0;
        frontier::total_projects(key);
        frontier::total_projects(expired);
        assert forall|k: int| 0 <= k < entries@.len() implies {
            &&& result_of(key)(entries@[k].0) == id_fn(entries@[k].0)
            &&& match (#[trigger] entries@[k]).1.state {
                Settled(d) => result_of(expired)(d) == past(d),
                _ => true,
            }
        } by {
            assert(call_ensures(key, (entries@[k].0,), entries@[k].0));
            if let Settled(d) = entries@[k].1.state {
                assert(call_ensures(expired, (d,), d.instant().0 <= lower.0));
            }
        }
        assert(row_links(entries@, result_of(key)) =~= row_links(entries@, id_fn));
        assert(frontier::row_holds(entries@, result_of(expired)) =~= frontier::row_holds(entries@, past));
        assert forall|b: u64| #[trigger] released_range(entries@, result_of(expired), b, archive_bound)
            == released_range(entries@, past, b, archive_bound) by {
            assert forall|i: int| 0 <= i < entries@.len() implies
                laws::released((#[trigger] entries@[i]).1, result_of(expired))
                    == laws::released(entries@[i].1, past) by {
                if let Settled(d) = entries@[i].1.state {
                    assert(result_of(expired)(d) == past(d));
                }
            }
            assert forall|p: u64| b <= p < archive_bound implies
                #[trigger] laws::released_position(entries@, result_of(expired), p)
                    == laws::released_position(entries@, past, p) by {
                if laws::released_position(entries@, result_of(expired), p) {
                    let i = choose|i: int| 0 <= i < entries@.len()
                        && (#[trigger] entries@[i]).1.extent.base <= p <= entries@[i].1.extent.end
                        && laws::released(entries@[i].1, result_of(expired));
                    assert(laws::released(entries@[i].1, past));
                }
                if laws::released_position(entries@, past, p) {
                    let i = choose|i: int| 0 <= i < entries@.len()
                        && (#[trigger] entries@[i]).1.extent.base <= p <= entries@[i].1.extent.end
                        && laws::released(entries@[i].1, past);
                    assert(laws::released(entries@[i].1, result_of(expired)));
                }
            }
            if released_range(entries@, result_of(expired), b, archive_bound) {
                assert forall|j: int| 0 <= j < entries@.len() && #[trigger] entries@[j].1.extent.base < archive_bound
                    && (b <= entries@[j].1.extent.end || b <= entries@[j].1.extent.base)
                    implies laws::released(entries@[j].1, past) by {
                    assert(laws::released(entries@[j].1, result_of(expired)));
                }
                assert forall|p: u64| b <= p < archive_bound implies
                    #[trigger] laws::released_position(entries@, past, p) by {
                    assert(laws::released_position(entries@, result_of(expired), p));
                }
            }
            if released_range(entries@, past, b, archive_bound) {
                assert forall|j: int| 0 <= j < entries@.len() && #[trigger] entries@[j].1.extent.base < archive_bound
                    && (b <= entries@[j].1.extent.end || b <= entries@[j].1.extent.base)
                    implies laws::released(entries@[j].1, result_of(expired)) by {
                    assert(laws::released(entries@[j].1, past));
                }
                assert forall|p: u64| b <= p < archive_bound implies
                    #[trigger] laws::released_position(entries@, result_of(expired), p) by {
                    assert(laws::released_position(entries@, past, p));
                }
            }
        }
        if admissible_cut(entries@, result_of(key), result_of(expired), archive_bound) {
            let links = row_links(entries@, id_fn);
            if !first_in(links, links.len() as int, None) || archive_bound > 1 {
                let (b, o) = choose|b: u64, o: Seq<usize>| {
                    &&& first_in(links, links.len() as int, Some(b))
                    &&& #[trigger] follows(links, Some(b), o)
                    &&& frontier::walked(links, b, o)
                    &&& archive_bound <= frontier::after_chain(b, frontier::last_end(links, o))
                    &&& released_range(entries@, result_of(expired), b, archive_bound)
                };
                assert(released_range(entries@, past, b, archive_bound));
            }
        }
        if admissible_cut(entries@, id_fn, past, archive_bound) {
            let links = row_links(entries@, id_fn);
            if !first_in(links, links.len() as int, None) || archive_bound > 1 {
                let (b, o) = choose|b: u64, o: Seq<usize>| {
                    &&& first_in(links, links.len() as int, Some(b))
                    &&& #[trigger] follows(links, Some(b), o)
                    &&& frontier::walked(links, b, o)
                    &&& archive_bound <= frontier::after_chain(b, frontier::last_end(links, o))
                    &&& released_range(entries@, past, b, archive_bound)
                };
                assert(released_range(entries@, result_of(expired), b, archive_bound));
            }
        }
        assert(admissible_cut(entries@, result_of(key), result_of(expired), archive_bound)
            == admissible_cut(entries@, id_fn, past, archive_bound));
        if accepted is Some && archive_bound > 1 {
            let links = row_links(entries@, id_fn);
            let (base, order) = choose|b: u64, o: Seq<usize>| {
                &&& first_in(links, links.len() as int, Some(b))
                &&& #[trigger] follows(links, Some(b), o)
                &&& frontier::walked(links, b, o)
                &&& archive_bound <= frontier::after_chain(b, frontier::last_end(links, o))
                &&& released_range(entries@, past, b, archive_bound)
            };
            if sampled(scan, entries@) {
                sampled_range(scan, entries@, past, base, archive_bound);
            }
        }
    }
    accepted
}

/// Mirror the two refusals of the caller without mounting its RPC errors.
#[derive(Clone, Copy)]
enum Denial { InvalidBasis, Corrupted }

type Pending = Option<(u64, WitnessedDeadline)>;
type Decision = (Result<bool, Denial>, u64, Pending);

spec fn bounded(floor: u64, before: u64, held: Pending) -> bool {
    &&& before <= floor
    &&& held matches Some((at, _)) ==> before < at <= floor
}

spec fn armable(upper: Timestamp, length: (u64, u32), rate: u32) -> bool {
    &&& rate < 1_000_000
    &&& lapse_deadline::nanoseconds(length) <= u64::MAX as int * 1_000
    &&& upper.0 as int + lapse_deadline::covering_wait(length, rate) <= i64::MAX
}

spec fn arm_at(upper: Timestamp, length: (u64, u32), rate: u32) -> Result<WitnessedDeadline, Denial> {
    if armable(upper, length, rate) {
        let expiry = upper.0 as int + lapse_deadline::covering_wait(length, rate);
        Ok(WitnessedDeadline::exact(Timestamp(expiry as i64)))
    } else {
        Err(Denial::Corrupted)
    }
}

/// Concrete production callbacks. Duration parts and the effective
/// rate come from the witness and the configured key lease.
fn key_deadline(upper: Timestamp, length: (u64, u32), rate: u32)
    -> (armed: Result<WitnessedDeadline, Denial>)
    ensures
        armed == arm_at(upper, length, rate),
        (armed is Ok) == armable(upper, length, rate),
        armed matches Ok(d) ==> {
            &&& d.instant().0 == upper.0 as int + lapse_deadline::covering_wait(length, rate)
            &&& d.instant().0 >= lapse_deadline::fence(upper, length) + 1_000
        },
{
    match lapse_deadline::with_rate_margin(upper, length, rate) {
        None => Err(Denial::Corrupted),
        Some(t) => Ok(WitnessedDeadline::at(t)),
    }
}

/// The candidate may exceed the previously armed claim. Only the
/// earlier claim can be collected. The surplus gets its own wait.
fn record(
    floor: u64, before: u64, held: Pending, candidate: u64,
    lower: Timestamp, upper: Timestamp, length: (u64, u32), rate: u32,
) -> (decision: Decision)
    ensures
        decision == release::step(floor, before, held, candidate, Denial::InvalidBasis,
            |until: WitnessedDeadline| until.instant().0 <= lower.0, arm_at(upper, length, rate)),
        decision.0 != Ok(true) ==> decision.1 == before && decision.2 == held,
        annex_step::permitted(
            History { floor, collected: before, held },
            History { floor, collected: decision.1, held: decision.2 }),
        bounded(floor, before, held) ==> {
            &&& bounded(floor, decision.1, decision.2)
            &&& before <= decision.1
            &&& (decision.1 > before) == (held matches Some((at, until))
                && at <= candidate <= floor && until.instant().0 <= lower.0
                && (at == candidate || armable(upper, length, rate)))
            &&& decision.1 > before ==> (held matches Some((at, _)) && decision.1 == at)
            &&& decision.0 == Ok(true) ==> {
                &&& decision.1 <= candidate <= floor
                &&& (decision.2 is None) == (candidate == decision.1)
                &&& decision.2 matches Some((next, d)) ==> {
                    &&& next == candidate
                    &&& d.instant().0 == upper.0 as int + lapse_deadline::covering_wait(length, rate)
                    &&& d.instant().0 >= lapse_deadline::fence(upper, length) + 1_000
                }
            }
        },
{
    let expired = |d: WitnessedDeadline| -> (past: bool)
        ensures past == (d.instant().0 <= lower.0),
    {
        matches!(d.judge_interval(lower, upper), DeadlineVerdict::Past)
    };
    let armed = key_deadline(upper, length, rate);
    let arm = || -> (r: Result<WitnessedDeadline, Denial>)
        ensures r == arm_at(upper, length, rate),
    { armed };
    let mut collected = before;
    let mut pending = held;
    let reply = release::advance(
        floor, &mut collected, &mut pending, candidate, Denial::InvalidBasis, expired, arm,
    );
    proof {
        assert(release::models_release(
            expired, arm, |until: WitnessedDeadline| until.instant().0 <= lower.0, arm_at(upper, length, rate),
        ));
    }
    (reply, collected, pending)
}

/// Either head layout reopens the exact pair, including a signed
/// deadline. Bits and bytes for other sections survive the bounded read.
fn reopen(
    floor: u64, before: u64, pending: Pending, suffix: &[u8], other_flags: u16,
) -> (decoded: (u64, Pending))
    requires bounded(floor, before, pending), other_flags & 0x60u16 == 0,
    ensures decoded == (before, pending),
{
    let mut data = Vec::new();
    let bits = collection::append(&mut data, before, pending);
    let flags = other_flags | bits;
    proof {
        collection::masks();
        assert(bits == 0u16 || bits == 32u16 || bits == 96u16);
        assert(bits & 96u16 == bits && (other_flags | bits) & 96u16 == bits)
            by (bit_vector) requires
                bits == 0u16 || bits == 32u16 || bits == 96u16, other_flags & 96u16 == 0;
        collection::recover(before, pending, floor, Seq::empty(), bits);
        assert(data@ =~= collection::body(before, pending) + Seq::<u8>::empty());
    }
    let inline = collection::inline(data.as_slice(), floor);
    proof {
        assert(inline == Some((before, pending))) by {
            let from_length = if data@.len() == 0 { 0u16 } else if data@.len() == 8 {
                collection::COLLECTED
            } else {
                collection::COLLECTED | collection::CANDIDATE
            };
            assert(from_length == bits);
            assert(inline is Some);
            let alternate = inline->0;
            collection::recover(alternate.0, alternate.1, floor, Seq::empty(), bits);
        }
    }
    data.extend_from_slice(suffix);
    proof {
        collection::recover(before, pending, floor, suffix@, flags);
    }
    let (position, claim, rest) = collection::read(data.as_slice(), floor, flags).unwrap();
    proof { assert(rest@ == suffix@); }
    (position, claim)
}

/// A caller that can submit every clean candidate and observe any
/// signed point interval can distinguish any two held claims in one
/// pass. A difference in the collected position is observable directly.
/// The claim at the smaller position, then earlier time, needs no rearm.
fn claim_probe(
    floor: u64, before: u64, left: Pending, right: Pending, length: (u64, u32), rate: u32,
) -> (probe: (u64, Timestamp, u64, u64))
    requires
        bounded(floor, before, left), bounded(floor, before, right), left != right,
    ensures
        before < probe.0 <= floor, probe.2 != probe.3,
        (probe.2 == before && probe.3 == probe.0) || (probe.3 == before && probe.2 == probe.0),
        probe.2 == release::step(floor, before, left, probe.0, Denial::InvalidBasis,
            |until: WitnessedDeadline| until.instant().0 <= probe.1.0, arm_at(probe.1, length, rate)).1,
        probe.3 == release::step(floor, before, right, probe.0, Denial::InvalidBasis,
            |until: WitnessedDeadline| until.instant().0 <= probe.1.0, arm_at(probe.1, length, rate)).1,
{
    let (at, deadline) = match left {
        None => right.unwrap(),
        Some(a) => match right {
            None => a,
            Some(b) => {
                proof {
                    a.1.from_instant();
                    b.1.from_instant();
                }
                if a.0 < b.0 || a.0 == b.0 && a.1.as_micros() < b.1.as_micros() { a } else { b }
            }
        },
    };
    let point = deadline.as_timestamp();
    let x = record(floor, before, left, at, point, point, length, rate);
    let y = record(floor, before, right, at, point, point, length, rate);
    (at, point, x.1, y.1)
}

/// Reopen the proposed collection section before considering publication. The journal and head
/// rounds are distinct. Neither success of that comparison nor complete
/// enumeration of retirement names is required to characterize the edit.
fn witnessed_receipt(
    entries: &[(u128, Row<WitnessedDeadline>)], journal_lower: Timestamp, journal_upper: Timestamp,
    floor: u64, before: u64, held: Pending, required: u64, archive_bound: u64,
    head_lower: Timestamp, head_upper: Timestamp, length: (u64, u32), rate: u32,
    suffix: &[u8], other_flags: u16,
    Ghost(scan): Ghost<Scan<u128, WitnessedDeadline>>,
) -> (edit: Decision)
    requires bounded(floor, before, held), other_flags & 0x60u16 == 0,
    ensures
        annex_step::permitted(
            History { floor, collected: before, held },
            History { floor, collected: edit.1, held: edit.2 }),
        edit == deliveries::proposed(entries@, journal_lower, floor, before, held, required,
            archive_bound, head_lower, head_upper, length, rate),
        ({
            let past = |d: WitnessedDeadline| d.instant().0 <= journal_lower.0;
            let clean = admissible_cut(entries@, |id: u128| id, past, archive_bound);
            &&& bounded(floor, edit.1, edit.2) && before <= edit.1
            &&& (edit.1 > before) == (clean && (held matches Some((at, until))
                && at <= required <= floor && until.instant().0 <= head_lower.0
                && (at == required || armable(head_upper, length, rate))))
            &&& edit.1 > before ==> (held matches Some((at, _)) && edit.1 == at)
            &&& edit.0 != Ok(true) ==> edit.1 == before && edit.2 == held
            &&& edit.0 == Ok(true) ==> {
                let links = row_links(entries@, |id: u128| id);
                &&& before < required <= floor && clean
                &&& (archive_bound <= 1 || (exists|base: u64|
                    #[trigger] first_in(links, links.len() as int, Some(base))
                    && released_range(entries@, past, base, archive_bound)
                    && (sampled(scan, entries@) ==> backed_range(scan, entries@, past, base, archive_bound))))
                &&& (edit.2 is None) == (required == edit.1)
                &&& edit.2 matches Some((at, d)) ==> {
                    &&& at == required
                    &&& d.instant().0 == head_upper.0 as int + lapse_deadline::covering_wait(length, rate)
                    &&& d.instant().0 >= lapse_deadline::fence(head_upper, length) + 1_000
                }
            }
        }),
{
    hide(admissible_cut);
    hide(released_range);
    hide(release::step);
    let Some(candidate) = witnessed_candidate(
        entries, journal_lower, journal_upper, required, before, archive_bound, Ghost(scan),
    ) else {
        return (Ok(false), before, held);
    };
    let (reply, collected, pending) = record(floor, before, held, candidate, head_lower, head_upper, length, rate);
    proof {
        // The exact claim never needs a replacement deadline. Its
        // lower-bound test is independent of every other clock field.
        if let Some((at, d)) = held {
            if at == candidate {
                assert((collected == at) == (d.instant().0 <= head_lower.0));
            }
        }
    }
    if matches!(reply, Ok(true)) {
        let (position, claim) = reopen(floor, collected, pending, suffix, other_flags);
        (reply, position, claim)
    } else {
        (reply, before, held)
    }
}

/// The local beginning at one forces the pass to release every
/// observed copy starting there, including a zero-length rival.
proof fn at_origin(
    rows: Seq<(u128, Row<WitnessedDeadline>)>, floor: Timestamp, i: int,
)
    requires
        0 <= i < rows.len(), rows[0].1.extent.begins_log, rows[0].1.extent.base == 1,
        rows[i].1.extent.base == 1,
        admissible_cut(rows, |id: u128| id, |d: WitnessedDeadline| d.instant().0 <= floor.0, 3),
    ensures rows[i].1.state matches Settled(d) && d.instant().0 <= floor.0,
{
    let links = row_links(rows, |id: u128| id);
    let past = |d: WitnessedDeadline| d.instant().0 <= floor.0;
    assert(admissible_cut(rows, |id: u128| id, past, 3));
    assert(links.len() == rows.len() && links[0].begins_log && links[0].base == 1);
    let (b, o) = choose|b: u64, o: Seq<usize>| {
        &&& first_in(links, links.len() as int, Some(b))
        &&& #[trigger] follows(links, Some(b), o)
        &&& frontier::walked(links, b, o)
        &&& 3 <= frontier::after_chain(b, frontier::last_end(links, o))
        &&& released_range(rows, past, b, 3)
    };
    assert(first_in(links, links.len() as int, Some(b)));
    assert(b <= links[0].base);
    assert(released_range(rows, past, b, 3));
    assert(b <= rows[i].1.extent.base < 3);
    assert(laws::released(rows[i].1, past));
}

/// The same certified prefix is held immediately before the deadline
/// and released at equality. Omitting a single unsettled empty extent
/// turns a refusal into a receipt even at the same witnessed time.
#[verifier::spinoff_prover]
fn missing_copy_changes_the_candidate(Ghost(scan): Ghost<Scan<u128, WitnessedDeadline>>) {
    let origin = Row {
        format: retirement::SEGMENT_RETIREMENT_FORMAT,
        extent: retirement::SegmentExtent { base: 1, end: 2, begins_log: true, predecessor: None },
        state: Settled(WitnessedDeadline::from_micros(20)),
    };
    let rival = Row {
        format: retirement::SEGMENT_RETIREMENT_FORMAT,
        extent: retirement::SegmentExtent { base: 1, end: 0, begins_log: false, predecessor: None },
        state: retirement::SegmentRetirementState::Pending,
    };
    let listed = [(1u128, origin)];
    let both = [(1u128, origin), (2u128, rival)];
    let before = witnessed_candidate(&listed, Timestamp(19), Timestamp(25), 2, 1, 3, Ghost(scan));
    let exact = witnessed_candidate(&listed, Timestamp(20), Timestamp(25), 2, 1, 3, Ghost(scan));
    let held = witnessed_candidate(&both, Timestamp(20), Timestamp(25), 2, 1, 3, Ghost(scan));
    proof {
        if before is Some { at_origin(listed@, Timestamp(19), 0); }
        if held is Some { at_origin(both@, Timestamp(20), 1); }
        assert(before is None && held is None);
        let id = |id: u128| id;
        let past = |d: WitnessedDeadline| d.instant().0 <= 20;
        let links = row_links(listed@, id);
        let order = seq![0usize];
        assert(links[0].begins_log && links[0].base == 1);
        assert(first_in(links, 1, Some(1)));
        assert(follows(links, Some(1), order)) by { reveal(follows); }
        assert(frontier::walked(links, 1, order));
        assert(frontier::last_end(links, order) == Some(2));
        assert(laws::released(listed@[0].1, past));
        assert forall|p: u64| 1 <= p < 3 implies
            #[trigger] laws::released_position(listed@, past, p) by {
            assert(listed@[0].1.extent.base <= p <= listed@[0].1.extent.end);
        }
        assert(released_range(listed@, past, 1, 3));
        assert(admissible_cut(listed@, id, past, 3));
        assert(exact == Some(2u64));
    }
}

/// Evaluate the persisted scalar in the same interval as a direct read.
fn read_terminal(maximum: i64, lower: Timestamp, upper: Timestamp)
    -> (answer: (WitnessedDeadline, bool))
    ensures answer.0.instant().0 == maximum, answer.1 == (maximum <= lower.0),
{
    let until = WitnessedDeadline::from_micros(maximum);
    let past = matches!(until.judge_interval(lower, upper), DeadlineVerdict::Past);
    (until, past)
}

/// Over signed point observations, two stored deadlines are equivalent
/// exactly when equal. The earlier point distinguishes every unequal pair.
fn terminal_probe(left: i64, right: i64) -> (probe: (Timestamp, bool, bool))
    ensures
        probe.1 == (left <= probe.0.0),
        probe.2 == (right <= probe.0.0),
        (probe.1 == probe.2) == (left == right),
{
    let at = Timestamp(if left <= right { left } else { right });
    let (_, a) = read_terminal(left, at, at);
    let (_, b) = read_terminal(right, at, at);
    (at, a, b)
}

/// After validating the named end of a terminal tile, its maximum
/// deadline answers every future expiry question on the tile, including
/// one at exact equality.
fn witnessed_terminal(
    entries: &[(u128, Row<WitnessedDeadline>)], last: u128, end: u64,
    lower: Timestamp, upper: Timestamp,
) -> (receipt: Option<(WitnessedDeadline, bool)>)
    ensures receipt matches Some((until, past)) ==> {
        let links = row_links(entries@, |id: u128| id);
        &&& past == (until.instant().0 <= lower.0)
        &&& past == (forall|i: int| 0 <= i < entries@.len() ==>
            (#[trigger] entries@[i].1.state matches Settled(d) && d.instant().0 <= lower.0))
        &&& exists|i: int| 0 <= i < entries@.len() &&
            (#[trigger] entries@[i].1.state matches Settled(d) && d.instant() == until.instant())
        &&& exists|o: Seq<usize>| #[trigger] follows(links, None, o) && ends_at(links, o, last, end)
    },
{
    let key = |id: u128| -> (value: u128) ensures value == id, { id };
    let micros = |d: WitnessedDeadline| -> (value: i64)
        ensures value == d.instant().0,
    { d.as_micros() };
    let count = entries.len();
    let Some(maximum) = terminal(last, end, entries, key, micros) else {
        return None;
    };
    let (until, past) = read_terminal(maximum, lower, upper);
    let mut j: usize = 0;
    while j < entries.len()
        invariant
            j <= entries@.len(),
            frontier::total(key), frontier::total(micros),
            frontier::projects(key, |id: u128| id),
            frontier::projects(micros, |d: WitnessedDeadline| d.instant().0),
            forall|k: int| 0 <= k < j ==> #[trigger] call_ensures(key, (entries@[k].0,), entries@[k].0),
            forall|k: int| 0 <= k < j ==> match (#[trigger] entries@[k]).1.state {
                Settled(d) => call_ensures(micros, (d,), d.instant().0),
                _ => true,
            },
        decreases entries@.len() - j,
    {
        let _ = key(entries[j].0);
        if let Settled(d) = entries[j].1.state {
            let _ = micros(d);
        }
        j += 1;
    }
    proof {
        let id_fn = |id: u128| id;
        let view_fn = |d: WitnessedDeadline| d.instant().0;
        frontier::total_projects(key);
        frontier::total_projects(micros);
        assert forall|k: int| 0 <= k < entries@.len() implies {
            &&& result_of(key)(entries@[k].0) == id_fn(entries@[k].0)
            &&& match (#[trigger] entries@[k]).1.state {
                Settled(d) => result_of(micros)(d) == view_fn(d),
                _ => true,
            }
        } by {
            assert(call_ensures(key, (entries@[k].0,), entries@[k].0));
            if let Settled(d) = entries@[k].1.state {
                assert(call_ensures(micros, (d,), d.instant().0));
            }
        }
        let links = row_links(entries@, id_fn);
        let deadlines = row_deadlines(entries@, view_fn);
        assert(row_links(entries@, result_of(key)) =~= links);
        assert(row_deadlines(entries@, result_of(micros)) =~= deadlines);
        assert(links.len() == count);
        terminal_trace(links, deadlines, last, end, Some(maximum));
        let at = choose|i: int| 0 <= i < deadlines.len() && #[trigger] deadlines[i] == Some(maximum);
        assert(entries@[at].1.state matches Settled(d) && d.instant() == until.instant());
        if past {
            assert forall|i: int| 0 <= i < entries@.len() implies
                (#[trigger] entries@[i].1.state matches Settled(d) && d.instant().0 <= lower.0) by {
                assert(deadlines[i] matches Some(d) && d <= maximum);
            }
        }
    }
    Some((until, past))
}

}

#[path = "../../../../rust/crates/value/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}
