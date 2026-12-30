#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;
extern crate self as logkeeper_law;
extern crate self as rtdb_log;
extern crate self as rtdb_reclaim_ledger;
extern crate self as rtdb_value;

// The law is read from the immutable, common Logkeeper revision in
// Cargo and Lake. The RTDB deadline and register modules are production.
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
mod log_ref;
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
pub use log_ref::LogRef;
pub use segment_header::SegmentHeader;
pub use fence_check::FenceCertificate;
pub use checkpoint_record::{Checkpoint, CheckpointEvidence, NO_ROOT};
/// The cut of a sealed log, as `logkeeper_contract::SealedCut` holds it. Its own module needs the whole head, so the three
/// fields are stated here.
#[derive(Clone, Copy)]
pub struct SealedCut {
    pub through: Lsn,
    pub chain: Digest32,
    pub opaque_root_digest: Digest32,
}
pub mod physical {
    pub use crate::{SealedCut, digest_eq};
}
// As in the Logkeeper roots harness, the header field carrying the
// writer node is opaque. No decoder or decision consumes its
// representation here.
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

extern crate self as rtdb_storage_encoding;
#[path = "../../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../../rust/crates/domain/src/lapse/deadline.rs"]
mod lapse_deadline;

#[path = "../../../../rust/crates/scalar/src/timestamp.rs"]
mod timestamp;
#[path = "../../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;

#[path = "../../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod basis_cut;
pub mod coord {
    pub use crate::{basis_cut::{Cut, TimedCut}, database::DatabaseId, line::{Lsn, WriterEpoch}, database::Version};
}

#[path = "../../../../rust/crates/scalar/src/big_endian.rs"]
mod head_word;
// Register encoding and validation use RTDB's words. Logkeeper owns `crate::big_endian`.
use head_word as word;

#[path = "../../../../rust/crates/reclaim/src/history.rs"]
mod production;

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

#[path = "../../../../rust/crates/tx/src/replay/replay_order.rs"]
mod replay_order;

#[path = "../../../../rust/crates/tx/src/replay/visit.rs"]
mod visit;

#[path = "../../../../rust/crates/reclaim-ledger/src/root_history/projection.rs"]
mod projection;

// Keep the ledger's public paths while the area mounts each leaf beside its laws.
mod collection {
    pub(crate) use crate::{edit::ParkAdmission, register::{Coverage, CoveredRoot, PublishedRoot, RegisteredRoot}};
}
mod root_history {
    pub(crate) use crate::{coverage, coverage::RootHistory, projection, search};
}

use publication::Publication;
use collection::{Coverage, CoveredRoot, RegisteredRoot};
use timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// Independent pins of one retained publication must each respect its original seal.
fn independent_pins(entry: register::PublishedRoot<'_>, first: [u8; 32], second: [u8; 32]) {
    let (_, held) = selection::Selection::registered(entry);
    let left = held.meet(selection::Selection::Object(first));
    let right = held.meet(selection::Selection::Object(second));
    assert(left == if register::allows(Some(entry.constraint()), first) {
        Some(selection::Selection::Object(first))
    } else { None });
    assert(right == if register::allows(Some(entry.constraint()), second) {
        Some(selection::Selection::Object(second))
    } else { None });
}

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
    let empty = register::RootRegister::default();
    let required = std::collections::BTreeSet::new();
    proof {
        empty.empty_register();
        projection::key_order();
    }
    let (book, _) = empty.for_writer(1, history, Some(root), None, &required);
    let entry = book.published_image(root, &image);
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
            None => candidate == checkpoint.opaque_root_digest,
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
    let admitted = register.published_image(reply, &candidate).is_some();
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
            &&& winner == root && accepted == (candidate == checkpoint.opaque_root_digest)
            &&& final(register).pending@.len() == 0
            &&& final(register).covered@ == seq![CoveredRoot {
                root, evidence: Coverage::Seal { object: checkpoint.opaque_root_digest },
            }.observation()]
        } else {
            &&& winner == old(register).answer(root)
            &&& accepted == match old(register).occupant(root.0) {
                Some(held) => register::allows(old(register).lookup(held), candidate),
                None => candidate == checkpoint.opaque_root_digest,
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
    let admitted = register.published_image(winner, &candidate).is_some();
    Some((winner, admitted))
}

/// Decide a drop, then let another writer edit the same register before
/// the drop lands. Whatever the edit is, a covered root still lies at or
/// beyond every record that the basis lets go. The trim rests on the root that
/// `Selected::into_root` gives away.
fn trim_then_edit(
    register: register::RootRegister, evidence: basis::TrimEvidence,
    epoch: u64, change: edit::RootEdit<'_>,
) -> (out: Option<(rtdb_log::DurableRoot, edit::Edited)>)
    requires register.consistent(), change.offered(),
    ensures
        out matches Some((given, edited)) ==> {
            &&& given == evidence.named()
            &&& forall|at: u64| at <= given.cursor().through().0 ==>
                #[trigger] boundary::answers(edited.held().covered@, Some(at))
        },
        out.is_none() ==> !evidence.selected_by(register) || register.epoch > epoch
            || change.regresses(register, epoch) || change.released(register),
{
    let ghost before = register.covered@;
    let inspected = evidence.checkpoint();
    let ghost requested = *inspected;
    let selected = register.select(evidence)?;
    let for_readback = selected.checkpoint();
    let ghost to_open = *for_readback;
    assert(to_open == requested);
    let given = selected.into_root();
    assert(given == to_open);
    match register.edited(epoch, change) {
        Ok(edited) => {
            proof {
                let after = edited.held().covered@;
                let end = given.cursor().through().0;
                basis::carried_on(before, after, end);
                assert forall|at: u64| at <= end implies #[trigger] boundary::answers(after, Some(at)) by {
                    basis::lower(after, end, at);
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
    let mut history = coverage::RootHistory::default();
    proof { history.empty_history(); }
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
    let empty = coverage::RootCheckpoint::default();
    proof { empty.empty_checkpoint(); }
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
                CoveredRoot { root: winner, evidence: Coverage::Seal { object: checkpoint.opaque_root_digest } })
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

/// What the log retirement says of the first `bound` positions: `through` is the last one that nobody reads again.
pub(crate) open spec fn unreadable_below(through: u64, bound: u64) -> bool {
    bound as int <= through as int + 1
}

/// The version that a clean pass may certify. The caller names the first position that somebody can still read, and the
/// last position of all has no next one.
fn witnessed_candidate(through: u64, candidate: u64, previous: u64, archive_bound: u64) -> (accepted: Option<u64>)
    ensures
        (accepted is Some) == (previous < candidate && unreadable_below(through, archive_bound)),
        accepted matches Some(version) ==> version == candidate,
{
    let readable = if through < u64::MAX { through + 1 } else { through };
    production::certified_history_version(candidate, previous, readable, archive_bound)
}

}

#[path = "../../../../rust/crates/storage-encoding/src/algebra/join.rs"]
pub mod algebra_join;
pub mod algebra { pub use crate::algebra_join as join; }

fn main() {}
