#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_law;
extern crate self as logkeeper_contract;
extern crate self as rtdb_value;
extern crate self as rtdb_log;
extern crate self as rtdb_fold_persisted;

// Immutable Logkeeper modules from the common production and proof pin.
mod acceptance;
mod append_claim;
mod batch_wire;
pub mod big_endian;
mod positions;
pub use positions::Lsn;
extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
#[path = "../../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../../rust/crates/scalar/src/big_endian.rs"]
mod head_word;
#[path = "../../../../rust/crates/log/src/scoped_head/cut.rs"]
mod recorded_cut;
mod scoped_head {
    pub use crate::recorded_cut::RecordedCut;
}
#[path = "../../../../rust/crates/fold-persisted/src/persisted/basis_head.rs"]
mod basis_head;
mod basis;
pub use acceptance::digest_eq;
pub use append_claim::{Digest32, MAX_APPEND_RECORDS};
pub use batch_wire::{BATCH_SEAL_BYTES, BatchSeal};
pub mod physical { pub use crate::{BatchSeal, MAX_APPEND_RECORDS}; }

#[path = "../../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../../rust/crates/scalar/src/varint.rs"]
pub mod varint;
#[path = "../../../../rust/crates/storage-encoding/src/submessage.rs"]
mod submessage;
#[path = "../../../../rust/crates/storage-encoding/src/schema/frame.rs"]
pub mod schema;
#[path = "../../../../rust/crates/history/src/entry/placement.rs"]
mod placement;
#[path = "../../../../rust/crates/history/src/entry/validation.rs"]
mod validation;
#[path = "../../../../rust/crates/history/src/entry/wire.rs"]
mod wire;
#[path = "../../../../rust/crates/fold-persisted/src/catalog/pages/head.rs"]
mod head_pages;
#[path = "../../../verus/entry/checkpoint.rs"]
mod checkpoint;
#[path = "../../../../rust/crates/fold-persisted/src/sections/catalog/cut_wire.rs"]
mod cut_wire;
#[path = "../../../../rust/crates/fold-persisted/src/sections/catalog/head_wire.rs"]
mod head_wire;
#[path = "../../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
pub mod coord { pub use crate::{database::Version, line::{Lsn, WriterEpoch}}; }
#[path = "../../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../../rust/crates/storage-encoding/src/position/key.rs"]
pub mod position;
#[path = "../../../../rust/crates/fold-persisted/src/sections/catalog/cut.rs"]
pub mod sections;
#[path = "../../../../rust/crates/fold-persisted/src/live/boundary.rs"]
mod boundary;
pub mod live {
    pub use crate::boundary::Boundary;
}
#[path = "../../../../rust/crates/log/src/segment_log/replay_order.rs"]
mod replay_order;
#[path = "../../../../rust/crates/tx/src/replay/cut.rs"]
mod cut;
#[path = "../../../../rust/crates/tx/src/replay/evidence.rs"]
mod evidence;

use coord::{Lsn as LocalLsn, Version};
use cut::{BoundaryError, CutReplay, FrameSegment, OwnError};
use position::TransactionKey;
use sections::FlushCut;
use vstd::prelude::*;

verus! {

fn reopened(cut: FlushCut) -> (out: FlushCut)
    ensures out == cut,
{
    let bytes = cut.payload();
    proof { cut.exact(); }
    assert(2 <= bytes@.len() <= 198);
    let restored = FlushCut::read_payload(bytes.as_slice()).unwrap();
    proof { restored.same_wire(&cut); }
    restored
}

fn interrupted(cut: FlushCut, n: usize) {
    let bytes = cut.payload();
    if n >= bytes.len() { return; }
    let short = &bytes[..n];
    let answer = FlushCut::read_payload(short);
    if let Some(part) = answer {
        proof {
            let tail = bytes@.skip(n as int);
            cut.exact();
            part.appended(tail);
            assert(bytes@ =~= part.wire() + tail);
            assert(false);
        }
    }
    assert(answer.is_none());
}

fn trailing(cut: FlushCut, input: &[u8])
    requires input@.len() > cut.wire().len(),
        input@.take(cut.wire().len() as int) == cut.wire(),
{
    proof {
        let extra = input@.skip(cut.wire().len() as int);
        assert(input@ =~= cut.wire() + extra);
        cut.appended(extra);
    }
    let answer = FlushCut::read_payload(input);
    assert(answer.is_none());
}

// Changing the transaction tag to an end tag leaves an unconsumed
// tip. Every other replacement fails before entering the tip.
proof fn wrong_through(tag: u8, through: Version, tip: Seq<u8>)
    requires tag != 8, tip.len() > 0,
    ensures !cut_wire::complete(seq![tag] + varint::bytes(through.0) + tip),
{
    let input = seq![tag] + varint::bytes(through.0) + tip;
    assert(input[0] == tag);
    assert(input.skip(1) =~= varint::bytes(through.0) + tip);
    varint::prepend(through.0, tip, u64::MAX);
}

// Even changing a boundary tag to a seal tag cannot work. The
// canonical end takes at most ten bytes, far fewer than a seal.
proof fn wrong_end(tag: u8, through: Option<Version>, end: LocalLsn)
    requires tag != 24,
    ensures !cut_wire::complete(cut_wire::prefix(through) + (seq![tag] + varint::bytes(end.0))),
{
    let tip = seq![tag] + varint::bytes(end.0);
    let input = cut_wire::prefix(through) + tip;
    assert(tip[0] == tag);
    if through.is_none() && tag == 8 {
        assert(input =~= tip);
        assert(tip.skip(1) =~= varint::bytes(end.0) + Seq::<u8>::empty());
        varint::prepend(end.0, Seq::empty(), u64::MAX);
    } else {
        cut_wire::with_version(through, tip);
        varint::width(end.0);
        submessage::canonical(tip, 18);
    }
}

// Conversely, a boundary tag can consume the seal length, but the
// seal itself would remain. This is a refusal even for length 184.
proof fn wrong_seal(tag: u8, through: Version, seal: Seq<u8>)
    requires tag != 18, seal.len() == 184,
    ensures !cut_wire::complete(cut_wire::prefix(Some(through)) + submessage::bytes(tag, seal)),
{
    let tip = submessage::bytes(tag, seal);
    assert(tip[0] == tag);
    cut_wire::with_version(Some(through), tip);
    assert(tip.skip(1) =~= varint::bytes(184) + seal);
    varint::prepend(184, seal, u64::MAX);
}

proof fn wrong_width(through: Version, seal: Seq<u8>)
    requires seal.len() <= u64::MAX, seal.len() != 184,
    ensures !cut_wire::complete(cut_wire::prefix(Some(through)) + submessage::bytes(18, seal)),
{
    let tip = submessage::bytes(18, seal);
    assert(tip[0] == 18);
    cut_wire::with_version(Some(through), tip);
    submessage::appended(18, seal, Seq::empty());
    assert(tip + Seq::<u8>::empty() =~= tip);
}

fn optional_zero(end: LocalLsn) {
    let absent = FlushCut::Boundary { end, through_tx: None };
    let zero = FlushCut::Boundary { end, through_tx: Some(Version(0)) };
    let empty = reopened(absent);
    let recorded = reopened(zero);
    proof {
        empty.exact();
        recorded.exact();
        assert(varint::bytes(0).len() == 1);
    }
    assert(empty.wire().len() + 2 == recorded.wire().len());
    assert(empty != recorded);
}

// An installed head returns every puncture and the last root as exact
// submessage bytes. Decoding those two leaves is a separate obligation.
fn installed_head<F: Fn(&[u8]) -> Option<String> + Copy>(
    layout: checkpoint::Layout, text: F,
    punctures: &[Vec<u8>], pending: Option<FlushCut>, root: Option<&[u8]>,
) -> (out: Option<FlushCut>)
    requires layout.can_place(), crate::submessage::utf8(text),
    ensures out == pending,
{
    let wire = head_wire::encode(punctures, pending, root);
    let family = layout.family;
    let schema = layout.schema;
    let registers = checkpoint::catalog(layout, wire, text);
    let bytes = checkpoint::payload(&registers, family, schema);
    assert(bytes@ == wire@);
    let restored = head_wire::decode(bytes).unwrap();
    assert(submessage::borrowed(restored.punctured@) == submessage::owned(punctures@));
    assert(head_wire::root(restored.last_root) == head_wire::root(root));
    proof {
        if let (Some(a), Some(b)) = (restored.pending, pending) { a.same_wire(&b); }
    }
    restored.pending
}

// A complete, canonically framed outer field must still pass the inner
// reader. Otherwise the envelope cannot silently discard it.
proof fn bad_pending(rows: Seq<Seq<u8>>, body: Seq<u8>)
    requires
        forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i].len() <= u64::MAX,
        body.len() <= u64::MAX, !cut_wire::complete(body),
    ensures head_wire::parse(submessage::rows(10, rows) + submessage::bytes(18, body)) == None,
{
    let field = submessage::bytes(18, body);
    assert(field[0] == 18);
    submessage::with_rows(10, rows, field);
    head_wire::with_optional(18, Some(body), Seq::empty());
    assert(field + Seq::<u8>::empty() =~= field);
}

proof fn duplicate_pending(first: FlushCut, second: FlushCut)
    ensures head_wire::parse(submessage::bytes(18, first.wire()) +
        submessage::bytes(18, second.wire())) == None,
{
    let tail = submessage::bytes(18, second.wire());
    let both = submessage::bytes(18, first.wire()) + tail;
    first.exact();
    assert(both[0] == 18 && tail[0] == 18);
    submessage::appended(18, first.wire(), tail);
}

proof fn torn_pending(rows: Seq<Seq<u8>>, pending: FlushCut, end: int)
    requires
        forall|i: int| 0 <= i < rows.len() ==> #[trigger] rows[i].len() <= u64::MAX,
        0 < end < submessage::bytes(18, pending.wire()).len(),
    ensures head_wire::parse(submessage::rows(10, rows) +
        submessage::bytes(18, pending.wire()).take(end)) == None,
{
    let field = submessage::bytes(18, pending.wire()).take(end);
    pending.exact();
    submessage::interrupted(18, pending.wire(), end);
    assert(field[0] == 18);
    submessage::with_rows(10, rows, field);
}

// A cut ending exactly before the optional slot is indistinguishable
// from omission. Its enclosing authenticated length remains essential.
fn omitted_pending(punctures: &[Vec<u8>], pending: FlushCut) {
    let without = head_wire::encode(punctures, None, None);
    let with = head_wire::encode(punctures, Some(pending), None);
    proof {
        let field = submessage::bytes(18, pending.wire());
        assert(with@ =~= without@ + field);
        assert(with@.take(without@.len() as int) =~= without@);
        pending.exact();
        varint::fits(pending.wire().len() as u64, 1);
        varint::fits(pending.wire().len() as u64, 2);
        reveal_with_fuel(varint::capacity, 3);
    }
    assert(without.len() < with.len());
    assert((pending is Own) == (with@.len() == without@.len() + 3 + pending.wire().len()));
    assert((pending is Boundary) == (with@.len() == without@.len() + 2 + pending.wire().len()));
    let omitted = head_wire::decode(&with[..without.len()]).unwrap();
    let retained = head_wire::decode(with.as_slice()).unwrap();
    assert(omitted.pending.is_none() && retained.pending.is_some());
}

fn boundary_wire<F: Fn(&[u8]) -> Option<String> + Copy>(
    layout: checkpoint::Layout, text: F,
    punctures: &[Vec<u8>], last: Option<&[u8]>,
    base: LocalLsn, end: LocalLsn, writer: boundary::BatchClock, reader: boundary::BatchClock,
    frame: Version, root: Option<Version>, opened: bool,
)
    requires layout.can_place(), crate::submessage::utf8(text),
{
    let segment = cut::segment_start(base, true);
    let selected = writer.select();
    let Ok(boundary) = segment.boundary(end, end, selected) else {
        assert(end.0 + 1 != base.0);
        return;
    };
    let decoded = installed_head(layout, text, punctures, Some(reopened(boundary)), last).unwrap();
    let action = segment.locate(base).replay(&decoded, base, frame, root, opened);
    let recorded = decoded.through_tx();
    let local = reader.select();
    let restored = local.replay(recorded);
    assert(action == Ok(cut::decision(boundary, frame, root, opened)));
    assert((recorded.is_none()) == (selected.frozen().is_none()));
    assert(restored.is_some() == (
        (local.frozen().is_none() && selected.frozen().is_none()) ||
        (local.frozen() matches Some(r) && selected.frozen() matches Some(w) && r.tx_id == w.tx_id)
    ));
    assert(restored.is_some() ==> restored == Some(local.frozen()));
    assert((restored == Some(selected.frozen())) == (local.frozen() == selected.frozen()));
    assert(recorded == None && !(root matches Some(k) && frame.0 <= k.0) ==>
        action == Ok(CutReplay::Pending));
}

// Writer and reader need not share a clock. The wire identifies the
// transaction by version and retains the complete physical seal.
fn roundtrip<F: Fn(&[u8]) -> Option<String> + Copy>(
    layout: checkpoint::Layout, text: F,
    punctures: &[Vec<u8>], last: Option<&[u8]>,
    base: LocalLsn, continues: bool, applied: LocalLsn, writer: TransactionKey,
    signed: &BatchSeal, reader: TransactionKey, frame: Version,
)
    requires writer.tx_id.0 >= 0, reader.tx_id.0 == writer.tx_id.0,
        layout.can_place(), crate::submessage::utf8(text),
{
    let segment = cut::segment_start(base, continues);
    let version = writer.version().unwrap();
    let Ok(tip) = segment.own_tip(applied, version) else {
        assert(applied.0 < base.0 || applied.0 == u64::MAX);
        return;
    };
    let section = tip.with_seal(signed);
    assert((section is Some) == (
        signed.last.0 == applied.0 && base.0 <= signed.previous_last.0 + 1 &&
        signed.previous_last.0 < applied.0 <= signed.commit.0 &&
        applied.0 <= signed.previous_last.0 + MAX_APPEND_RECORDS
    ));
    let Some(written) = section else { return; };
    let cut = installed_head(layout, text, punctures, Some(reopened(written)), last).unwrap();
    let at = LocalLsn(replay_order::following(applied.0).unwrap());
    let place = segment.locate(at);
    let action = place.replay(&cut, at, frame, None, false);
    assert(action == Ok(CutReplay::Pending));
    let FlushCut::Own { through_tx, seal } = cut else { assert(false); return; };
    let mut record = Vec::new();
    signed.put(&mut record);
    proof { batch_wire::sizes(); }
    assert(record@ == seal@);
    let decoded = BatchSeal::decode(record.as_slice()).unwrap();
    proof { decoded.same_encoding(signed); }
    let restored = place.restore_own(at, Some(reader), through_tx, false, &seal);
    assert(restored == Ok((reader, *signed)));
    assert((restored == Ok((writer, *signed))) == (writer.system_time == reader.system_time));
    let unpaid = place.restore_own(at, Some(reader), through_tx, true, &seal);
    assert(unpaid == Err(OwnError::Pending));
    let absent = place.restore_own(at, None, through_tx, true, &seal);
    assert(absent == Err(OwnError::WrongHead));
}

// The complete decision for any retained bytes. The coordinate test is
// independent of the logical clock even if the two happen to have the
// same numeric value. A prior unpublished cut always excludes a second.
fn pending(
    place: FrameSegment, at: LocalLsn, latest: Option<TransactionKey>, through: Version, prior: bool,
    bytes: &[u8; sections::BATCH_SEAL_BYTES],
) {
    let candidate = BatchSeal::from_bytes(bytes);
    let restored = place.restore_own(at, latest, through, prior, bytes);
    assert((restored is Ok) == (
        (latest matches Some(k) && k.tx_id.0 == through.0) && !prior &&
        candidate.previous_last.0 < candidate.last.0 <= candidate.commit.0 &&
        candidate.last.0 <= candidate.previous_last.0 + MAX_APPEND_RECORDS &&
        candidate.last.0 + 1 == at.0 &&
        (place is Unknown || (place matches FrameSegment::Interior { base } &&
            base.0 <= candidate.previous_last.0 + 1))
    ));
    if let Ok((key, opened)) = restored {
        assert(latest == Some(key));
        assert(opened == candidate);
        let encoded = opened.bytes();
        assert(encoded@ == bytes@);
    }
}

// Every exact-width record decodes to a unique seal. Changing any
// retained byte cannot yield the same successful pending transition.
fn exact_bytes(
    segment: FrameSegment, at: LocalLsn, local: TransactionKey, through: Version,
    left: &[u8; sections::BATCH_SEAL_BYTES], right: &[u8; sections::BATCH_SEAL_BYTES],
) {
    let a = segment.restore_own(at, Some(local), through, false, left);
    let b = segment.restore_own(at, Some(local), through, false, right);
    if let (Ok((x, first)), Ok((y, second))) = (a, b) {
        assert(x == y);
        proof { if left@ == right@ { first.same_encoding(&second); } }
        assert((first == second) == (left@ == right@));
    }
}

// A different segment base can distinguish two replays of identical
// bytes. An unseated read cannot derive the missing lower bound.
fn crossed_segment(
    signed: &BatchSeal, key: TransactionKey, base: LocalLsn, at: LocalLsn,
)
    requires key.tx_id.0 >= 0,
        signed.last.0 + 1 == at.0,
        signed.previous_last.0 < signed.last.0 <= signed.commit.0,
        signed.last.0 <= signed.previous_last.0 + MAX_APPEND_RECORDS,
        signed.previous_last.0 + 1 < base.0 <= signed.last.0,
{
    let through = key.version().unwrap();
    let bytes = signed.bytes();
    let placed = cut::segment_start(base, true).locate(at);
    let seated = placed.restore_own(at, Some(key), through, false, &bytes);
    let unseated = FrameSegment::Unknown.restore_own(at, Some(key), through, false, &bytes);
    assert(seated == Err(OwnError::Evidence(BoundaryError::Misplaced)));
    assert(unseated == Ok((key, *signed)));
}

}

fn main() {}
