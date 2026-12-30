#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
#[path = "../../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../../rust/crates/fold-persisted/src/basis_head.rs"]
mod basis_head;
mod basis;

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
#[path = "../../../../rust/crates/fold-persisted/src/catalog_image/pages/head.rs"]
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
#[path = "../../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../../rust/crates/storage-encoding/src/position/key.rs"]
pub mod position;
#[path = "../../../../rust/crates/fold-persisted/src/sections/catalog/cut.rs"]
pub mod sections;
#[path = "../../../../rust/crates/fold-persisted/src/live/boundary.rs"]
mod boundary;
pub mod live {
    pub use crate::boundary::Boundary;
}
#[path = "../../../../rust/crates/tx/src/replay/replay_order.rs"]
mod replay_order;
#[path = "../../../../rust/crates/tx/src/replay/cut.rs"]
mod cut;

use coord::{Lsn, Version};
use cut::{CutReplay, OwnError};
use position::TransactionKey;
use sections::FlushCut;
use vstd::prelude::*;

verus! {

fn reopened(cut: FlushCut) -> (out: FlushCut)
    ensures out == cut,
{
    let bytes = cut.payload();
    proof { cut.exact(); }
    assert(2 <= bytes@.len() <= 22);
    let restored = FlushCut::read_payload(bytes.as_slice()).unwrap();
    proof { restored.same_wire(&cut); }
    restored
}

fn interrupted(cut: FlushCut, n: usize) {
    let bytes = cut.payload();
    if n >= bytes.len() { return; }
    let short = &bytes[..n];
    if let Some(part) = FlushCut::read_payload(short) {
        assert(bytes@.take(n as int) =~= part.wire());
        trailing(part, bytes.as_slice());
    }
}

// The only complete strict extension adds an end to a version-only cut.
fn trailing(cut: FlushCut, input: &[u8])
    requires input@.len() > cut.wire().len(),
        input@.take(cut.wire().len() as int) == cut.wire(),
{
    let Some(longer) = FlushCut::read_payload(input) else { return; };
    proof {
        let extra = input@.skip(cut.wire().len() as int);
        assert(input@ =~= cut.wire() + extra);
        longer.exact();
        match cut {
            FlushCut::Own { through_tx } => {
                cut_wire::with_version(Some(through_tx), extra);
                assert(longer matches FlushCut::Boundary { through_tx: Some(v), .. } && v == through_tx);
            },
            FlushCut::Boundary { through_tx, end } => {
                let tip = seq![24u8] + varint::bytes(end.0) + extra;
                assert(tip[0] == 24);
                assert(input@ =~= cut_wire::prefix(through_tx) + tip);
                cut_wire::with_version(through_tx, tip);
                assert(tip.skip(1) =~= varint::bytes(end.0) + extra);
                varint::prepend(end.0, extra, u64::MAX);
                assert(false);
            },
        }
    }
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

// With no transaction, replacing the end tag by 8 encodes an own cut.
proof fn wrong_end(tag: u8, through: Option<Version>, end: Lsn)
    requires tag != 24,
    ensures cut_wire::complete(cut_wire::prefix(through) + (seq![tag] + varint::bytes(end.0)))
        == (through.is_none() && tag == 8),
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
    }
}

fn optional_zero(end: Lsn) {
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
    assert(submessage::scan(10, both, Seq::empty()) == Some((Seq::empty(), both))) by { reveal(submessage::scan); }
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
        reveal_with_fuel(varint::capacity, 3);
    }
    assert(without.len() < with.len());
    assert(with@.len() == without@.len() + 2 + pending.wire().len());
    let omitted = head_wire::decode(&with[..without.len()]).unwrap();
    let retained = head_wire::decode(with.as_slice()).unwrap();
    assert(omitted.pending.is_none() && retained.pending.is_some());
}

fn boundary_wire<F: Fn(&[u8]) -> Option<String> + Copy>(
    layout: checkpoint::Layout, text: F,
    punctures: &[Vec<u8>], last: Option<&[u8]>,
    base: Lsn, end: Lsn, writer: boundary::BatchClock, reader: boundary::BatchClock,
    frame: Version, root: Option<Version>, opened: bool,
)
    requires layout.can_place(), crate::submessage::utf8(text),
{
    let selected = writer.select();
    let boundary = selected.section(end);
    let decoded = installed_head(layout, text, punctures, Some(reopened(boundary)), last).unwrap();
    let action = cut::replay(&decoded, base, frame, root, opened);
    assert((action is Ok) == (end.0 + 1 == base.0));
    if action.is_err() { return; }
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

// The journal identifies the transaction by version. Replay keeps the reader's clock.
fn roundtrip<F: Fn(&[u8]) -> Option<String> + Copy>(
    layout: checkpoint::Layout, text: F,
    punctures: &[Vec<u8>], last: Option<&[u8]>,
    writer: TransactionKey, reader: TransactionKey, at: Lsn, frame: Version,
)
    requires writer.tx_id.0 >= 0, reader.tx_id.0 == writer.tx_id.0,
        layout.can_place(), crate::submessage::utf8(text),
{
    let written = FlushCut::Own { through_tx: writer.version().unwrap() };
    let cut = installed_head(layout, text, punctures, Some(reopened(written)), last).unwrap();
    let action = cut::replay(&cut, at, frame, None, false);
    assert(action == Ok(CutReplay::Pending));
    let FlushCut::Own { through_tx } = cut else { assert(false); return; };
    let restored = cut::own(Some(reader), through_tx, false);
    assert(restored == Ok(reader));
    assert((restored == Ok(writer)) == (writer.system_time == reader.system_time));
}

// Check refusal precedence after decoding an arbitrary pending own cut.
fn pending(latest: Option<TransactionKey>, through_tx: Version, prior: bool) {
    let written = FlushCut::Own { through_tx };
    let payload = written.payload();
    let decoded = FlushCut::read_payload(payload.as_slice());
    proof { written.exact(); }
    let cut = decoded.unwrap();
    proof { cut.same_wire(&written); }
    let restored = cut::own(latest, cut.through_tx().unwrap(), prior);
    match latest {
        Some(key) if key.tx_id.0 >= 0 && key.tx_id.0 as u64 == through_tx.0 => {
            assert(restored == if prior { Err(OwnError::Pending) } else { Ok(key) });
        },
        _ => { assert(restored == Err(OwnError::WrongHead)); },
    }
}

}

fn main() {}
