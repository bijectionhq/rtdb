#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_law;
extern crate self as logkeeper_contract;
extern crate self as rtdb_value;
extern crate self as rtdb_fold_persisted;

// Immutable Logkeeper modules from the common production and proof pin.
mod acceptance;
mod append_claim;
mod batch_wire;
pub mod big_endian;
mod positions;
pub use acceptance::digest_eq;
pub use append_claim::{Digest32, MAX_APPEND_RECORDS};
pub use batch_wire::{BATCH_SEAL_BYTES, BatchSeal};

#[path = "../../../../rust/crates/value/src/coord/line.rs"]
pub mod coord;
#[path = "../../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../../rust/crates/value/src/position/key.rs"]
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

use coord::{Lsn, Version};
use cut::{BoundaryError, CutReplay, FrameSegment, OwnError};
use position::TransactionKey;
use sections::FlushCut;
use vstd::prelude::*;

verus! {

// Writer and reader need not share a clock. The wire identifies the
// transaction by version and retains the complete physical seal.
fn roundtrip(
    base: Lsn, continues: bool, applied: Lsn, writer: TransactionKey,
    signed: &BatchSeal, reader: TransactionKey, frame: Version,
)
    requires writer.tx_id.0 >= 0, reader.tx_id.0 == writer.tx_id.0,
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
    let Some(cut) = section else { return; };
    let at = Lsn(replay_order::following(applied.0).unwrap());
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
    place: FrameSegment, at: Lsn, latest: Option<TransactionKey>, through: Version, prior: bool,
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
    segment: FrameSegment, at: Lsn, local: TransactionKey, through: Version,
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
    signed: &BatchSeal, key: TransactionKey, base: Lsn, at: Lsn,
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
