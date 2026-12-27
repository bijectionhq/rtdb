//! A decision's record, from the bytes that the writer encodes to the bytes that a replay opens.
//!
//! `a_record_is_read_back` calls the production functions in the order of an append and then in the order of a replay:
//!
//! - `outcome.rs` `encode_tx`: `recorded::encode_record`.
//! - `entry.rs` `encode_tx_entry` and `encode_continuing`: the batch is one section beside the owner sections, `wire::encode`.
//!   An entry that ends a reservation has the reservation's edit after the batch.
//! - `PreparedPlain::new`: `record_frame::encode`, raw or compressed.
//! - `unframe_payload`, `HistoryEntry::try_decode`, `TransactionRecord::decode`: the same steps backwards.
//!
//! Contracts at the boundary, stated and not proved here:
//! - `pack` and `unpack`: the generated protobuf codec of `TxBatch` gives back the one record that the writer encoded here. It
//!   keeps a record field for field (`sections/rows.rs`) and refuses bytes that are no message, so nothing is asked for them.
//! - `compress` and `inflate`: zstd gives back what it compressed. `text` is UTF-8.
//! - The bytes under the seal are the bytes that were sealed. The reader checks them against the plaintext commitment, so
//!   this rests on the hash and not on the cipher.
//! - The tail is the generated message of the effects and the rest of the decision. That its decoder gives equal effects is
//!   the contract of `outcome::effect` and `effect_of`. The writer asks `check_carried` before the append, for what the type
//!   admits and the decoder refuses.
//! - The receipt field is opened by area `receipt_visibility` (`storage::logged`). `Entry` finds a section by its family, and
//!   no family twice, by area `entry`.
use crate::laws::entry_round_trip;
use crate::record_frame::{self as entry, MAX_DECODED_RECORD_BYTES, Witness};
use crate::schema::{Framed, SchemaId};
use crate::{recorded, submessage, wire};
use vstd::prelude::*;

verus! {

/// Every section comes back in its place with its family, schema and bytes.
fn sections_open<F: Fn(&[u8]) -> Option<String>>(frames: &[Framed], bytes: &[u8], text: F) -> (out: Vec<Framed>)
    requires
        submessage::utf8(text),
        bytes@ == submessage::rows(10, wire::bodies(frames@)),
        submessage::scan(10, bytes@, Seq::empty()) == Some((wire::bodies(frames@), Seq::<u8>::empty())),
        forall|i: int| 0 <= i < frames@.len() ==>
            wire::parse(#[trigger] wire::bodies(frames@)[i]) == Some(wire::fields(&frames@[i])),
    ensures
        out@.len() == frames@.len(),
        forall|i: int| 0 <= i < frames@.len() ==> (#[trigger] out@[i]).fields() == frames@[i].fields(),
{
    proof {
        let raw = wire::bodies(frames@);
        assert forall|i: int| 0 <= i < raw.len() implies #[trigger] wire::refusal(raw[i]) == None by {
            assert(wire::parse(raw[i]) == Some(wire::fields(&frames@[i])));
            vstd::utf8::encode_utf8_valid_utf8(frames@[i].fields().0);
        }
    }
    let decoded = wire::decode(bytes, text).ok().unwrap();
    proof {
        assert(wire::bodies(decoded@).len() == wire::bodies(frames@).len());
        assert forall|i: int| 0 <= i < frames@.len() implies
            (#[trigger] decoded@[i]).fields() == frames@[i].fields() by {
            let a = frames@[i];
            let b = decoded@[i];
            assert(wire::parse(wire::bodies(frames@)[i]) == Some(wire::fields(&a)));
            assert(wire::parse(wire::bodies(decoded@)[i]) == Some(wire::fields(&b)));
            assert(wire::fields(&a) == wire::fields(&b));
            vstd::utf8::encode_utf8_decode_utf8(a.fields().0);
            vstd::utf8::encode_utf8_decode_utf8(b.fields().0);
            assert(a.fields().1 =~= b.fields().1);
        }
    }
    decoded
}

/// The fingerprint, the receipt and the tail that a replay opens are the ones that the writer encoded, whatever sections
/// stand before and after the batch, whatever witnesses stand beside the entry and whether or not the entry was compressed.
#[verifier::spinoff_prover]
fn a_record_is_read_back<
    P: Fn(&[u8]) -> Vec<u8>, U: Fn(&[u8]) -> Option<Vec<u8>>, T: Fn(&[u8]) -> Option<String>,
    C: Fn(&[u8]) -> Option<Vec<u8>>, I: Fn(&[u8], usize) -> Option<Vec<u8>>,
>(
    fp: [u8; 32], receipt: &[u8], tail: &[u8],
    owners: Vec<Framed>, after: Vec<Framed>, family: String, schema: SchemaId, pack: P, unpack: U, text: T,
    masking: bool, epoch: u64, witnesses: &[Witness], compress: C, inflate: I, Ghost(expand): Ghost<entry::Inflate>,
)
    requires
        submessage::utf8(text),
        forall|bytes: &[u8]| #[trigger] pack.requires((bytes,)),
        forall|bytes: &[u8]| #[trigger] unpack.requires((bytes,)),
        forall|bytes: &[u8], packed: Vec<u8>, read: &[u8], out: Option<Vec<u8>>|
            #[trigger] pack.ensures((bytes,), packed) && #[trigger] unpack.ensures((read,), out) && read@ == packed@
                && bytes@ == recorded::record(fp, receipt@, tail@) ==> (out matches Some(kept) && kept@ == bytes@),
        forall|bytes: &[u8]| #[trigger] compress.requires((bytes,)),
        forall|bytes: &[u8], out: Option<Vec<u8>>| #[trigger] compress.ensures((bytes,), out) ==>
            (out matches Some(body) ==> (expand(body@, bytes@.len() as usize) matches Some(opened) && opened@ == bytes@)),
        forall|bytes: &[u8], n: usize| #[trigger] inflate.requires((bytes, n)),
        forall|bytes: &[u8], n: usize, v: Option<Vec<u8>>|
            #[trigger] inflate.ensures((bytes, n), v) ==> v == expand(bytes@, n),
        witnesses@.len() <= u32::MAX,
        17 + 24 * witnesses@.len() + MAX_DECODED_RECORD_BYTES <= isize::MAX,
        entry::can_store::<Witness>(witnesses@.len() as int),
        forall|i: int| 0 <= i < witnesses@.len() ==> (#[trigger] witnesses@[i]).1 <= witnesses@[i].2,
        owners@.len() + after@.len() < usize::MAX,
{
    let first = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires v@ == recorded::lead(fp, receipt@.len() as u64), v@.len() + receipt@.len() <= isize::MAX,
        ensures out matches Some(bytes) && bytes@ == v@ + receipt@,
    {
        let mut bytes = v;
        bytes.extend_from_slice(receipt);
        assert(bytes@ =~= v@ + receipt@);
        Some(bytes)
    };
    let next = |v: Vec<u8>| -> (out: Option<Vec<u8>>)
        requires
            v@ == recorded::lead(fp, receipt@.len() as u64) + receipt@,
            v@.len() + tail@.len() <= isize::MAX,
        ensures out matches Some(bytes) && bytes@ == v@ + tail@,
    {
        let mut bytes = v;
        bytes.extend_from_slice(tail);
        assert(bytes@ =~= v@ + tail@);
        Some(bytes)
    };
    let receipt_len = receipt.len();
    let tail_len = tail.len();
    proof {
        if recorded::charge(receipt@.len() as u64, tail@.len() as u64) <= isize::MAX {
            assert(crate::varint::bytes(32u64).len() == 1) by (compute_only);
            let p1 = recorded::lead(fp, receipt@.len() as u64);
            assert(p1.len() == 35 + crate::varint::bytes(receipt@.len() as u64).len());
            assert(receipt@.len() == receipt_len && tail@.len() == tail_len);
            assert((receipt@.len() as u64) as int == receipt@.len() && (tail@.len() as u64) as int == tail@.len());
            assert forall|v: Vec<u8>| v@ == p1 implies #[trigger] call_requires(first, (v,)) by {
                assert(v@.len() + receipt@.len() <= isize::MAX);
            }
            assert forall|v: Vec<u8>, o: Option<Vec<u8>>| v@ == p1 && #[trigger] call_ensures(first, (v,), o) implies
                o matches Some(out) && out@ == p1 + receipt@ by {}
            let p2 = p1 + receipt@;
            assert forall|v: Vec<u8>| v@ == p2 implies #[trigger] call_requires(next, (v,)) by {
                assert(v@.len() + tail@.len() <= isize::MAX);
            }
            assert forall|v: Vec<u8>, o: Option<Vec<u8>>| v@ == p2 && #[trigger] call_ensures(next, (v,), o) implies
                o matches Some(out) && out@ == p2 + tail@ by {}
            assert(submessage::writer(first, p1, Some(receipt@)));
            assert(submessage::writer(next, p2, Some(tail@)));
        }
    }
    assert(recorded::charge(receipt@.len() as u64, tail@.len() as u64) <= isize::MAX ==>
        recorded::writes_record(fp, receipt.len(), first, next, Some(receipt@), Some(tail@)));
    let encoded = recorded::encode_record(&fp, receipt.len(), tail.len(), first, next);
    // The writer refuses a record that no vector holds, before its append.
    let Some(body) = encoded else { return };
    let ghost record = body@;
    assert(record == recorded::record(fp, receipt@, tail@));
    proof { recorded::recover_record(fp, receipt@, tail@); }

    let batch = pack(body.as_slice());
    let ghost packed = batch@;
    let at = owners.len();
    let mut sections = owners;
    let own = Framed::from_parts(family, schema, batch);
    let ghost placed = own;
    sections.push(own);
    let mut after = after;
    sections.append(&mut after);
    let raw = wire::encode(sections.as_slice());
    // `PreparedPlain::new` refuses a longer entry.
    if raw.len() > MAX_DECODED_RECORD_BYTES { return; }
    let compressed = compress(raw.as_slice());
    let candidate = match &compressed { Some(bytes) => Some(bytes.as_slice()), None => None };
    let recovered = entry_round_trip(masking, epoch, witnesses, raw.as_slice(), candidate, inflate, Ghost(expand));

    let opened = sections_open(sections.as_slice(), recovered.as_slice(), text);
    let section = &opened[at];
    assert(sections@[at as int] == placed);
    assert(section.fields() == placed.fields());
    let Ok(held) = section.open_as(sections[at].family(), sections[at].schema()) else { assert(false); return };
    assert(held@ == packed);
    let kept = unpack(held);
    assert(kept is Some);
    let Some(bytes) = kept else { return };
    assert(bytes@ == record);
    let Some((Some(read), Some(answer), last)) = recorded::split_record(bytes.as_slice()) else { assert(false); return };
    assert(read@ == fp@);
    assert(answer@ == receipt@);
    assert(last@ == tail@);
}

}
