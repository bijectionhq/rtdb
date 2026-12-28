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

use crate::schema::Framed;
use crate::{submessage, wire};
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

}
