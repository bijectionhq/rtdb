use crate::codec::supported_codec;
use vstd::prelude::*;

verus! {

pub fn window_includes_current_and_previous(current: u64) {
    let current_supported = supported_codec(current, current);
    assert(current_supported);
    if current > 0 {
        let previous_supported = supported_codec(current, current - 1);
        assert(previous_supported);
    }
}

pub fn future_codec_refuses(current: u64, observed: u64)
    requires current < observed,
{
    let supported = supported_codec(current, observed);
    assert(!supported);
}

}

use crate::record_frame::{self as entry, Witness, RAW, PACKED, MAX_DECODED_RECORD_BYTES};
use crate::big_endian;

verus! {

/// Every raw byte string is admissible, even if it equals a complete compressed frame.
/// Only the selected compressed candidate needs to be a correct representation.
fn entry_round_trip<F: Fn(&[u8], usize) -> Option<Vec<u8>>>(
    epoch: u64,
    witnesses: &[Witness],
    raw: &[u8],
    candidate: Option<&[u8]>,
    inflate: F,
    Ghost(expand): Ghost<entry::Inflate>,
)
    requires
        raw@.len() <= MAX_DECODED_RECORD_BYTES,
        witnesses@.len() <= u32::MAX,
        16 + 24 * witnesses@.len() + raw@.len() <= isize::MAX,
        entry::can_store::<Witness>(witnesses@.len() as int),
        forall |i: int| 0 <= i < witnesses@.len() ==> (#[trigger] witnesses@[i]).1 <= witnesses@[i].2,
        forall |bytes: &[u8], n: usize| #[trigger] inflate.requires((bytes, n)),
        forall |bytes: &[u8], n: usize, v: Option<Vec<u8>>|
            #[trigger] inflate.ensures((bytes, n), v) ==> v == expand(bytes@, n),
        candidate matches Some(body) ==> (body@.len() + 4 < raw@.len() ==>
            (expand(body@, raw@.len() as usize) matches Some(decoded) && decoded@ == raw@)),
{
    let wire = |w: &Witness| -> (v: Witness) ensures v == *w { *w };
    let encoded = #[verus_spec(with Ghost(|w: Witness| w))]
        entry::encode(epoch, witnesses, wire, raw, candidate);
    assert(encoded is Some);
    let Some(bytes) = encoded else { return };
    let ghost start = (16 + 24 * witnesses@.len()) as int;
    let ghost body = bytes@.skip(start);
    let ghost n = witnesses@.len();
    assert(RAW@ =~= seq![82u8, 84u8, 69u8, 4u8]);
    assert(PACKED@ =~= seq![82u8, 84u8, 90u8, 4u8]);
    let ghost packed = candidate matches Some(offered) && offered@.len() + 4 < raw@.len();
    assert(bytes@.take(4) == if packed { PACKED@ } else { RAW@ });
    assert(bytes@.len() == start + if packed { 4 + (candidate->Some_0)@.len() } else { raw@.len() });
    assert(bytes@.len() <= start + raw@.len());
    assert(entry::count(bytes@) == n);
    assert(big_endian::value(bytes@.subrange(4, 12)) == epoch);
    let ghost restore = |w: Witness| if w.1 <= w.2 { Some(w) } else { None };
    let project = |w: Witness| -> (v: Option<Witness>)
        ensures v == (if w.1 <= w.2 { Some(w) } else { None })
    { if w.1 <= w.2 { Some(w) } else { None } };
    assert forall |i: int| 0 <= i < n implies #[trigger] restore(entry::row(bytes@, i)) is Some by {
        assert(entry::row(bytes@, i) == witnesses@[i]);
    }
    proof {
        if entry::smaller(raw@, candidate) {
            assert(body.take(4) =~= entry::word(raw@.len() as u32));
            assert(body.skip(4) =~= (candidate->Some_0)@);
            entry::number_word(raw@.len() as u32);
            entry::word_number(body);
            entry::number_word(entry::number(body));
            assert(entry::number(body) == raw@.len());
        }
    }
    let decoded = #[verus_spec(with Ghost(restore), Ghost(expand))]
        entry::decode(bytes.as_slice(), project, inflate);
    assert(entry::readable(bytes@, restore));
    assert(entry::record(bytes@, expand) == Some(raw@));
    assert(decoded is Ok);
    let Ok((seen, restored, recovered)) = decoded else { return };
    assert(seen == epoch);
    assert(restored@ =~= witnesses@);
    assert(recovered@ == raw@);
}

}
