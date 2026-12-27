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
#[verifier::spinoff_prover]
pub(crate) fn entry_round_trip<F: Fn(&[u8], usize) -> Option<Vec<u8>>>(
    masking: bool,
    epoch: u64,
    witnesses: &[Witness],
    raw: &[u8],
    candidate: Option<&[u8]>,
    inflate: F,
    Ghost(expand): Ghost<entry::Inflate>,
) -> (out: Vec<u8>)
    requires
        raw@.len() <= MAX_DECODED_RECORD_BYTES,
        witnesses@.len() <= u32::MAX,
        17 + 24 * witnesses@.len() + raw@.len() <= isize::MAX,
        entry::can_store::<Witness>(witnesses@.len() as int),
        forall |i: int| 0 <= i < witnesses@.len() ==> (#[trigger] witnesses@[i]).1 <= witnesses@[i].2,
        forall |bytes: &[u8], n: usize| #[trigger] inflate.requires((bytes, n)),
        forall |bytes: &[u8], n: usize, v: Option<Vec<u8>>|
            #[trigger] inflate.ensures((bytes, n), v) ==> v == expand(bytes@, n),
        candidate matches Some(body) ==> (body@.len() + 4 < raw@.len() ==>
            (expand(body@, raw@.len() as usize) matches Some(decoded) && decoded@ == raw@)),
    ensures out@ == raw@,
{
    let wire = |w: &Witness| -> (v: Witness) ensures v == *w { *w };
    let encoded = #[verus_spec(with Ghost(|w: Witness| w))]
        entry::encode(masking, epoch, witnesses, wire, raw, candidate);
    assert(encoded is Some);
    let Some(bytes) = encoded else { return Vec::new() };
    let ghost start = (17 + 24 * witnesses@.len()) as int;
    let ghost body = bytes@.skip(start);
    let ghost n = witnesses@.len();
    assert(RAW@ =~= seq![82u8, 84u8, 69u8, 5u8]);
    assert(PACKED@ =~= seq![82u8, 84u8, 90u8, 5u8]);
    let ghost packed = candidate matches Some(offered) && offered@.len() + 4 < raw@.len();
    assert(bytes@.take(4) == if packed { PACKED@ } else { RAW@ });
    assert(bytes@.len() == start + if packed { 4 + (candidate->Some_0)@.len() } else { raw@.len() });
    assert(bytes@.len() <= start + raw@.len());
    assert(entry::count(bytes@) == n);
    assert(bytes@[4] == if masking { 1u8 } else { 0u8 });
    assert(big_endian::value(bytes@.subrange(5, 13)) == epoch);
    let ghost restore = |w: Witness| if w.1 <= w.2 { Some(w) } else { None };
    let project = |w: Witness| -> (v: Option<Witness>)
        ensures v == (if w.1 <= w.2 { Some(w) } else { None })
    { if w.1 <= w.2 { Some(w) } else { None } };
    assert forall |i: int| 0 <= i < n implies #[trigger] restore(entry::row(bytes@, i)) is Some by {
        assert(entry::row(bytes@, i) == witnesses@[i]);
    }
    proof {
        if entry::smaller(raw@, candidate) {
            assert(body.take(4) =~= big_endian::bytes32(raw@.len() as u32));
            assert(body.skip(4) =~= (candidate->Some_0)@);
            big_endian::value_bytes32(raw@.len() as u32);
            big_endian::bytes_value32(body);
            big_endian::value_bytes32(big_endian::value32(body));
            assert(big_endian::value32(body) == raw@.len());
        }
    }
    let decoded = #[verus_spec(with Ghost(restore), Ghost(expand))]
        entry::decode(bytes.as_slice(), project, inflate);
    assert(entry::readable(bytes@, restore));
    assert(entry::record(bytes@, expand) == Some(raw@));
    assert(decoded is Ok);
    let Ok((marked, seen, restored, recovered)) = decoded else { return Vec::new() };
    assert(marked == masking);
    assert(seen == epoch);
    assert(restored@ =~= witnesses@);
    assert(recovered@ == raw@);
    recovered
}

}

use crate::charge;

verus! {

/// Writer admission and recovery agree on the charge for every
/// representable retained length, regardless of the opened payload.
fn charged_roundtrip(stored: usize, body: &[u8])
    requires body@.len() + 16 <= isize::MAX,
{
    let admitted = charge::retained_charge(stored);
    let Some(prefix) = charge::prefix(stored) else {
        assert(stored > u32::MAX);
        return;
    };
    assert(charge::OPENED@ =~= seq![82u8, 84u8, 68u8, 66u8, 45u8, 79u8, 80u8, 69u8, 78u8, 69u8, 68u8, 3u8]);
    let mut record = Vec::new();
    record.extend_from_slice(&prefix);
    record.extend_from_slice(body);
    proof {
        assert(record@.take(12) =~= charge::OPENED@);
        assert(record@.subrange(12, 16) =~= big_endian::bytes32(stored as u32));
        big_endian::value_bytes32(stored as u32);
        assert(record@.skip(16) =~= body@);
    }
    let (retained, remaining) = charge::opened(record.as_slice()).unwrap();
    assert(retained == admitted);
    assert(remaining@ == body@);
    assert(retained > 0);
}

/// Distinct length words for zero and one are accounting-equivalent.
/// Changing only the declared length beyond one changes the answer.
fn charged_lengths(a: u32, b: u32) {
    let first = charge::prefix(a as usize).unwrap();
    let second = charge::prefix(b as usize).unwrap();
    proof {
        assert(first@.take(12) =~= charge::OPENED@);
        assert(second@.take(12) =~= charge::OPENED@);
        assert(first@.subrange(12, 16) =~= big_endian::bytes32(a));
        assert(second@.subrange(12, 16) =~= big_endian::bytes32(b));
        big_endian::value_bytes32(a);
        big_endian::value_bytes32(b);
    }
    let (x, _) = charge::opened(&first).unwrap();
    let (y, _) = charge::opened(&second).unwrap();
    assert((first@ == second@) == (a == b));
    assert((x == y) == (a == b || (a <= 1 && b <= 1)));
}

}

verus! {

proof fn split_exact(rest: Seq<u8>, opening: Seq<u8>, payload: Seq<u8>)
    requires
        opening.len() <= u32::MAX,
        rest == big_endian::bytes32(opening.len() as u32) + opening + payload,
    ensures
        charge::well_framed(rest),
        forall|a: Seq<u8>, b: Seq<u8>| #[trigger] charge::parts(rest, a, b) ==>
            a == opening && b == payload,
{
    assert(rest.take(4) =~= big_endian::bytes32(opening.len() as u32));
    big_endian::bytes_value32(rest);
    big_endian::value_bytes32(opening.len() as u32);
    big_endian::value_bytes32(big_endian::value32(rest));
    assert(big_endian::value32(rest) == opening.len());
    assert forall|a: Seq<u8>, b: Seq<u8>| #[trigger] charge::parts(rest, a, b)
        implies a == opening && b == payload by {
        assert(a =~= rest.subrange(4, 4 + opening.len() as int));
        assert(opening =~= rest.subrange(4, 4 + opening.len() as int));
        assert(b =~= rest.skip(4 + opening.len() as int));
        assert(payload =~= rest.skip(4 + opening.len() as int));
    }
}

/// Place one opening on both sides of decryption. The retained length
/// determines the charge even if the opened payload has a different size.
#[verifier::spinoff_prover]
fn envelope_pair(opening: &[u8], sealed: &[u8], plain: &[u8], budget: usize)
    requires
        opening@.len() + 20 <= budget,
        opening@.len() + 16 + sealed@.len() <= u32::MAX,
        opening@.len() + 16 + sealed@.len() <= isize::MAX,
        opening@.len() + 20 + plain@.len() <= isize::MAX,
{
    let (record, delivery) = charge::pair(opening, sealed, plain, budget).unwrap();
    assert(charge::RECORD@ =~= seq![82u8, 84u8, 68u8, 66u8, 45u8, 82u8, 69u8, 67u8, 79u8, 82u8, 68u8, 3u8]);
    assert(charge::RECORD@[5] != charge::OPENED@[5]);
    assert(record@.len() == 16 + opening@.len() + sealed@.len());
    proof {
        assert(record@.take(12) =~= charge::RECORD@);
        assert(record@.skip(12) =~= big_endian::bytes32(opening@.len() as u32) + opening@ + sealed@);
        split_exact(record@.skip(12), opening@, sealed@);
    }
    let (a, cipher) = charge::stored(record.as_slice()).unwrap();
    assert(a@ == opening@ && cipher@ == sealed@);
    let misplaced = charge::accepted(record.as_slice());
    assert(misplaced is None);
    let admitted = charge::retained_charge(record.len());
    proof {
        let rest = record@.skip(12);
        assert(a@ =~= rest.subrange(4, 4 + big_endian::value32(rest) as int));
    }
    let replay = charge::reopen(record.as_slice(), a, plain, budget).unwrap();
    assert(replay@ =~= delivery@);
    assert(replay@.len() == 20 + opening@.len() + plain@.len());
    proof {
        assert(replay@.take(12) =~= charge::OPENED@);
        assert(replay@.subrange(12, 16) =~= big_endian::bytes32(record@.len() as u32));
        big_endian::value_bytes32(record@.len() as u32);
        assert(replay@.skip(16) =~= big_endian::bytes32(opening@.len() as u32) + opening@ + plain@);
        split_exact(replay@.skip(16), opening@, plain@);
    }
    let (held, b, body) = charge::accepted(replay.as_slice()).unwrap();
    assert(held == admitted && held == record@.len());
    assert(b@ == opening@ && body@ == plain@);
    let confused = charge::stored(replay.as_slice());
    assert(confused is None);
}

}

verus! {

/// A record that a seat may send opens as the frame it was sealed from. The writer gives out the stored copy only when
/// `decodes_to` answers (`StoredFrame::encode_pair`), and a reader splits it and decodes the opening the same way
/// (`StoredFrame::decode`), so the two agree whatever the header codec does with other bytes.
fn a_sealed_record_opens_as_its_frame<T, D: Fn(&[u8]) -> Option<T> + Copy, S: Fn(&T, &T) -> bool>(
    frame: &T, opening: &[u8], sealed: &[u8], plain: &[u8], limit: usize, decode: D, same: S,
    Ghost(model): Ghost<spec_fn(Seq<u8>) -> Option<T>>,
)
    requires
        forall |bytes: &[u8]| #[trigger] decode.requires((bytes,)),
        forall |bytes: &[u8], read: Option<T>| #[trigger] decode.ensures((bytes,), read) ==> read == model(bytes@),
        forall |a: &T, b: &T| #[trigger] same.requires((a, b)),
        forall |a: &T, b: &T, equal: bool| #[trigger] same.ensures((a, b), equal) ==> (equal ==> *a == *b),
{
    let reads_back = #[verus_spec(with Ghost(model))]
        crate::canonical::decodes_to(frame, opening, decode, same);
    if !reads_back { return; }
    let Some((stored, _)) = charge::pair(opening, sealed, plain, limit) else { return };
    proof {
        assert(stored@.take(12) =~= charge::RECORD@);
        assert(stored@.skip(12) =~= big_endian::bytes32(opening@.len() as u32) + opening@ + sealed@);
        split_exact(stored@.skip(12), opening@, sealed@);
    }
    let read = charge::stored(stored.as_slice());
    assert(read matches Some((h, ciphertext)) && h@ == opening@ && ciphertext@ == sealed@);
    let Some((h, _)) = read else { return };
    let opened = decode(h);
    assert(opened == Some(*frame));
}

/// Execute both representations followed by ordinary plaintext replay.
/// The projection from typed opening bytes and provider delivery remain outside this check.
fn framed_replay<T, F: Fn(Witness) -> Option<T>, G: Fn(&[u8], usize) -> Option<Vec<u8>>>(
    header: &[u8], sealed: &[u8], plain: &[u8], limit: usize, restore: F, inflate: G,
    Ghost(project): Ghost<entry::Restore<T>>, Ghost(expand): Ghost<entry::Inflate>,
) -> (out: Option<(bool, u64, Vec<T>, Vec<u8>, u64)>)
    requires
        forall |w: Witness| #[trigger] restore.requires((w,)),
        forall |w: Witness, v: Option<T>| #[trigger] restore.ensures((w,), v) ==> v == project(w),
        forall |bytes: &[u8], n: usize| #[trigger] inflate.requires((bytes, n)),
        forall |bytes: &[u8], n: usize, v: Option<Vec<u8>>|
            #[trigger] inflate.ensures((bytes, n), v) ==> v == expand(bytes@, n),
    ensures
        (out is Some) == (
            20 + header@.len() <= limit &&
            16 + header@.len() + sealed@.len() <= u32::MAX &&
            16 + header@.len() + sealed@.len() <= isize::MAX &&
            20 + header@.len() + plain@.len() <= isize::MAX &&
            entry::readable(plain@, project) && entry::record(plain@, expand) is Some
        ),
        out matches Some((masking, epoch, items, record, charge)) ==> {
            &&& charge == 16 + header@.len() + sealed@.len()
            &&& plain@[4] == entry::mask_byte(masking)
            &&& epoch == big_endian::value(plain@.subrange(5, 13))
            &&& items@.len() == entry::count(plain@)
            &&& forall |i: int| 0 <= i < items@.len() ==> project(entry::row(plain@, i)) == Some(#[trigger] items@[i])
            &&& entry::record(plain@, expand) == Some(record@)
        },
{
    hide(entry::record);
    hide(entry::readable);
    hide(entry::row);
    let (stored, opened) = charge::pair(header, sealed, plain, limit)?;
    proof {
        assert(stored@.len() == 16 + header@.len() + sealed@.len());
        assert(stored@.take(12) =~= charge::RECORD@);
        assert(stored@.skip(12) =~= big_endian::bytes32(header@.len() as u32) + header@ + sealed@);
        split_exact(stored@.skip(12), header@, sealed@);
        assert(opened@.len() == 20 + header@.len() + plain@.len());
        assert(opened@.take(12) =~= charge::OPENED@);
        assert(opened@.subrange(12, 16) =~= big_endian::bytes32(stored@.len() as u32));
        big_endian::value_bytes32(stored@.len() as u32);
        assert(opened@.skip(16) =~= big_endian::bytes32(header@.len() as u32) + header@ + plain@);
        split_exact(opened@.skip(16), header@, plain@);
    }
    let from_keeper = charge::stored(stored.as_slice());
    assert(from_keeper matches Some((h, ciphertext)) && h@ == header@ && ciphertext@ == sealed@);
    let price = charge::retained_charge(stored.len());
    proof {
        let rest = stored@.skip(12);
        assert(header@ =~= rest.subrange(4, 4 + big_endian::value32(rest) as int));
    }
    let readback = charge::reopen(stored.as_slice(), header, plain, limit)?;
    assert(readback@ =~= opened@);
    let Some((charge, h, bytes)) = charge::accepted(readback.as_slice()) else { return None };
    assert(h@ == header@ && bytes@ == plain@ && charge == price);
    let replayed = #[verus_spec(with Ghost(project), Ghost(expand))]
        entry::decode(bytes, restore, inflate);
    let Ok((masking, epoch, items, record)) = replayed else { return None };
    Some((masking, epoch, items, record, charge))
}

}

use crate::birth::{self, Image, Refusal};
use crate::imported::{self, Imported};

verus! {

/// Every admitted import is distinguished by presenting its own image.
/// A different cut, source or child cannot give the same acceptance result.
/// Identifiers and digests here are supplied byte strings.
fn imported_identity(
    origin: Option<&Imported>, digest: [u8; 32], child: [u8; 16], lost: [u8; 16],
    source: [u8; 16], version: u64, time: i64, filtered: bool,
) {
    let checked = imported::checked(digest, child, lost, source, version, time, filtered);
    assert((checked is Ok) == (
        digest@ != [0u8; 32usize]@ && !filtered &&
        source@ == lost@ && version > 0 && child@ != lost@
    ));
    let Ok(cut) = checked else { return };
    let (root, owner, previous, frontier, through) = cut.fields();
    assert(root@ == digest@ && owner@ == child@ && previous@ == lost@ && previous@ == source@);
    assert(frontier == version && through == time);

    let image = Image { at: 0, digest: Some(digest), child, lost: Some(lost), version, time };
    let read = || -> (v: Option<Image>) ensures v == Some(image) { Some(image) };
    let ok = #[verus_spec(with Ghost(Some(image)))] birth::check(1, Some(&cut), read);
    assert(ok is Ok);
    let tested = #[verus_spec(with Ghost(Some(image)))] birth::check(1, origin, read);
    assert((tested is Ok) == (origin matches Some(other) &&
        other.identity() == (digest@, child@, lost@, version, time)));
    assert(tested is Err ==> tested == Err::<(),_>(Refusal::Mismatch));
}

/// A non-initial position can be checked even if the image is inaccessible.
fn no_import_read<F: Fn() -> Option<Image>>(position: u64, origin: Option<&Imported>, read: F)
    requires position != 1,
{
    let out = #[verus_spec(with Ghost(None))] birth::check(position, origin, read);
    assert(out is Ok);
}

}

verus! {

/// Placement alone picks a single physical position, Home ordinal and offset.
/// On that frame the version line maps directly above the source, including
/// the largest representable offset. A larger origin has no placement.
fn imported_position(
    digest: [u8; 32], child: [u8; 16], lost: [u8; 16], version: u64, time: i64,
    position: u64, home: bool, offset: i64, ordinal: u32,
) {
    let candidate = imported::checked(digest, child, lost, lost, version, time, false);
    let Ok(cut) = candidate else { return };
    let placed = cut.placed(position, home, offset, ordinal);
    assert((placed is Some) == (position == 1 && home && ordinal == 0 && 0 < version <= i64::MAX
        && offset as int == version as int));
    if version <= i64::MAX as u64 {
        let own = cut.placed(1, true, version as i64, 0);
        assert(own == Some(cut));
    }
    let Some(opened) = placed else { return };
    let mapped = crate::version_line::version(position, offset);
    assert(mapped matches Some(v) && v as int == version + 1);
    let read = || -> (v: Option<Image>)
        ensures v == Some(Image { at: 0, digest: Some(digest), child, lost: Some(lost), version, time }) {
        Some(Image { at: 0, digest: Some(digest), child, lost: Some(lost), version, time })
    };
    let accepted = #[verus_spec(with Ghost(Some(Image {
        at: 0, digest: Some(digest), child, lost: Some(lost), version, time,
    })))] birth::check(position, Some(&opened), read);
    assert(accepted is Ok);
}

}

verus! {

/// No assumptions on the codec's canonical bytes or whether the supplied
/// inclusion check accepts. Requiring both callbacks to see the same inputs
/// detects a misplaced index or a substituted byte sequence in either call.
fn writer_receipt(
    segment: u128, batch: u128, header: &[u8], index: u64, siblings: &[[u8; 32]],
    base: u64, allowed: u64, previous: u64, last: u64, birth: bool,
    decodes: bool, canonical: Vec<u8>, identity: u128, included: bool, offset: i64, k: usize,
) {
    let member = crate::placement::position(base, allowed, previous, last, index, birth);
    let same = canonical.as_slice() == header;
    if same { assert(canonical@ =~= header@); }
    let decode = move |bytes: &[u8], i: u64| -> (d: Option<(u128, Vec<u8>, Option<u64>)>)
        ensures d == if bytes@ == header@ && i == index && decodes {
            Some((identity, canonical, member))
        } else { None },
    {
        if bytes != header || i != index || !decodes { return None; }
        assert(bytes@ =~= header@);
        Some((identity, canonical, member))
    };
    let verify = |opened: u128, at: u64, i: u64, path: &[[u8; 32]]| -> (v: Result<(u128, u64), u8>)
        ensures v == if i == index && path@.len() == siblings@.len() && included &&
                (k < path@.len() ==> path@[k as int]@ == siblings@[k as int]@) {
            Ok((opened, at))
        } else { Err(3u8) },
    {
        if i != index || path.len() != siblings.len() || !included { return Err(3u8); }
        if k < path.len() {
            if path[k] != siblings[k] { return Err(3u8); }
            assert(path@[k as int]@ =~= siblings@[k as int]@);
        }
        Ok((opened, at))
    };
    let answer = crate::placement::open_receipt(segment, batch, header, index, siblings, 1u8, 2u8, decode, verify);
    let span = 0 < base && base - 1 <= previous && previous < last && last <= allowed
        && index < last - previous && (!birth || last == base);
    if segment != batch || siblings.len() > 64 {
        assert(answer == Err(1u8));
    } else if !decodes || !same {
        assert(answer == Err(2u8));
    } else if !span {
        assert(answer == Err(1u8));
    } else if !included {
        assert(answer == Err(3u8));
    } else {
        assert(canonical@ =~= header@);
        assert(answer is Ok);
        let (opened, at) = answer.unwrap();
        assert(opened == identity && previous + 1 + index == at as int && at <= last);
        let v = crate::version_line::version(at, offset);
        assert((v is Some) == (0 <= previous + 1 + index + offset <= u64::MAX));
        if let Some(version) = v {
            let selected = crate::version_line::position(version, offset);
            assert(selected == Some(at));
        }
    }
}

}

use crate::statement::{AdmittedDigest, AdmittedTerms, BirthStatement};

verus! {

/// Lean `RTDB.Cell.FixedAudience.{prepared_statement, step_sound}` over the two calls a fork meets: the preparation keeps
/// `child`, and Attach then judges the digest of the audience it is asked to bind. A published fork therefore admits the
/// audience it was prepared for, with its parent's statement for its parent's audience and a sent one for another.
pub fn fork_terms(
    parent: AdmittedTerms, sent: Option<BirthStatement>, stated: Option<AdmittedDigest>, bound: AdmittedDigest,
) {
    if let Some(child) = parent.fork(sent, stated) {
        if child.audience.admits(bound) {
            assert(bound.view() == child.audience.view());
            assert(bound.view() == parent.audience.view() ==> child.statement.view() == parent.statement.view());
            assert(bound.view() != parent.audience.view() ==> sent is Some && child.statement.view() == sent->0.view());
        }
    }
}

}
