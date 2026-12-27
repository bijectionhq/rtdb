// What the writer's seal relies on: the bytes it signs are the bytes of one header, and a reader who has them has that header.

use crate::{
    SegmentId, birth::{Birth, LineagePolicy}, birth_image::{BirthRecord, imaged, said}, commitment::named,
    coord::{DatabaseId, WriterEpoch}, coordinates::FrameCoordinates, header::*, layout::*,
    local::{local_not_sheet, one_local}, opening::*, statement::*, wire::*,
};
use vstd::prelude::*;

verus! {

/// Two headers say the same. Of the rounds of two idle Beacons it says nothing.
pub open spec fn alike(one: FrameHeader, other: FrameHeader) -> bool {
    &&& one.readable() && other.readable()
    &&& one.stands()->0.offset == other.stands()->0.offset
    &&& one.digest_said() == other.digest_said()
    &&& one.time() == other.time()
    &&& match (one, other) {
        (FrameHeader::Genesis { segment: a, birth: x, .. }, FrameHeader::Genesis { segment: b, birth: y, .. }) =>
            a == b && exists|bytes: Seq<u8>| #[trigger] imaged(x, bytes) && imaged(y, bytes),
        (FrameHeader::Continuing(a), FrameHeader::Continuing(b)) => {
            &&& a.segment == b.segment
            &&& restored(a.commitment) == restored(b.commitment)
            &&& named(a.commitment) == named(b.commitment)
        },
        (FrameHeader::Local(a), FrameHeader::Local(b)) => a == b,
        _ => false,
    }
}

// LAW: one image is of one header. A genesis is never taken for a continuing frame, a bound of an idle Beacon never for a
// commit time, and a restore never for a decision.
proof fn no_two_headers_share_their_bytes(one: FrameHeader, other: FrameHeader, bytes: Seq<u8>)
    requires one.readable(), other.readable(), written(one, bytes), written(other, bytes),
    ensures alike(one, other),
{
    match (one, other) {
        (FrameHeader::Local(a), FrameHeader::Local(b)) => one_local(a, b),
        (FrameHeader::Local(a), _) => {
            let b = choose|sheet: Sheet<'_>| #[trigger] says(other, sheet) && sheet.admitted() && sheet.image() == bytes;
            local_not_sheet(a, b);
        },
        (_, FrameHeader::Local(b)) => {
            let a = choose|sheet: Sheet<'_>| #[trigger] says(one, sheet) && sheet.admitted() && sheet.image() == bytes;
            local_not_sheet(b, a);
        },
        _ => {
            let a = choose|sheet: Sheet<'_>| #[trigger] says(one, sheet) && sheet.admitted() && sheet.image() == bytes;
            let b = choose|sheet: Sheet<'_>| #[trigger] says(other, sheet) && sheet.admitted() && sheet.image() == bytes;
            one_sheet(a, b);
            if let (FrameHeader::Genesis { birth: x, .. }, FrameHeader::Genesis { birth: y, .. }, Body::Genesis(p), Body::Genesis(q))
                = (one, other, a.body, b.body) {
                assert(born(x, p@) && born(y, q@) && p@ == q@);
                assert(imaged(x, p@) && imaged(y, p@));
            }
        },
    }
}

// LAW: what was written is what is read. Only a genesis whose birth nobody may sign and the rounds of an idle Beacon can
// still be refused.
fn what_was_written_is_what_is_read(header: FrameHeader) {
    if header.requires_extension() { return; }
    let Ok(bytes) = header.encode() else { return; };
    let read = FrameHeader::decode(bytes.as_slice());
    proof {
        if read is Ok {
            assert(read->Ok_0.readable()) by {
                if !read->Ok_0.readable() {
                    if let FrameHeader::Local(next) = header {
                        assert(next.image() != bytes@);
                    } else {
                        let sheet = choose|sheet: Sheet<'_>| #[trigger] says(header, sheet) && sheet.admitted() && sheet.image() == bytes@;
                        assert(sheet.image() != bytes@);
                    }
                }
            }
            no_two_headers_share_their_bytes(header, read->Ok_0, bytes@);
        } else {
            if let FrameHeader::Local(next) = header {
                assert(!next.admitted());
            } else {
                let sheet = choose|sheet: Sheet<'_>| #[trigger] says(header, sheet) && sheet.admitted() && sheet.image() == bytes@;
                assert(sheet.body is Genesis || sheet.body is Idle);
            }
        }
        assert(header is Continuing && !(header.time() is Idle) ==> read is Ok);
        assert(header matches FrameHeader::Local(next) && next.admitted() ==> read is Ok);
        assert(read matches Ok(again) ==> alike(header, again));
    }
}

// LAW: the genesis of a created database is read, with its database and its first writer.
fn a_created_genesis_is_read(
    segment: SegmentId, coordinates: FrameCoordinates, digest: [u8; 32], database: DatabaseId, writer_epoch: WriterEpoch,
    lineage_policy: LineagePolicy, statement: [u8; 32], audience: AudienceDigest,
) {
    let Some(statement) = BirthStatement::new(statement) else { return; };
    let birth = Birth::Created { database, writer_epoch, lineage_policy, terms: BirthTerms { statement, audience } };
    let header = FrameHeader::Genesis { segment, birth, coordinates, digest };
    let Ok(bytes) = header.encode() else { return; };
    let read = FrameHeader::decode(bytes.as_slice());
    proof {
        let sheet = choose|sheet: Sheet<'_>| #[trigger] says(header, sheet) && sheet.admitted() && sheet.image() == bytes@;
        if let Body::Genesis(held) = sheet.body {
            let record = choose|record: BirthRecord| #[trigger] said(birth, record.fields()) && founded(record.fields())
                && held@ == record.image();
            assert(record.fields().admitted());
            assert(!unborn(held@));
        }
        assert(read is Ok);
        no_two_headers_share_their_bytes(header, read->Ok_0, bytes@);
        assert(alike(header, read->Ok_0));
    }
}

// LAW: a header that is left to an extension is no header of ours, and it goes on with exactly the bytes that were signed.
fn an_extension_keeps_its_bytes(encoded: &[u8]) {
    let Ok(header) = FrameHeader::decode(encoded) else { return; };
    if !header.requires_extension() { return; }
    proof {
        assert forall|other: FrameHeader| other.readable() implies !#[trigger] written(other, encoded@) by {
            if written(other, encoded@) {
                if let FrameHeader::Local(next) = other {
                    assert(next.image() != encoded@);
                } else {
                    let sheet = choose|sheet: Sheet<'_>| #[trigger] says(other, sheet) && sheet.admitted() && sheet.image() == encoded@;
                    assert(sheet.image() != encoded@);
                }
            }
        }
    }
    if let Ok(bytes) = header.encode() {
        assert(bytes@ == encoded@);
    }
}

// LAW: an opening gives its leaf and its header back, and no leaf passes for a part of the header.
fn an_opening_gives_back_its_leaf(opening: FrameOpening) {
    if opening.header.requires_extension() { return; }
    let Ok(bytes) = opening.encode() else { return; };
    let read = FrameOpening::decode(bytes.as_slice());
    proof {
        if read is Ok {
            let again = read->Ok_0;
            assert(again.record_leaf@ == opening.record_leaf@);
            let (one, other, header) = (opening.header, again.header, bytes@.skip(32));
            assert(other.readable()) by {
                if !other.readable() {
                    if let FrameHeader::Local(next) = one {
                        assert(next.image() != header);
                    } else {
                        let sheet = choose|sheet: Sheet<'_>| #[trigger] says(one, sheet) && sheet.admitted() && sheet.image() == header;
                        assert(sheet.image() != header);
                    }
                }
            }
            no_two_headers_share_their_bytes(one, other, header);
            assert(alike(one, other));
        }
    }
}

}
