//! A frame header and its signed bytes.
//!
//! [`super::layout`] owns the bytes. Here stands what each kind of header puts on them: a genesis its birth, a continuing
//! frame its time and its one commitment, an idle Beacon its signed rounds in the form of [`super::idle`], and an extension
//! exactly the bytes that were read. A local header has the image of [`super::local`]. The Verus area is `header_image`.

#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use {rtdb_domain::lapse::ClockBounds, logkeeper_contract::{SegmentHeader, SegmentId}};
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::{error::Result, framing::Framing, timestamp::Timestamp};

use super::{
    commitment::Commitment,
    coordinates::FrameCoordinates,
    header::{ContinuingHeader, ContinuingTime, FrameHeader, HeaderCommitment, IdleEvidence},
    idle,
    layout::{Body, Read, Sheet, read, read_front},
    local::{self, LocalRead},
};
use rtdb_history::lineage::Birth;

#[cfg(all(verus_keep_ghost, header_image_model))]
use super::{commitment::named, header::restored, layout::{one_sheet, unwritten}, local::{no_local, unwritten_local}};
#[cfg(all(verus_keep_ghost, header_image_model))]
use rtdb_history::lineage::birth_image::{BirthFields, BirthRecord, said};
#[cfg(all(verus_keep_ghost, header_image_model))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, header_image_model))]
verus! {

/// A created database has a name, and its writers count from one.
pub open spec fn founded(birth: BirthFields) -> bool {
    birth matches BirthFields::Created { database, writer_epoch, .. } ==>
        writer_epoch != 0 && database != Seq::new(16, |_i: int| 0u8)
}

/// `bytes` are the image of a birth that a genesis may carry.
pub open spec fn born(birth: Birth, bytes: Seq<u8>) -> bool {
    exists|record: BirthRecord| #[trigger] said(birth, record.fields()) && founded(record.fields()) && bytes == record.image()
}

/// No birth that a genesis may carry has these bytes.
pub open spec fn unborn(bytes: Seq<u8>) -> bool {
    forall|record: BirthRecord| record.fields().admitted() && founded(record.fields()) ==> #[trigger] record.image() != bytes
}

pub open spec fn instant(time: ContinuingTime) -> Option<i64> {
    match time {
        ContinuingTime::Untimed => None,
        ContinuingTime::Committed(time) => Some(time.0),
        ContinuingTime::Idle(bound) => Some(bound.0),
    }
}

/// What a continuing frame puts behind its coordinates. The rounds of an idle Beacon are bytes here.
pub open spec fn follows(next: ContinuingHeader, body: Body<'_>) -> bool {
    match body {
        Body::Genesis(_) => false,
        Body::Idle(_) => next.time is Idle && restored(next.commitment) is None && named(next.commitment) is None,
        _ => {
            &&& !(next.time is Idle) && next.idle_rounds@.len() == 0
            &&& match body {
                Body::Plain => next.commitment is None,
                Body::Restore(digest) => restored(next.commitment) == Some(digest@),
                Body::Decision(digest) => named(next.commitment) == Some(digest@),
                _ => false,
            }
        },
    }
}

/// The sheet says all that a readable header says, apart from the rounds of an idle Beacon.
pub open spec fn says(header: FrameHeader, sheet: Sheet<'_>) -> bool {
    &&& header.stands() matches Some(line) && line.one_line() && line.offset == sheet.offset
    &&& header.digest_said() == sheet.digest@
    &&& instant(header.time()) == sheet.time
    &&& match header {
        FrameHeader::Genesis { segment, birth, .. } =>
            segment.0 == sheet.segment && (sheet.body matches Body::Genesis(bytes) && born(birth, bytes@)),
        FrameHeader::Continuing(next) => next.segment.0 == sheet.segment && follows(next, sheet.body),
        FrameHeader::Local(_) | FrameHeader::Extension { .. } => false,
    }
}

/// `bytes` are the image of `header`. An extension has the bytes that were read.
pub open spec fn written(header: FrameHeader, bytes: Seq<u8>) -> bool {
    if let FrameHeader::Local(next) = header {
        next.image() == bytes
    } else if header.readable() {
        exists|sheet: Sheet<'_>| #[trigger] says(header, sheet) && sheet.admitted() && sheet.image() == bytes
    } else {
        header.envelope() == Some(bytes)
    }
}

/// Where these bytes have the form of a header, they stand for a birth that no genesis may carry, or for the rounds of an
/// idle Beacon.
pub open spec fn refused(bytes: Seq<u8>) -> bool {
    &&& unwritten_local(bytes)
    &&& forall|sheet: Sheet<'_>| sheet.admitted() && #[trigger] sheet.image() == bytes ==> match sheet.body {
        Body::Genesis(birth) => unborn(birth@),
        Body::Idle(_) => true,
        _ => false,
    }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
    forall|fields: BirthFields| #[trigger] said(*birth, fields) ==> out == founded(fields),
))]
fn is_founded(birth: &Birth) -> bool {
    match *birth {
        Birth::Created { database, writer_epoch, .. } => {
            let unnamed = DatabaseId([0u8; 16]);
            let named = !database.same(unnamed);
            #[cfg(all(verus_keep_ghost, header_image_model))]
            proof! {
                assert(unnamed.0@ =~= Seq::new(16, |_i: int| 0u8));
                if database.0@ == unnamed.0@ { assert(database.0 =~= unnamed.0); }
            }
            named && writer_epoch.0 != 0
        }
        Birth::Forked(_) => true,
    }
}

#[cfg_attr(all(verus_keep_ghost, header_image_model), verus_verify)]
impl Commitment<IdleEvidence> {
    /// An exact clock still needs the headers of any earlier segments.
    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
        (out is None) == tail@.is_empty(),
        out matches Some(commitment) ==>
            (commitment matches Commitment::IdleTail(evidence) && evidence.floor == ClockBounds::EXACT && evidence.tail == tail),
    ))]
    pub fn idle_tail(tail: BTreeMap<SegmentId, SegmentHeader>) -> Option<Self> {
        Self::idle(ClockBounds::EXACT, tail)
    }

    /// The exact floor over no earlier segment is the only case that needs no evidence.
    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
        (out is None) == (floor == ClockBounds::EXACT && tail@.is_empty()),
        out matches Some(commitment) ==>
            (commitment matches Commitment::IdleTail(evidence) && evidence.floor == floor && evidence.tail == tail),
    ))]
    pub fn idle(floor: ClockBounds, tail: BTreeMap<SegmentId, SegmentHeader>) -> Option<Self> {
        if floor == ClockBounds::EXACT && tail.is_empty() {
            return None;
        }
        Some(Self::IdleTail(IdleEvidence { floor, tail }))
    }
}

#[cfg_attr(all(verus_keep_ghost, header_image_model), verus_verify)]
impl ContinuingHeader {
    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
        out matches Ok(bytes) ==> written(FrameHeader::Continuing(*self), bytes@),
        out is Err && !(self.time is Idle) ==> forall|sheet: Sheet<'_>| sheet.admitted()
            ==> !#[trigger] says(FrameHeader::Continuing(*self), sheet),
    ))]
    fn encode(&self) -> Result<Vec<u8>> {
        let (time, idle) = match self.time {
            ContinuingTime::Untimed => (None, false),
            ContinuingTime::Committed(time) => (Some(time.0), false),
            ContinuingTime::Idle(bound) => (Some(bound.0), true),
        };
        let fits = if idle {
            self.idle_only_commitment() && self.idle_floor().is_valid() && !self.idle_rounds.is_empty() && match time {
                Some(bound) => bound < i64::MAX - 1,
                None => false,
            }
        } else {
            self.idle_rounds.is_empty() && !matches!(self.commitment, Some(Commitment::IdleTail(_)))
        };
        if !fits { return Err(super::malformed()); }
        let line = match self.coordinates.require_aligned() {
            Ok(line) => line,
            Err(refusal) => return Err(refusal),
        };
        let mut rounds = Vec::new();
        if idle {
            match idle::encode(&mut rounds, self.segment, self.idle_floor(), self.idle_tail(), self.idle_rounds.as_slice()) {
                Ok(()) => {}
                Err(refusal) => return Err(refusal),
            }
        }
        let body = if idle {
            Body::Idle(rounds.as_slice())
        } else {
            match &self.commitment {
                Some(Commitment::Restore(digest)) => Body::Restore(*digest),
                Some(Commitment::Decision(digest)) => Body::Decision(*digest),
                Some(Commitment::IdleTail(_)) | None => Body::Plain,
            }
        };
        let sheet = Sheet { segment: self.segment.0, digest: self.digest, time, offset: line.offset, body };
        #[cfg(all(verus_keep_ghost, header_image_model))]
        proof! { assert(says(FrameHeader::Continuing(*self), sheet)); }
        match sheet.write() {
            Some(bytes) => Ok(bytes),
            None => Err(super::malformed()),
        }
    }

    /// The continuing header that a sheet says.
    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => requires sheet.admitted(), ensures
        out matches Ok(next) ==> says(FrameHeader::Continuing(next), sheet),
        out is Err ==> sheet.body is Genesis || sheet.body is Idle,
    ))]
    fn of(sheet: Sheet<'_>) -> Result<Self> {
        let segment = SegmentId(sheet.segment);
        let coordinates = FrameCoordinates::aligned(sheet.offset);
        let time = match sheet.time {
            Some(time) => ContinuingTime::Committed(Timestamp(time)),
            None => ContinuingTime::Untimed,
        };
        let commitment = match sheet.body {
            Body::Genesis(_) => return Err(super::malformed()),
            Body::Idle(bytes) => {
                let Some(bound) = sheet.time else { return Err(super::malformed()); };
                return match idle::decode(bytes, segment) {
                    Ok((floor, idle_rounds, tail)) => Ok(Self {
                        segment, idle_rounds, time: ContinuingTime::Idle(Timestamp(bound)), coordinates,
                        digest: sheet.digest, commitment: HeaderCommitment::idle(floor, tail),
                    }),
                    Err(refusal) => Err(refusal),
                };
            }
            Body::Plain => None,
            Body::Restore(digest) => Some(Commitment::Restore(digest)),
            Body::Decision(digest) => Some(Commitment::Decision(digest)),
        };
        Ok(Self { segment, idle_rounds: Vec::new(), time, coordinates, digest: sheet.digest, commitment })
    }
}

#[cfg_attr(all(verus_keep_ghost, header_image_model), verus_verify)]
impl FrameHeader {
    /// The version, the variant, the segment and the hiding digest come first. The tag says which of the time and the offset
    /// follow, and the birth, the commitment or the idle rounds come last.
    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
        out matches Ok(bytes) ==> written(*self, bytes@),
        out is Err && self.readable() && !(self.time() is Idle)
            ==> forall|sheet: Sheet<'_>| sheet.admitted() ==> !#[trigger] says(*self, sheet),
    ))]
    pub fn encode(&self) -> Result<Vec<u8>> {
        match self {
            Self::Continuing(next) => next.encode(),
            Self::Local(next) => Ok(next.encode()),
            Self::Genesis { segment, birth, coordinates, digest } => {
                let line = match coordinates.require_aligned() {
                    Ok(line) => line,
                    Err(refusal) => return Err(refusal),
                };
                if !is_founded(birth) { return Err(super::malformed()); }
                let bytes = birth.canonical_bytes();
                let sheet = Sheet {
                    segment: segment.0, digest: *digest, time: None, offset: line.offset, body: Body::Genesis(bytes.as_slice()),
                };
                #[cfg(all(verus_keep_ghost, header_image_model))]
                proof! {
                    assert(born(*birth, bytes@));
                    assert(says(*self, sheet));
                }
                match sheet.write() {
                    Some(bytes) => Ok(bytes),
                    None => Err(super::malformed()),
                }
            }
            Self::Extension { tag, digest, .. } => {
                let Some(bytes) = self.extension_bytes() else { return Err(super::malformed()); };
                let Some((front, _)) = read_front(bytes) else { return Err(super::malformed()); };
                if front.variant == *tag && front.digest == *digest {
                    Ok(Framing::new(bytes).into_bytes())
                } else {
                    Err(super::malformed())
                }
            }
        }
    }

    /// The header whose image is exactly `encoded`.
    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
        out matches Ok(header) ==> written(header, encoded@) && (!header.readable() ==> unwritten(encoded@) && no_local(encoded@)),
        out is Err ==> refused(encoded@),
    ))]
    pub fn decode(encoded: &[u8]) -> Result<Self> {
        match local::read(encoded) {
            LocalRead::Header(header) => return Ok(Self::Local(header)),
            LocalRead::Malformed => return Err(super::malformed()),
            LocalRead::Other => {}
        }
        let sheet = match read(encoded, super::CONTINUING_FRAME_HEADER_MAX_BYTES) {
            Some(Read::Sheet(sheet)) => sheet,
            Some(Read::Extension(front)) => {
                let bytes = Framing::new(encoded).into_bytes();
                return Ok(Self::extension(front.variant, SegmentId(front.segment), front.digest, bytes));
            }
            None => return Err(super::malformed()),
        };
        #[cfg(all(verus_keep_ghost, header_image_model))]
        proof! {
            assert forall|other: Sheet<'_>| other.admitted() && #[trigger] other.image() == encoded@ implies other.same(sheet) by {
                one_sheet(other, sheet);
            }
        }
        let Body::Genesis(bytes) = sheet.body else {
            return match ContinuingHeader::of(sheet) {
                Ok(next) => Ok(Self::Continuing(next)),
                Err(refusal) => Err(refusal),
            };
        };
        match Birth::from_canonical_bytes(bytes) {
            Ok(birth) => if is_founded(&birth) {
                let header = Self::Genesis {
                    segment: SegmentId(sheet.segment), birth, coordinates: FrameCoordinates::aligned(sheet.offset),
                    digest: sheet.digest,
                };
                #[cfg(all(verus_keep_ghost, header_image_model))]
                proof! {
                    assert(born(birth, bytes@));
                    assert(says(header, sheet));
                }
                Ok(header)
            } else {
                #[cfg(all(verus_keep_ghost, header_image_model))]
                proof! {
                    let held = choose|record: BirthRecord| #[trigger] said(birth, record.fields()) && bytes@ == record.image();
                    assert forall|record: BirthRecord| record.fields().admitted() && founded(record.fields())
                        implies #[trigger] record.image() != bytes@ by {
                        if record.image() == bytes@ { BirthRecord::injective(record, held); }
                    }
                }
                Err(super::malformed())
            },
            Err(_) => Err(super::malformed()),
        }
    }

    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
        out matches Ok(header) ==> header is Genesis && written(header, bytes@),
    ))]
    pub fn decode_genesis(bytes: &[u8]) -> Result<Self> {
        match Self::decode(bytes) {
            Ok(header) => if header.is_genesis() { Ok(header) } else { Err(super::malformed()) },
            Err(refusal) => Err(refusal),
        }
    }

    #[cfg_attr(all(verus_keep_ghost, header_image_model), verus_spec(out => ensures
        out matches Ok(header) ==> !(header is Genesis) && written(header, bytes@),
    ))]
    pub fn decode_continuing(bytes: &[u8]) -> Result<Self> {
        match Self::decode(bytes) {
            Ok(header) => if header.is_genesis() { Err(super::malformed()) } else { Ok(header) },
            Err(refusal) => Err(refusal),
        }
    }
}
