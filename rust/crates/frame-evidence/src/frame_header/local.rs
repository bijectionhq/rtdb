//! The header of a frame in the log of an embedded database.
//!
//! One process owns that log and writes every decision into it, also those that leave the version unchanged. So a log position
//! alone names no version there: the header states the version as a signed offset, what kind of decision the frame holds, and
//! how many decisions since that version left it unchanged. A reader who has the header, and not the body, then knows whether
//! the frame shows that a version was committed. The bytes are one front ([`super::layout`]) and two fixed words.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{ClusterId, SegmentId};
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_value::{codec::{CanonicalCodec, Committed}, framing::Framing};

use super::{
    coordinates::{FrameCoordinates, FrameStream},
    decision_kind::DecisionKind,
    layout::{HEADER_VERSION, read_front},
};

#[cfg(verus_keep_ghost)]
use super::layout::{CONTINUING, GENESIS, IDLE_CONTINUING, Sheet, front_binds, front_image, unwritten};
#[cfg(verus_keep_ghost)]
use rtdb_value::codec::Image;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The variant byte of a local header. No hosted frame has it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const LOCAL: u8 = 2;

/// The tag of a segment's first frame. The other tags are those of [`DecisionKind`].
const OPENING: u8 = 0;

/// The cell that every embedded database names, and no hosted one may. A segment genesis binds its cell, so evidence of either
/// kind is never taken for the other.
pub const LOCAL_CELL: &str = "rtdb-embedded";

pub fn is_local_cell(cell: &ClusterId) -> bool { cell.as_str() == LOCAL_CELL }

/// Where a local frame stands: at the start of its segment, or behind a decision.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LocalPlace {
    /// The first frame of a segment. It names the version that the segment begins from, and the ordinal that it goes on from.
    Opening,
    Decision(DecisionKind),
}

/// The public facts of a local frame. By construction a submit has ordinal 0, a register any, and every other decision a
/// later one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LocalHeader {
    segment: SegmentId,
    place: LocalPlace,
    offset: i64,
    ordinal: u32,
    digest: [u8; 32],
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whatever makes a version stands first at it: a submit always, a register where a hold takes a position. Whatever leaves the
/// version unchanged stands behind.
pub open spec fn placed(place: LocalPlace, ordinal: u32) -> bool {
    match place {
        LocalPlace::Opening => true,
        LocalPlace::Decision(DecisionKind::Submit) => ordinal == 0,
        LocalPlace::Decision(DecisionKind::Register) => true,
        LocalPlace::Decision(_) => ordinal > 0,
    }
}

pub open spec fn place_tag(place: LocalPlace) -> u8 {
    match place {
        LocalPlace::Opening => 0,
        LocalPlace::Decision(DecisionKind::Submit) => 1,
        LocalPlace::Decision(DecisionKind::Register) => 2,
        LocalPlace::Decision(DecisionKind::Answers) => 3,
        LocalPlace::Decision(DecisionKind::Collection) => 5,
        LocalPlace::Decision(DecisionKind::Witness) => 6,
        LocalPlace::Decision(DecisionKind::Publication) => 7,
    }
}

impl LocalHeader {
    pub closed spec fn on_segment(self) -> SegmentId { self.segment }
    pub closed spec fn at_place(self) -> LocalPlace { self.place }
    pub closed spec fn hides(self) -> [u8; 32] { self.digest }

    pub closed spec fn line(self) -> FrameCoordinates {
        FrameCoordinates { stream: FrameStream::Home, offset: self.offset, ordinal: self.ordinal }
    }

    pub open spec fn admitted(self) -> bool { placed(self.at_place(), self.line().ordinal) }

    /// The bytes that the writer's seal signs.
    pub closed spec fn image(self) -> Seq<u8> {
        front_image(LOCAL, self.segment.0, self.digest, place_tag(self.place), self.offset.ahead(self.ordinal.ahead(Seq::empty())))
    }
}

/// No local header has these bytes.
pub open spec fn no_local(bytes: Seq<u8>) -> bool {
    forall|header: LocalHeader| #[trigger] header.image() != bytes
}

/// No admitted local header has these bytes.
pub open spec fn unwritten_local(bytes: Seq<u8>) -> bool {
    forall|header: LocalHeader| header.admitted() ==> #[trigger] header.image() != bytes
}

/// One image is of one local header.
pub proof fn one_local(one: LocalHeader, other: LocalHeader)
    requires one.image() == other.image(),
    ensures one == other,
{
    let a = one.offset.ahead(one.ordinal.ahead(Seq::empty()));
    let b = other.offset.ahead(other.ordinal.ahead(Seq::empty()));
    front_binds(
        LOCAL, one.segment.0, one.digest, place_tag(one.place), a,
        LOCAL, other.segment.0, other.digest, place_tag(other.place), b,
    );
    one.offset.exact(&other.offset, one.ordinal.ahead(Seq::empty()), other.ordinal.ahead(Seq::empty()));
    one.ordinal.exact(&other.ordinal, Seq::empty(), Seq::empty());
    assert(one.digest =~= other.digest);
}

/// A local header and a hosted sheet never share their bytes.
pub proof fn local_not_sheet(header: LocalHeader, sheet: Sheet<'_>)
    ensures header.image() != sheet.image(),
{
    if header.image() == sheet.image() {
        front_binds(
            LOCAL, header.segment.0, header.digest, place_tag(header.place),
            header.offset.ahead(header.ordinal.ahead(Seq::empty())),
            sheet.body.variant(), sheet.segment, sheet.digest, sheet.tag(), sheet.inner(),
        );
        assert(sheet.body.variant() == GENESIS || sheet.body.variant() == CONTINUING || sheet.body.variant() == IDLE_CONTINUING);
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LocalPlace {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(self, ordinal)))]
    fn admits(self, ordinal: u32) -> bool {
        match self {
            Self::Opening => true,
            Self::Decision(kind) => kind.stands_at(ordinal),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == place_tag(self)))]
    fn tag(self) -> u8 {
        match self {
            Self::Opening => OPENING,
            Self::Decision(DecisionKind::Submit) => 1,
            Self::Decision(DecisionKind::Register) => 2,
            Self::Decision(DecisionKind::Answers) => 3,
            Self::Decision(DecisionKind::Collection) => 5,
            Self::Decision(DecisionKind::Witness) => 6,
            Self::Decision(DecisionKind::Publication) => 7,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(place) ==> place_tag(place) == tag,
        out is None ==> forall|place: LocalPlace| #[trigger] place_tag(place) != tag,
    ))]
    fn of_tag(tag: u8) -> Option<Self> {
        let kind = match tag {
            OPENING => return Some(Self::Opening),
            1 => DecisionKind::Submit,
            2 => DecisionKind::Register,
            3 => DecisionKind::Answers,
            5 => DecisionKind::Collection,
            6 => DecisionKind::Witness,
            7 => DecisionKind::Publication,
            _ => return None,
        };
        Some(Self::Decision(kind))
    }
}

/// `version − at`, which is negative once enough decisions left the version unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(offset) ==> at + offset == version,
    out is None ==> !(i64::MIN <= version - at <= i64::MAX),
))]
fn distance(at: u64, version: u64) -> Option<i64> {
    if version >= at {
        let ahead = version - at;
        if ahead <= i64::MAX as u64 { Some(ahead as i64) } else { None }
    } else {
        #[cfg(verus_keep_ghost)]
        proof! { assert((1u64 << 63) == 9_223_372_036_854_775_808u64) by (bit_vector); }
        let behind = at - version;
        if behind <= i64::MAX as u64 {
            Some(-(behind as i64))
        } else if behind == 1u64 << 63 {
            Some(i64::MIN)
        } else {
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LocalHeader {
    /// The header of the frame at `at`, which leaves the database at `version` with `ordinal` stationary decisions behind it.
    /// `None` where the ordinal is not one that this place has, or the version is out of reach of the position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (placed(place, ordinal) && i64::MIN <= version.0 - at.0 <= i64::MAX),
        out matches Some(header) ==> {
            &&& header.admitted()
            &&& header.on_segment() == segment
            &&& header.at_place() == place
            &&& header.hides() == digest
            &&& header.line().stream is Home
            &&& header.line().ordinal == ordinal
            &&& super::version_line::located(version.0, header.line().offset) == Some(at.0 as int)
        },
    ))]
    pub fn new(
        segment: SegmentId, at: Lsn, version: Version, ordinal: u32, place: LocalPlace, digest: [u8; 32],
    ) -> Option<Self> {
        if !place.admits(ordinal) { return None; }
        match distance(at.0, version.0) {
            Some(offset) => Some(Self { segment, place, offset, ordinal, digest }),
            None => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on_segment()))]
    pub fn segment(&self) -> SegmentId { self.segment }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at_place()))]
    pub fn place(&self) -> LocalPlace { self.place }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.line().ordinal))]
    pub fn ordinal(&self) -> u32 { self.ordinal }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.hides()))]
    pub fn digest(&self) -> [u8; 32] { self.digest }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.line()))]
    pub fn coordinates(&self) -> FrameCoordinates {
        FrameCoordinates { stream: FrameStream::Home, offset: self.offset, ordinal: self.ordinal }
    }

    /// Whether this frame is evidence that its version was committed. A submit made it, and the first frame of a segment names
    /// the version that the segment begins from. No other kind is evidence, also not the register that took a position: it
    /// changed no row, and the opening behind the next checkpoint names its version.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.at_place() is Opening || self.at_place() == LocalPlace::Decision(DecisionKind::Submit)),
    ))]
    pub fn witnesses_version(&self) -> bool {
        match self.place {
            LocalPlace::Opening => true,
            LocalPlace::Decision(kind) => matches!(kind, DecisionKind::Submit),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = Framing::new(&[HEADER_VERSION]);
        out.tag(LOCAL);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost named = out@; }
        self.segment.0.commit(&mut out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost bound = out@; }
        self.digest.commit(&mut out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost hidden = out@; }
        out.tag(self.place.tag());
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost front = out@; }
        self.offset.commit(&mut out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost moved = out@; }
        self.ordinal.commit(&mut out);
        #[cfg(verus_keep_ghost)]
        proof! {
            let none = Seq::<u8>::empty();
            let counted = self.ordinal.ahead(none);
            let inner = self.offset.ahead(counted);
            let tag = place_tag(self.place);
            assert(out@ =~= out@ + none);
            assert(out@ + none == moved + counted);
            assert(moved + counted == front + inner);
            assert(front + inner =~= hidden + rtdb_value::codec::tagged(tag, inner));
            let behind = self.digest.ahead(rtdb_value::codec::tagged(tag, inner));
            assert(hidden + rtdb_value::codec::tagged(tag, inner) == bound + behind);
            assert(bound + behind == named + self.segment.0.ahead(behind));
            assert(named + self.segment.0.ahead(behind) =~= self.image());
        }
        out.into_bytes()
    }
}

/// What a reader finds behind the version byte.
pub(super) enum LocalRead {
    /// Another variant's bytes.
    Other,
    Malformed,
    Header(LocalHeader),
}

/// The local header whose image is exactly `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches LocalRead::Header(header) ==> header.admitted() && header.image() == bytes@,
    out is Malformed ==> unwritten(bytes@) && unwritten_local(bytes@),
    out is Other ==> no_local(bytes@),
))]
pub(super) fn read(bytes: &[u8]) -> LocalRead {
    let Some((front, inner)) = read_front(bytes) else { return LocalRead::Other; };
    if front.variant != LOCAL {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|header: LocalHeader| #[trigger] header.image() != bytes@ by {
                if header.image() == bytes@ {
                    front_binds(
                        LOCAL, header.segment.0, header.digest, place_tag(header.place),
                        header.offset.ahead(header.ordinal.ahead(Seq::empty())),
                        front.variant, front.segment, front.digest, front.tag, inner@,
                    );
                }
            }
        }
        return LocalRead::Other;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|sheet: Sheet<'_>| sheet.admitted() implies #[trigger] sheet.image() != bytes@ by {
            if sheet.image() == bytes@ {
                front_binds(
                    sheet.body.variant(), sheet.segment, sheet.digest, sheet.tag(), sheet.inner(),
                    front.variant, front.segment, front.digest, front.tag, inner@,
                );
                assert(sheet.body.variant() == GENESIS || sheet.body.variant() == CONTINUING || sheet.body.variant() == IDLE_CONTINUING);
            }
        }
    }
    let Some(place) = LocalPlace::of_tag(front.tag) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|header: LocalHeader| header.admitted() implies #[trigger] header.image() != bytes@ by {
                if header.image() == bytes@ {
                    front_binds(
                        LOCAL, header.segment.0, header.digest, place_tag(header.place),
                        header.offset.ahead(header.ordinal.ahead(Seq::empty())),
                        front.variant, front.segment, front.digest, front.tag, inner@,
                    );
                }
            }
        }
        return LocalRead::Malformed;
    };
    let (offset, counted) = match <i64 as CanonicalCodec>::restore(inner) {
        Ok(read) => read,
        Err(_) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|header: LocalHeader| header.admitted() implies #[trigger] header.image() != bytes@ by {
                    if header.image() == bytes@ {
                        front_binds(
                            LOCAL, header.segment.0, header.digest, place_tag(header.place),
                            header.offset.ahead(header.ordinal.ahead(Seq::empty())),
                            front.variant, front.segment, front.digest, front.tag, inner@,
                        );
                        assert(header.offset.fits());
                    }
                }
            }
            return LocalRead::Malformed;
        }
    };
    let (ordinal, rest) = match <u32 as CanonicalCodec>::restore(counted) {
        Ok(read) => read,
        Err(_) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|header: LocalHeader| header.admitted() implies #[trigger] header.image() != bytes@ by {
                    if header.image() == bytes@ {
                        front_binds(
                            LOCAL, header.segment.0, header.digest, place_tag(header.place),
                            header.offset.ahead(header.ordinal.ahead(Seq::empty())),
                            front.variant, front.segment, front.digest, front.tag, inner@,
                        );
                        header.offset.exact(&offset, header.ordinal.ahead(Seq::empty()), counted@);
                        assert(header.ordinal.fits());
                    }
                }
            }
            return LocalRead::Malformed;
        }
    };
    if !rest.is_empty() || !place.admits(ordinal) {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|header: LocalHeader| header.admitted() implies #[trigger] header.image() != bytes@ by {
                if header.image() == bytes@ {
                    front_binds(
                        LOCAL, header.segment.0, header.digest, place_tag(header.place),
                        header.offset.ahead(header.ordinal.ahead(Seq::empty())),
                        front.variant, front.segment, front.digest, front.tag, inner@,
                    );
                    header.offset.exact(&offset, header.ordinal.ahead(Seq::empty()), counted@);
                    header.ordinal.exact(&ordinal, Seq::empty(), rest@);
                    assert(place_tag(header.place) == place_tag(place));
                    assert(header.place == place);
                    assert(rest@.len() == 0);
                }
            }
        }
        return LocalRead::Malformed;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= Seq::<u8>::empty()); }
    LocalRead::Header(LocalHeader { segment: SegmentId(front.segment), place, offset, ordinal, digest: front.digest })
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use crate::frame_header::FrameHeader;
    use rtdb_storage_encoding::coord;
    use rtdb_value::codec::image;

    const KINDS: [DecisionKind; 6] = [
        DecisionKind::Submit, DecisionKind::Register, DecisionKind::Answers, DecisionKind::Collection,
        DecisionKind::Witness, DecisionKind::Publication,
    ];

    fn header(at: u64, version: u64, ordinal: u32, place: LocalPlace) -> Option<LocalHeader> {
        LocalHeader::new(SegmentId(9), Lsn(at), Version(version), ordinal, place, [7; 32])
    }

    #[test]
    fn a_kind_has_one_byte_in_the_header_and_before_the_body() {
        for kind in KINDS {
            assert_eq!(image(&kind), [LocalPlace::Decision(kind).tag()]);
            assert_eq!(LocalPlace::of_tag(LocalPlace::Decision(kind).tag()), Some(LocalPlace::Decision(kind)));
        }
        assert_eq!(LocalPlace::of_tag(0), Some(LocalPlace::Opening));
        assert_eq!(LocalPlace::of_tag(8), None);
    }

    #[test]
    fn a_submit_stands_first_a_register_anywhere_and_the_rest_behind() {
        for kind in KINDS {
            let place = LocalPlace::Decision(kind);
            assert_eq!(header(4, 4, 0, place).is_some(), matches!(kind, DecisionKind::Submit | DecisionKind::Register));
            assert_eq!(header(4, 4, 1, place).is_some(), kind != DecisionKind::Submit);
        }
        assert!(header(4, 4, 0, LocalPlace::Opening).is_some());
        assert!(header(4, 4, 3, LocalPlace::Opening).is_some());
    }

    #[test]
    fn a_register_that_took_a_position_is_no_evidence_of_its_version() {
        let first = |kind| header(4, 4, 0, LocalPlace::Decision(kind)).unwrap().witnesses_version();
        assert!(first(DecisionKind::Submit));
        assert!(!first(DecisionKind::Register));
        assert!(header(4, 4, 2, LocalPlace::Opening).unwrap().witnesses_version());
    }

    #[test]
    fn a_version_lies_on_either_side_of_its_position() {
        for (at, version, offset) in [(1, 0, -1), (9, 2, -7), (5, 5, 0), (3, 8, 5), (1 << 63, 0, i64::MIN)] {
            let header = header(at, version, 1, LocalPlace::Decision(DecisionKind::Register)).unwrap();
            assert_eq!(header.coordinates().offset, offset);
            assert_eq!(header.coordinates().version(coord::Lsn(at)).unwrap(), Version(version));
        }
        let last = header(0, i64::MAX as u64, u32::MAX, LocalPlace::Opening).unwrap();
        assert_eq!(last.coordinates().lsn(Version(i64::MAX as u64)), Some(coord::Lsn(0)));
        assert_eq!(last.ordinal(), u32::MAX);
        assert_eq!(last.segment(), SegmentId(9));
        assert_eq!(last.place(), LocalPlace::Opening);
        assert_eq!(last.digest(), [7; 32]);
        assert!(header(0, 1 << 63, 0, LocalPlace::Opening).is_none());
        assert!(header((1 << 63) + 1, 0, 0, LocalPlace::Opening).is_none());
        assert!(header(0, u64::MAX, 0, LocalPlace::Opening).is_none());
        assert!(header(u64::MAX, 0, 0, LocalPlace::Opening).is_none());
    }

    #[test]
    fn a_local_header_reads_back_and_no_other_bytes_are_one() {
        let places = KINDS.map(|kind| (LocalPlace::Decision(kind), u32::from(kind != DecisionKind::Submit)));
        for (place, ordinal) in places.into_iter().chain([(LocalPlace::Opening, 0), (LocalPlace::Opening, 6)]) {
            let header = FrameHeader::Local(header(9, 2, ordinal, place).unwrap());
            let bytes = header.encode().unwrap();
            assert_eq!(FrameHeader::decode(&bytes).unwrap(), header);
            assert_eq!(FrameHeader::decode_continuing(&bytes).unwrap(), header);
            assert!(FrameHeader::decode_genesis(&bytes).is_err());
            assert!(!header.requires_extension());
            assert_eq!(header.system_time().unwrap(), None);
            for end in 0..bytes.len() {
                assert!(FrameHeader::decode(&bytes[..end]).is_err());
            }
            assert!(FrameHeader::decode(&[bytes.as_slice(), &[0]].concat()).is_err());
            let mut unplaced = bytes.clone();
            let tag = 2 + 16 + 32;
            unplaced[tag] = 8;
            assert!(FrameHeader::decode(&unplaced).is_err());
        }
        let submit = FrameHeader::Local(header(9, 2, 0, LocalPlace::Decision(DecisionKind::Submit)).unwrap());
        let mut relabelled = submit.encode().unwrap();
        relabelled[2 + 16 + 32] = 3;
        assert!(FrameHeader::decode(&relabelled).is_err());
    }
}
