//! The bytes of a frame's public header, which the writer's seal signs.
//!
//! A header is one front, the coordinates that differ from those of a database that never moved, and one body. The front is the
//! version, the variant, the segment, the hiding digest and the tag, which says which coordinates follow. What was written reads
//! back, no header has two images, and bytes that no header writes are refused. A continuing header with a mark that this
//! crate doesn't interpret isn't refused: it goes whole to its owner. The Verus area is `header_image`.

#![allow(unexpected_cfgs)]

use rtdb_value::{codec::{CanonicalCodec, Committed, split_tag}, framing::Framing, record_field};

#[cfg(verus_keep_ghost)]
use rtdb_value::codec::{Image, tagged, tagged_first, tagged_same};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub const HEADER_VERSION: u8 = 10;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const GENESIS: u8 = 0;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const CONTINUING: u8 = 1;
/// An idle Beacon is a continuing frame with the bit 0x40.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const IDLE_CONTINUING: u8 = 0x41;
/// R79 §3.1: bit 0x80 of the variant byte.
/// It marks versioned Home frames from the first `Place`, every Control frame, and every frame of a non-home owner's own database.
/// Only the continuing variant carries it: a genesis is never placed.
pub const PLACED_CONTINUING: u8 = 0x81;

pub const HEADER_RESTORE: u8 = 2;
pub const HEADER_DECISION: u8 = 4;
/// R79 §3.1: `HEADER_CONTROL`, variant 3 of the commitment that follows the coordinates. Its low nibble is 3, and its high
/// nibble names the control kind, so a control commitment is as long as a restore commitment.
pub const CONTROL_MARK: u8 = 0x13;
pub const CONTROL_XACT: u8 = 0x23;

pub const TIMED: u8 = 0x01;
pub const OFFSET: u8 = 0x10;
pub const TIMED_OFFSET: u8 = 0x11;
/// The former custody commitment. No header has this bit, and no extension may.
pub const RESERVED: u8 = 0x04;

/// What every header starts with.
pub struct Front {
    pub variant: u8,
    pub segment: u128,
    pub digest: [u8; 32],
    pub tag: u8,
}

/// What follows the coordinates.
#[derive(Clone, Copy)]
pub enum Body<'a> {
    /// The canonical birth.
    Genesis(&'a [u8]),
    Plain,
    Restore([u8; 32]),
    Decision([u8; 32]),
    /// The signed rounds of an idle Beacon.
    Idle(&'a [u8]),
}

/// A header by its fields, for the one stream of a home that was never split.
#[derive(Clone, Copy)]
pub struct Sheet<'a> {
    pub segment: u128,
    pub digest: [u8; 32],
    pub time: Option<i64>,
    pub offset: i64,
    pub body: Body<'a>,
}

pub enum Read<'a> {
    Sheet(Sheet<'a>),
    /// The owner of the extension interprets the whole header.
    Extension(Front),
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn front_image(variant: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>) -> Seq<u8> {
    tagged(HEADER_VERSION, tagged(variant, segment.ahead(digest.ahead(tagged(tag, rest)))))
}

/// Which coordinates follow the front.
pub open spec fn place_tag(time: Option<i64>, offset: i64) -> u8 {
    match time {
        Some(_) => if offset == 0 { TIMED } else { TIMED_OFFSET },
        None => if offset == 0 { 0 } else { OFFSET },
    }
}

/// Each coordinate that has another value than in a database that never moved, then `rest`.
pub open spec fn places(time: Option<i64>, offset: i64, rest: Seq<u8>) -> Seq<u8> {
    let moved = if offset == 0 { rest } else { (offset as u64).ahead(rest) };
    match time { Some(time) => time.ahead(moved), None => moved }
}

pub open spec fn plain(tag: u8) -> bool { tag == 0 || tag == TIMED || tag == OFFSET || tag == TIMED_OFFSET }

/// Equal bytes have equal fronts, and the same bytes behind them.
pub proof fn front_binds(
    variant: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>,
    other: u8, on: u128, held: [u8; 32], mark: u8, tail: Seq<u8>,
)
    requires front_image(variant, segment, digest, tag, rest) == front_image(other, on, held, mark, tail),
    ensures variant == other, segment == on, digest@ == held@, tag == mark, rest == tail,
{
    let (a, b) = (tagged(tag, rest), tagged(mark, tail));
    let (x, y) = (segment.ahead(digest.ahead(a)), on.ahead(held.ahead(b)));
    tagged_same(HEADER_VERSION, HEADER_VERSION, tagged(variant, x), tagged(other, y));
    tagged_same(variant, other, x, y);
    segment.exact(&on, digest.ahead(a), held.ahead(b));
    digest.exact(&held, a, b);
    tagged_same(tag, mark, rest, tail);
}

pub proof fn places_bind(time: Option<i64>, offset: i64, rest: Seq<u8>, other: Option<i64>, moved: i64, tail: Seq<u8>)
    requires
        offset >= 0, moved >= 0, place_tag(time, offset) == place_tag(other, moved),
        places(time, offset, rest) == places(other, moved, tail),
    ensures time == other, offset == moved, rest == tail,
{
    let x = if offset == 0 { rest } else { (offset as u64).ahead(rest) };
    let y = if moved == 0 { tail } else { (moved as u64).ahead(tail) };
    assert(time is Some == other is Some && (offset == 0) == (moved == 0));
    if let (Some(a), Some(b)) = (time, other) { a.exact(&b, x, y); }
    assert(x == y);
    if offset != 0 { (offset as u64).exact(&(moved as u64), rest, tail); }
}

impl Front {
    pub open spec fn image(self, rest: Seq<u8>) -> Seq<u8> {
        front_image(self.variant, self.segment, self.digest, self.tag, rest)
    }
}

impl<'a> Body<'a> {
    pub open spec fn variant(self) -> u8 {
        match self {
            Self::Genesis(_) => GENESIS,
            Self::Idle(_) => IDLE_CONTINUING,
            _ => CONTINUING,
        }
    }

    pub open spec fn image(self) -> Seq<u8> {
        match self {
            Self::Genesis(bytes) => bytes@,
            Self::Idle(bytes) => bytes@,
            Self::Plain => Seq::empty(),
            Self::Restore(digest) => tagged(HEADER_RESTORE, digest@),
            Self::Decision(digest) => tagged(HEADER_DECISION, digest@),
        }
    }

    /// A birth and a restore have no commit time, a decision has one, and an idle Beacon has a lower bound that leaves room
    /// above it.
    pub open spec fn stands_at(self, time: Option<i64>) -> bool {
        match self {
            Self::Genesis(_) | Self::Restore(_) => time is None,
            Self::Decision(_) => time is Some,
            Self::Idle(_) => time matches Some(bound) && bound < i64::MAX - 1,
            Self::Plain => true,
        }
    }
}

impl<'a> Sheet<'a> {
    pub open spec fn admitted(self) -> bool { self.offset >= 0 && self.body.stands_at(self.time) }

    pub open spec fn tag(self) -> u8 { place_tag(self.time, self.offset) }

    /// What follows the front.
    pub open spec fn inner(self) -> Seq<u8> { places(self.time, self.offset, self.body.image()) }

    pub open spec fn image(self) -> Seq<u8> {
        front_image(self.body.variant(), self.segment, self.digest, self.tag(), self.inner())
    }
}

impl<'a> Sheet<'a> {
    /// Equality of every field, by value.
    pub open spec fn same<'b>(self, other: Sheet<'b>) -> bool {
        &&& self.segment == other.segment && self.digest@ == other.digest@
        &&& self.time == other.time && self.offset == other.offset
        &&& match (self.body, other.body) {
            (Body::Genesis(a), Body::Genesis(b)) => a@ == b@,
            (Body::Idle(a), Body::Idle(b)) => a@ == b@,
            (Body::Restore(a), Body::Restore(b)) => a@ == b@,
            (Body::Decision(a), Body::Decision(b)) => a@ == b@,
            (Body::Plain, Body::Plain) => true,
            _ => false,
        }
    }
}

/// One image is of one header.
pub proof fn one_sheet<'a, 'b>(one: Sheet<'a>, other: Sheet<'b>)
    requires one.admitted(), other.admitted(), one.image() == other.image(),
    ensures one.same(other),
{
    front_binds(
        one.body.variant(), one.segment, one.digest, one.tag(), one.inner(),
        other.body.variant(), other.segment, other.digest, other.tag(), other.inner(),
    );
    places_bind(one.time, one.offset, one.body.image(), other.time, other.offset, other.body.image());
    match (one.body, other.body) {
        (Body::Restore(a), Body::Restore(b)) => tagged_same(HEADER_RESTORE, HEADER_RESTORE, a@, b@),
        (Body::Decision(a), Body::Decision(b)) => tagged_same(HEADER_DECISION, HEADER_DECISION, a@, b@),
        (Body::Restore(a), Body::Decision(b)) => tagged_same(HEADER_RESTORE, HEADER_DECISION, a@, b@),
        (Body::Decision(a), Body::Restore(b)) => tagged_same(HEADER_DECISION, HEADER_RESTORE, a@, b@),
        (Body::Plain, Body::Restore(b)) => tagged_first(HEADER_RESTORE, b@),
        (Body::Plain, Body::Decision(b)) => tagged_first(HEADER_DECISION, b@),
        (Body::Restore(a), Body::Plain) => tagged_first(HEADER_RESTORE, a@),
        (Body::Decision(a), Body::Plain) => tagged_first(HEADER_DECISION, a@),
        _ => {},
    }
}

/// No sheet has these bytes.
pub open spec fn unwritten(bytes: Seq<u8>) -> bool {
    forall|sheet: Sheet<'_>| sheet.admitted() ==> #[trigger] sheet.image() != bytes
}

/// Bytes that no front starts have none.
proof fn without_a_front(bytes: Seq<u8>)
    requires forall|variant: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>|
        #[trigger] front_image(variant, segment, digest, tag, rest) != bytes,
    ensures unwritten(bytes),
{}

proof fn front_has_image(bytes: Seq<u8>, front: Front, rest: Seq<u8>)
    requires bytes == front.image(rest),
    ensures exists|tail: Seq<u8>| bytes == #[trigger] front.image(tail),
{}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == plain(tag)))]
fn is_plain(tag: u8) -> bool { tag == 0 || tag == TIMED || tag == OFFSET || tag == TIMED_OFFSET }

/// The front of a header and the bytes behind it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(read) ==> bytes@ == read.0.image(read.1@),
    out is None ==> forall|variant: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>|
        #[trigger] front_image(variant, segment, digest, tag, rest) != bytes@,
))]
pub fn read_front(bytes: &[u8]) -> Option<(Front, &[u8])> {
    let Some((version, named)) = split_tag(bytes) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|variant: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>|
                #[trigger] front_image(variant, segment, digest, tag, rest) != bytes@ by {
                tagged_first(HEADER_VERSION, tagged(variant, segment.ahead(digest.ahead(tagged(tag, rest)))));
            }
        }
        return None;
    };
    if version != HEADER_VERSION {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|variant: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>|
                #[trigger] front_image(variant, segment, digest, tag, rest) != bytes@ by {
                tagged_first(HEADER_VERSION, tagged(variant, segment.ahead(digest.ahead(tagged(tag, rest)))));
                tagged_first(version, named@);
            }
        }
        return None;
    }
    let Some((variant, placed)) = split_tag(named) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|variant: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>|
                #[trigger] front_image(variant, segment, digest, tag, rest) != bytes@ by {
                let inner = tagged(variant, segment.ahead(digest.ahead(tagged(tag, rest))));
                if tagged(HEADER_VERSION, inner) == bytes@ {
                    tagged_same(HEADER_VERSION, HEADER_VERSION, inner, named@);
                    tagged_first(variant, segment.ahead(digest.ahead(tagged(tag, rest))));
                }
            }
        }
        return None;
    };
    let (segment, hidden) = match <u128 as CanonicalCodec>::restore(placed) {
        Ok(read) => read,
        Err(_) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: u8, segment: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>|
                    #[trigger] front_image(other, segment, digest, tag, rest) != bytes@ by {
                    let after = digest.ahead(tagged(tag, rest));
                    if tagged(HEADER_VERSION, tagged(other, segment.ahead(after))) == bytes@ {
                        tagged_same(HEADER_VERSION, HEADER_VERSION, tagged(other, segment.ahead(after)), named@);
                        tagged_same(other, variant, segment.ahead(after), placed@);
                        assert(segment.fits() && segment.ahead(after) != placed@);
                    }
                }
            }
            return None;
        }
    };
    let (digest, behind) = match <[u8; 32] as CanonicalCodec>::restore(hidden) {
        Ok(read) => read,
        Err(_) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: u8, on: u128, digest: [u8; 32], tag: u8, rest: Seq<u8>|
                    #[trigger] front_image(other, on, digest, tag, rest) != bytes@ by {
                    let after = digest.ahead(tagged(tag, rest));
                    if tagged(HEADER_VERSION, tagged(other, on.ahead(after))) == bytes@ {
                        tagged_same(HEADER_VERSION, HEADER_VERSION, tagged(other, on.ahead(after)), named@);
                        tagged_same(other, variant, on.ahead(after), placed@);
                        on.exact(&segment, after, hidden@);
                        assert(digest.fits() && digest.ahead(tagged(tag, rest)) != hidden@);
                    }
                }
            }
            return None;
        }
    };
    let Some((tag, rest)) = split_tag(behind) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: u8, on: u128, held: [u8; 32], tag: u8, rest: Seq<u8>|
                #[trigger] front_image(other, on, held, tag, rest) != bytes@ by {
                let after = held.ahead(tagged(tag, rest));
                if tagged(HEADER_VERSION, tagged(other, on.ahead(after))) == bytes@ {
                    tagged_same(HEADER_VERSION, HEADER_VERSION, tagged(other, on.ahead(after)), named@);
                    tagged_same(other, variant, on.ahead(after), placed@);
                    on.exact(&segment, after, hidden@);
                    held.exact(&digest, tagged(tag, rest), behind@);
                    tagged_first(tag, rest);
                }
            }
        }
        return None;
    };
    Some((Front { variant, segment, digest, tag }, rest))
}

/// The coordinates that `tag` announces, and the bytes behind them. An offset of zero is not written, so it is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain(tag),
    ensures
        out matches Some(read) ==> read.1 >= 0 && place_tag(read.0, read.1) == tag && bytes@ == places(read.0, read.1, read.2@),
        out is None ==> forall|time: Option<i64>, offset: i64, rest: Seq<u8>| offset >= 0 && place_tag(time, offset) == tag
            ==> #[trigger] places(time, offset, rest) != bytes@,
))]
fn read_places(tag: u8, bytes: &[u8]) -> Option<(Option<i64>, i64, &[u8])> {
    let (time, moved) = if tag == TIMED || tag == TIMED_OFFSET {
        match <i64 as CanonicalCodec>::restore(bytes) {
            Ok((time, moved)) => (Some(time), moved),
            Err(_) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|time: Option<i64>, offset: i64, rest: Seq<u8>| offset >= 0 && place_tag(time, offset) == tag
                        implies #[trigger] places(time, offset, rest) != bytes@ by {
                        let after = if offset == 0 { rest } else { (offset as u64).ahead(rest) };
                        let bound = time->Some_0;
                        assert(bound.fits() && bound.ahead(after) != bytes@);
                    }
                }
                return None;
            }
        }
    } else {
        (None, bytes)
    };
    if tag == 0 || tag == TIMED { return Some((time, 0, moved)); }
    let read = <u64 as CanonicalCodec>::restore(moved);
    if let Ok((offset, rest)) = read {
        if offset != 0 && offset <= i64::MAX as u64 { return Some((time, offset as i64, rest)); }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: Option<i64>, offset: i64, rest: Seq<u8>| offset >= 0 && place_tag(other, offset) == tag
            implies #[trigger] places(other, offset, rest) != bytes@ by {
            let word = offset as u64;
            if places(other, offset, rest) == bytes@ {
                assert(offset != 0);
                if time is Some { other->Some_0.exact(&time->Some_0, word.ahead(rest), moved@); }
                assert(word.fits() && word.ahead(rest) == moved@);
                if read is Ok { word.exact(&read->Ok_0.0, rest, read->Ok_0.1@); }
            }
        }
    }
    None
}

/// The body of a header with this variant and time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(body) ==> body.variant() == variant && body.stands_at(time) && body.image() == bytes@,
    out is None ==> forall|body: Body<'_>| body.variant() == variant && body.stands_at(time) ==> #[trigger] body.image() != bytes@,
))]
fn read_body<'a>(variant: u8, time: Option<i64>, bytes: &'a [u8]) -> Option<Body<'a>> {
    if variant == GENESIS {
        return if time.is_none() { Some(Body::Genesis(bytes)) } else { None };
    }
    if variant == IDLE_CONTINUING {
        return match time {
            Some(bound) if bound < i64::MAX - 1 => Some(Body::Idle(bytes)),
            _ => None,
        };
    }
    if variant != CONTINUING { return None; }
    let Some((mark, rest)) = split_tag(bytes) else {
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= Seq::<u8>::empty()); }
        return Some(Body::Plain);
    };
    let digest = record_field::fixed::<32>(rest);
    #[cfg(verus_keep_ghost)]
    proof! {
        tagged_first(mark, rest@);
        assert forall|held: [u8; 32], kind: u8| #[trigger] tagged(kind, held@) == bytes@
            implies kind == mark && held@ == rest@ && digest is Some by {
            tagged_same(kind, mark, held@, rest@);
            assert(held@.len() == 32);
        }
    }
    match digest {
        Some(digest) if mark == HEADER_RESTORE && time.is_none() => Some(Body::Restore(digest)),
        Some(digest) if mark == HEADER_DECISION && time.is_some() => Some(Body::Decision(digest)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(sheet) ==> sheet.admitted() && sheet.image() == front.image(bytes@),
    out is None ==> forall|sheet: Sheet<'_>| sheet.admitted() && sheet.body.variant() == front.variant && sheet.tag() == front.tag
        ==> #[trigger] sheet.inner() != bytes@,
))]
fn read_sheet<'a>(front: &Front, bytes: &'a [u8]) -> Option<Sheet<'a>> {
    if !is_plain(front.tag) { return None; }
    let (time, offset, rest) = read_places(front.tag, bytes)?;
    let Some(body) = read_body(front.variant, time, rest) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|sheet: Sheet<'_>| sheet.admitted() && sheet.body.variant() == front.variant && sheet.tag() == front.tag
                implies #[trigger] sheet.inner() != bytes@ by {
                if sheet.inner() == bytes@ {
                    places_bind(sheet.time, sheet.offset, sheet.body.image(), time, offset, rest@);
                }
            }
        }
        return None;
    };
    Some(Sheet { segment: front.segment, digest: front.digest, time, offset, body })
}

/// Whether a header that is none of ours belongs to an extension: a placed frame, a frame with coordinates of a split
/// database, or one with a control commitment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out ==> front.variant == CONTINUING || front.variant == PLACED_CONTINUING,
))]
fn is_extension(front: &Front, bytes: &[u8]) -> bool {
    if front.variant == PLACED_CONTINUING { return true; }
    if front.variant != CONTINUING { return false; }
    if !is_plain(front.tag) { return front.tag & RESERVED == 0; }
    match read_places(front.tag, bytes) {
        Some((_, _, rest)) => match split_tag(rest) {
            Some((mark, _)) => mark == CONTROL_MARK || mark == CONTROL_XACT,
            None => false,
        },
        None => false,
    }
}

/// The header whose image is exactly `bytes`. An extension has at most `limit` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(Read::Sheet(sheet)) ==> sheet.admitted() && sheet.image() == bytes@,
    out matches Some(Read::Extension(front)) ==> {
        &&& front.variant == CONTINUING || front.variant == PLACED_CONTINUING
        &&& bytes@.len() <= limit && unwritten(bytes@)
        &&& exists|rest: Seq<u8>| bytes@ == #[trigger] front.image(rest)
    },
    out is None ==> unwritten(bytes@),
))]
pub fn read(bytes: &[u8], limit: usize) -> Option<Read<'_>> {
    let Some((front, inner)) = read_front(bytes) else {
        #[cfg(verus_keep_ghost)]
        proof! { without_a_front(bytes@); }
        return None;
    };
    if let Some(sheet) = read_sheet(&front, inner) { return Some(Read::Sheet(sheet)); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|sheet: Sheet<'_>| sheet.admitted() implies #[trigger] sheet.image() != bytes@ by {
            if sheet.image() == bytes@ {
                front_binds(
                    sheet.body.variant(), sheet.segment, sheet.digest, sheet.tag(), sheet.inner(),
                    front.variant, front.segment, front.digest, front.tag, inner@,
                );
            }
        }
        front_has_image(bytes@, front, inner@);
    }
    let out = if is_extension(&front, inner) && bytes.len() <= limit { Some(Read::Extension(front)) } else { None };
    #[cfg(verus_keep_ghost)]
    proof! {
        let g_out = out;
        match g_out {
            Some(Read::Extension(f)) => {
                assert(f == front);
                assert(bytes@ == f.image(inner@));
            }
            _ => {}
        }
    }
    out
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Sheet<'_> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admitted()))]
    fn is_admitted(&self) -> bool {
        self.offset >= 0 && match self.body {
            Body::Genesis(_) | Body::Restore(_) => self.time.is_none(),
            Body::Decision(_) => self.time.is_some(),
            Body::Idle(_) => match self.time { Some(bound) => bound < i64::MAX - 1, None => false },
            Body::Plain => true,
        }
    }

    /// The one image of this header, `None` where no reader would take it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == self.admitted(),
        out matches Some(bytes) ==> bytes@ == self.image(),
    ))]
    pub fn write(&self) -> Option<Vec<u8>> {
        if !self.is_admitted() { return None; }
        let variant = match self.body {
            Body::Genesis(_) => GENESIS,
            Body::Idle(_) => IDLE_CONTINUING,
            Body::Plain | Body::Restore(_) | Body::Decision(_) => CONTINUING,
        };
        let tag = match self.time {
            Some(_) => if self.offset == 0 { TIMED } else { TIMED_OFFSET },
            None => if self.offset == 0 { 0 } else { OFFSET },
        };
        let mut out = Framing::new(&[HEADER_VERSION]);
        out.tag(variant);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost named = out@; }
        self.segment.commit(&mut out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost placed = out@; }
        self.digest.commit(&mut out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost hidden = out@; }
        out.tag(tag);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost front = out@; }
        if let Some(time) = self.time { time.commit(&mut out); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost timed = out@; }
        if self.offset != 0 { (self.offset as u64).commit(&mut out); }
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost moved = out@; }
        match self.body {
            Body::Plain => {}
            Body::Genesis(bytes) => out.fixed(bytes),
            Body::Idle(bytes) => out.fixed(bytes),
            Body::Restore(digest) => {
                out.tag(HEADER_RESTORE);
                out.fixed(&digest);
            }
            Body::Decision(digest) => {
                out.tag(HEADER_DECISION);
                out.fixed(&digest);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let (body, inner) = (self.body.image(), self.inner());
            let after = if self.offset == 0 { body } else { (self.offset as u64).ahead(body) };
            assert(out@ =~= moved + body);
            assert(moved + body == timed + after);
            assert(timed + after == front + inner);
            assert(front + inner =~= hidden + tagged(tag, inner));
            assert(hidden + tagged(tag, inner) == placed + self.digest.ahead(tagged(tag, inner)));
            let behind = self.digest.ahead(tagged(tag, inner));
            assert(placed + behind == named + self.segment.ahead(behind));
            assert(named + self.segment.ahead(behind) =~= tagged(HEADER_VERSION, tagged(variant, self.segment.ahead(behind))));
        }
        Some(out.into_bytes())
    }
}
