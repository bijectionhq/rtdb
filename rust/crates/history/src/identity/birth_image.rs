//! The bytes of a birth, as the genesis header holds them and the writer's seal signs them.
//!
//! They are the message `Birth` of `proto/birth.proto`, each field at its place. A birth has one image, and bytes that no birth
//! writes are refused, also where Protobuf would read them as one: a field twice, out of its place or unknown, or a number
//! with more bytes than it needs. The Verus area is `birth_image`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut, WriterEpoch};
use {rtdb_value::{
    error::Result,
    timestamp::Timestamp,
}, rtdb_storage_encoding::proto_field::{
        FieldError, end, has, put_bytes, put_number, put_signed, take_bytes, take_fixed, take_number, take_signed,
    }};

use super::{
    birth::{Birth, ForkOrigin, ForkPoint, ForkedBirth, LossStart},
    statement::{AudienceDigest, BirthStatement, BirthTerms},
};

#[cfg(verus_keep_ghost)]
use {rtdb_storage_encoding::{
    proto_field::{
        bytes_spec, lemma_bytes_read, lemma_fixed_read, lemma_number_read, lemma_signed_read, maybe, number_spec,
        parse_bytes, parse_fixed, parse_number, parse_signed, signed_spec, starts,
    },
    submessage,
}, rtdb_scalar::varint};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A whole-database branch names only its parent and the version inherited from it.
#[derive(Clone, Copy)]
pub struct BranchRecord {
    pub database: [u8; 16],
    pub version: u64,
}

/// `ForkPoint`.
#[derive(Clone, Copy)]
pub struct PointRecord {
    pub database: [u8; 16],
    pub version: u64,
    pub time: i64,
}

/// `SucceedsLoss`. Without a point the lost database had no durable history.
#[derive(Clone, Copy)]
pub struct LossRecord {
    pub lost: [u8; 16],
    pub at: Option<PointRecord>,
    pub imported_root: Option<[u8; 32]>,
}

#[derive(Clone, Copy)]
pub enum OriginRecord {
    Branch(BranchRecord),
    Loss(LossRecord),
}

#[derive(Clone, Copy)]
pub struct CreatedRecord {
    pub database: [u8; 16],
    pub writer_epoch: u64,
    pub statement: [u8; 32],
    pub audience: [u8; 32],
}

/// `Forked`.
#[derive(Clone, Copy)]
pub struct ForkedRecord {
    pub child: [u8; 16],
    pub origin: OriginRecord,
    pub statement: [u8; 32],
    pub audience: [u8; 32],
}

/// `Birth`.
#[derive(Clone, Copy)]
pub enum BirthRecord {
    Created(CreatedRecord),
    Forked(ForkedRecord),
}

#[cfg(verus_keep_ghost)]
verus! {

pub type PointFields = (Seq<u8>, u64, i64);
pub type LossFields = (Seq<u8>, Option<PointFields>, Option<Seq<u8>>);

pub enum OriginFields {
    Branch((Seq<u8>, u64)),
    Loss(LossFields),
}

pub enum BirthFields {
    Created { database: Seq<u8>, writer_epoch: u64, statement: Seq<u8>, audience: Seq<u8> },
    Forked { child: Seq<u8>, origin: OriginFields, statement: Seq<u8>, audience: Seq<u8> },
}

pub open spec fn digest_of(digest: Option<[u8; 32]>) -> Option<Seq<u8>> {
    match digest { Some(digest) => Some(digest@), None => None }
}

/// An optional digest at its place, behind everything else.
pub open spec fn digest_image(digest: Option<[u8; 32]>) -> Seq<u8> {
    match digest { Some(digest) => bytes_spec(34, digest@), None => Seq::empty() }
}

proof fn digest_reads(digest: Option<[u8; 32]>)
    ensures
        maybe(digest_image(digest), 34, parse_fixed(digest_image(digest), 34, 32)) == Some((digest_of(digest), Seq::<u8>::empty())),
        digest_image(digest).len() <= 43,
{
    let end = Seq::<u8>::empty();
    if let Some(digest) = digest {
        assert(digest@.len() == 32);
        assert(bytes_spec(34, digest@) + end =~= bytes_spec(34, digest@));
        lemma_fixed_read(34, digest@, end);
        submessage::appended(34, digest@, end);
    }
}

/// The 32 zeros that an unset field would read as.
pub open spec fn unset(bytes: Seq<u8>) -> bool { bytes == Seq::new(32, |_i: int| 0u8) }

impl BranchRecord {
    pub open spec fn fields(self) -> (Seq<u8>, u64) { (self.database@, self.version) }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.database@) + number_spec(16, self.version)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<(Seq<u8>, u64)> {
        match parse_fixed(bytes, 10, 16) {
            None => None,
            Some((database, rest)) => match parse_number(rest, 16) {
                Some((version, tail)) if tail.len() == 0 => Some((database, version)),
                _ => None,
            },
        }
    }

    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()), self.image().len() <= 40,
    {
        let version = number_spec(16, self.version);
        assert(self.database@.len() == 16);
        assert(version + Seq::<u8>::empty() =~= version);
        lemma_fixed_read(10, self.database@, version);
        lemma_number_read(16, self.version, Seq::empty());
        submessage::appended(10, self.database@, version);
        varint::width(self.version);
    }
}

impl PointRecord {
    pub open spec fn fields(self) -> PointFields {
        (self.database@, self.version, self.time)
    }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.database@) + number_spec(16, self.version) + signed_spec(24, self.time)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<PointFields> {
        match parse_fixed(bytes, 10, 16) {
            None => None,
            Some((database, rest)) =>
            match parse_number(rest, 16) {
                None => None,
                Some((version, rest)) =>
                match parse_signed(rest, 24) {
                    None => None,
                    Some((time, rest)) =>
                    if rest.len() == 0 { Some((database, version, time)) } else { None },
                },
            },
        }
    }

    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()), self.image().len() <= 92,
    {
        let after_version = signed_spec(24, self.time);
        let after_database = number_spec(16, self.version) + after_version;
        assert(self.image() =~= bytes_spec(10, self.database@) + after_database);
        assert(self.database@.len() == 16);
        lemma_fixed_read(10, self.database@, after_database);
        lemma_number_read(16, self.version, after_version);
        lemma_signed_read(24, self.time, Seq::empty());
        submessage::appended(10, self.database@, after_database);
        varint::width(self.version);
        varint::width(varint::encoded_signed(self.time));
    }
}

impl LossRecord {
    pub open spec fn fields(self) -> LossFields {
        (self.lost@, match self.at { Some(point) => Some(point.fields()), None => None }, digest_of(self.imported_root))
    }

    pub open spec fn start_image(self) -> Seq<u8> {
        match self.at {
            None => bytes_spec(18, Seq::empty()),
            Some(point) => bytes_spec(26, point.image()),
        }
    }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.lost@) + self.start_image() + digest_image(self.imported_root)
    }

    pub open spec fn parse_start(input: Seq<u8>) -> Option<(Option<PointFields>, Seq<u8>)> {
        if starts(input, 18) {
            match parse_fixed(input, 18, 0) {
                None => None,
                Some((_, rest)) => Some((None, rest)),
            }
        } else {
            match parse_bytes(input, 26) {
                None => None,
                Some((point, rest)) =>
                match PointRecord::parse(point) {
                    None => None,
                    Some(point) => Some((Some(point), rest)),
                },
            }
        }
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<LossFields> {
        match parse_fixed(bytes, 10, 16) {
            None => None,
            Some((lost, rest)) =>
            match Self::parse_start(rest) {
                None => None,
                Some((at, rest)) =>
                match maybe(rest, 34, parse_fixed(rest, 34, 32)) {
                    None => None,
                    Some((imported_root, rest)) =>
                    if rest.len() == 0 { Some((lost, at, imported_root)) } else { None },
                },
            },
        }
    }

    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()), self.image().len() <= 173,
    {
        let root = digest_image(self.imported_root);
        let after_lost = self.start_image() + root;
        assert(self.image() =~= bytes_spec(10, self.lost@) + after_lost);
        assert(self.lost@.len() == 16);
        lemma_fixed_read(10, self.lost@, after_lost);
        submessage::appended(10, self.lost@, after_lost);
        digest_reads(self.imported_root);
        match self.at {
            None => {
                lemma_fixed_read(18, Seq::empty(), root);
                submessage::appended(18, Seq::empty(), root);
            },
            Some(point) => {
                point.read_back();
                lemma_bytes_read(26, point.image(), root);
                submessage::appended(26, point.image(), root);
            },
        }
        assert(Self::parse_start(after_lost) == Some((self.fields().1, root)));
    }
}

impl OriginRecord {
    pub open spec fn fields(self) -> OriginFields {
        match self {
            Self::Branch(point) => OriginFields::Branch(point.fields()),
            Self::Loss(loss) => OriginFields::Loss(loss.fields()),
        }
    }

    pub open spec fn image(self) -> Seq<u8> {
        match self {
            Self::Branch(point) => bytes_spec(18, point.image()),
            Self::Loss(loss) => bytes_spec(26, loss.image()),
        }
    }

    pub open spec fn parse(input: Seq<u8>) -> Option<(OriginFields, Seq<u8>)> {
        if starts(input, 18) {
            match parse_bytes(input, 18) {
                None => None,
                Some((point, rest)) =>
                match BranchRecord::parse(point) {
                    None => None,
                    Some(point) => Some((OriginFields::Branch(point), rest)),
                },
            }
        } else {
            match parse_bytes(input, 26) {
                None => None,
                Some((loss, rest)) =>
                match LossRecord::parse(loss) {
                    None => None,
                    Some(loss) => Some((OriginFields::Loss(loss), rest)),
                },
            }
        }
    }

    pub proof fn read_back(self, tail: Seq<u8>)
        ensures Self::parse(self.image() + tail) == Some((self.fields(), tail)), self.image().len() <= 184,
    {
        match self {
            Self::Branch(point) => {
                point.read_back();
                lemma_bytes_read(18, point.image(), tail);
                submessage::appended(18, point.image(), tail);
            },
            Self::Loss(loss) => {
                loss.read_back();
                lemma_bytes_read(26, loss.image(), tail);
                submessage::appended(26, loss.image(), tail);
            },
        }
    }
}

/// What every birth says behind its lineage, and nothing after it.
proof fn forked_decode_ok(
    out: ForkedRecord, child: [u8; 16], origin: OriginRecord, statement: [u8; 32], audience: [u8; 32],
    bytes: Seq<u8>, r1: Seq<u8>, r2: Seq<u8>, r3: Seq<u8>, rest: Seq<u8>,
)
    requires
        out.child == child, out.origin == origin, out.statement == statement, out.audience == audience,
        bytes == bytes_spec(10, child@) + r1,
        r1 == origin.image() + r2,
        r2 == bytes_spec(34, statement@) + r3,
        r3 == bytes_spec(42, audience@) + rest,
        rest.len() == 0,
        parse_fixed(bytes, 10, 16) == Some((child@, r1)),
        OriginRecord::parse(r1) == Some((origin.fields(), r2)),
        parse_fixed(r2, 34, 32) == Some((statement@, r3)),
        parse_fixed(r3, 42, 32) == Some((audience@, rest)),
    ensures
        out.image() == bytes,
        ForkedRecord::parse(bytes) == Some(out.fields()),
{
    assert(bytes_spec(42, audience@) + rest =~= bytes_spec(42, audience@));
    assert(out.image() =~= bytes);
}

pub open spec fn terms_image(statement: Seq<u8>, audience: Seq<u8>) -> Seq<u8> {
    bytes_spec(34, statement) + bytes_spec(42, audience)
}

pub open spec fn parse_terms(input: Seq<u8>) -> Option<(Seq<u8>, Seq<u8>)> {
    match parse_fixed(input, 34, 32) {
        None => None,
        Some((statement, rest)) =>
        match parse_fixed(rest, 42, 32) {
            None => None,
            Some((audience, rest)) => if rest.len() == 0 { Some((statement, audience)) } else { None },
        },
    }
}

proof fn terms_read(statement: Seq<u8>, audience: Seq<u8>)
    requires statement.len() == 32, audience.len() == 32,
    ensures
        parse_terms(terms_image(statement, audience)) == Some((statement, audience)),
        terms_image(statement, audience).len() <= 86,
{
    let end = Seq::<u8>::empty();
    let last = bytes_spec(42, audience);
    assert(last + end =~= last);
    lemma_fixed_read(34, statement, last);
    lemma_fixed_read(42, audience, end);
    submessage::appended(34, statement, last);
    submessage::appended(42, audience, end);
}

impl CreatedRecord {
    pub open spec fn fields(self) -> BirthFields {
        BirthFields::Created {
            database: self.database@, writer_epoch: self.writer_epoch,
            statement: self.statement@, audience: self.audience@,
        }
    }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.database@) + number_spec(16, self.writer_epoch)
            + terms_image(self.statement@, self.audience@)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<BirthFields> {
        match parse_fixed(bytes, 10, 16) {
            None => None,
            Some((database, rest)) =>
            match parse_number(rest, 16) {
                None => None,
                Some((writer_epoch, rest)) =>
                    match parse_terms(rest) {
                        None => None,
                        Some((statement, audience)) =>
                            Some(BirthFields::Created { database, writer_epoch, statement, audience }),
                    },
            },
        }
    }

    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()), self.image().len() <= 135,
    {
        let terms = terms_image(self.statement@, self.audience@);
        let after_epoch = terms;
        let after_database = number_spec(16, self.writer_epoch) + after_epoch;
        assert(self.image() =~= bytes_spec(10, self.database@) + after_database);
        assert(self.database@.len() == 16 && self.statement@.len() == 32 && self.audience@.len() == 32);
        lemma_fixed_read(10, self.database@, after_database);
        lemma_number_read(16, self.writer_epoch, after_epoch);
        terms_read(self.statement@, self.audience@);
        submessage::appended(10, self.database@, after_database);
        varint::width(self.writer_epoch);
    }
}

impl ForkedRecord {
    pub open spec fn fields(self) -> BirthFields {
        BirthFields::Forked {
            child: self.child@, origin: self.origin.fields(), statement: self.statement@, audience: self.audience@,
        }
    }

    pub open spec fn image(self) -> Seq<u8> {
        bytes_spec(10, self.child@) + self.origin.image() + terms_image(self.statement@, self.audience@)
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<BirthFields> {
        match parse_fixed(bytes, 10, 16) {
            None => None,
            Some((child, rest)) =>
            match OriginRecord::parse(rest) {
                None => None,
                Some((origin, rest)) =>
                match parse_terms(rest) {
                    None => None,
                    Some((statement, audience)) => Some(BirthFields::Forked { child, origin, statement, audience }),
                },
            },
        }
    }

    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()), self.image().len() <= 297,
    {
        let terms = terms_image(self.statement@, self.audience@);
        let after_child = self.origin.image() + terms;
        assert(self.image() =~= bytes_spec(10, self.child@) + after_child);
        assert(self.child@.len() == 16 && self.statement@.len() == 32 && self.audience@.len() == 32);
        lemma_fixed_read(10, self.child@, after_child);
        self.origin.read_back(terms);
        terms_read(self.statement@, self.audience@);
        submessage::appended(10, self.child@, after_child);
    }
}

impl BirthRecord {
    pub open spec fn fields(self) -> BirthFields {
        match self {
            Self::Created(created) => created.fields(),
            Self::Forked(fork) => fork.fields(),
        }
    }

    pub open spec fn image(self) -> Seq<u8> {
        match self {
            Self::Created(created) => bytes_spec(10, created.image()),
            Self::Forked(fork) => bytes_spec(18, fork.image()),
        }
    }

    pub open spec fn parse(bytes: Seq<u8>) -> Option<BirthFields> {
        if starts(bytes, 10) {
            match parse_bytes(bytes, 10) {
                None => None,
                Some((created, rest)) => if rest.len() == 0 { CreatedRecord::parse(created) } else { None },
            }
        } else {
            match parse_bytes(bytes, 18) {
                None => None,
                Some((fork, rest)) => if rest.len() == 0 { ForkedRecord::parse(fork) } else { None },
            }
        }
    }

    /// The image of a record reads back as its fields.
    pub proof fn read_back(self)
        ensures Self::parse(self.image()) == Some(self.fields()),
    {
        let end = Seq::<u8>::empty();
        assert(self.image() + end =~= self.image());
        match self {
            Self::Created(created) => {
                created.read_back();
                lemma_bytes_read(10, created.image(), end);
            },
            Self::Forked(fork) => {
                fork.read_back();
                lemma_bytes_read(18, fork.image(), end);
            },
        }
    }

    /// Records with the same bytes have the same fields.
    pub proof fn injective(a: Self, b: Self)
        requires a.image() == b.image(),
        ensures a.fields() == b.fields(),
    {
        a.read_back();
        b.read_back();
    }

    /// Records that say the same have the same bytes.
    pub proof fn one_image(a: Self, b: Self)
        requires a.fields() == b.fields(),
        ensures a.image() == b.image(),
    {
        if let (Self::Forked(x), Self::Forked(y)) = (a, b) {
            match (x.origin, y.origin) {
                (OriginRecord::Branch(p), OriginRecord::Branch(q)) => { assert(p.image() == q.image()); },
                (OriginRecord::Loss(p), OriginRecord::Loss(q)) => {
                    assert(p.start_image() == q.start_image());
                    assert(p.image() == q.image());
                },
                _ => {},
            }
        }
    }
}

impl BirthFields {
    /// Whether a birth may say this. The creator's statement is set, no child continues its own history, and an imported root
    /// has one unfiltered predecessor at a nonempty cut of the database that was lost.
    pub open spec fn admitted(self) -> bool {
        match self {
            Self::Created { statement, .. } => !unset(statement),
            Self::Forked { child, origin, statement, .. } => !unset(statement) && match origin {
                OriginFields::Branch(point) => point.0 != child,
                OriginFields::Loss((lost, None, None)) => lost != child,
                OriginFields::Loss((_, None, Some(_))) => false,
                OriginFields::Loss((lost, Some(point), None)) => lost != child && point.0 != child,
                OriginFields::Loss((lost, Some(point), Some(root))) =>
                    !unset(root) && point.1 > 0 && point.0 == lost && lost != child,
            },
        }
    }
}

pub open spec fn point_said(point: ForkPoint, fields: PointFields) -> bool {
    &&& point.cut.basis.database.0@ == fields.0
    &&& point.cut.basis.version.0 == fields.1
    &&& point.cut.system_time.0 == fields.2
}

/// The origin that these fields name. The root of an import stands beside it.
pub open spec fn origin_said(origin: ForkOrigin, fields: OriginFields) -> bool {
    match (origin, fields) {
        (ForkOrigin::Branch { from }, OriginFields::Branch(point)) => from.database.0@ == point.0 && from.version.0 == point.1,
        (ForkOrigin::SucceedsLoss { lost, start }, OriginFields::Loss((source, at, _))) => lost.0@ == source
            && match (start, at) {
                (LossStart::Empty, None) => true,
                (LossStart::At(from), Some(point)) => point_said(from, point),
                _ => false,
            },
        _ => false,
    }
}

pub open spec fn root_said(fields: OriginFields) -> Option<Seq<u8>> {
    match fields {
        OriginFields::Branch(_) => None,
        OriginFields::Loss((_, _, root)) => root,
    }
}

pub open spec fn fork_said(fork: ForkedBirth, child: Seq<u8>, origin: OriginFields) -> bool {
    &&& exists|named: DatabaseId| #[trigger] fork.bears(named) && named.0@ == child
    &&& exists|from: ForkOrigin| #[trigger] fork.comes_from(from) && origin_said(from, origin)
    &&& root_said(origin) == (match fork.import() { Some(cut) => Some(cut.identity().0), None => None })
}

/// These fields say all that the birth says, and nothing else.
pub open spec fn said(birth: Birth, fields: BirthFields) -> bool {
    match (birth, fields) {
        (Birth::Created { database, writer_epoch, terms },
            BirthFields::Created { database: named, writer_epoch: epoch, statement, audience }) => {
            &&& database.0@ == named
            &&& writer_epoch.0 == epoch
            &&& terms.statement.view() == statement
            &&& terms.audience.view() == audience
        },
        (Birth::Forked(fork), BirthFields::Forked { child, origin, statement, audience }) => {
            &&& fork_said(fork, child, origin)
            &&& fork.signs().statement.view() == statement
            &&& fork.signs().audience.view() == audience
        },
        _ => false,
    }
}

/// `bytes` are the image of `birth`.
pub open spec fn imaged(birth: Birth, bytes: Seq<u8>) -> bool {
    exists|record: BirthRecord| #[trigger] said(birth, record.fields()) && bytes == record.image()
}

/// Whether an origin leads to the history of `child` shows in the bytes of the names.
pub proof fn continues_by_name(origin: ForkOrigin, child: DatabaseId)
    ensures origin.continues(child) == {
        ||| origin matches ForkOrigin::SucceedsLoss { lost, .. } && lost.0@ == child.0@
        ||| origin.cut_at() matches Some(point) && point.cut.basis.database.0@ == child.0@
    },
{
    if let ForkOrigin::SucceedsLoss { lost, .. } = origin {
        if lost.0@ == child.0@ { assert(lost.0 =~= child.0); }
    }
    if let Some(point) = origin.cut_at() {
        if point.cut.basis.database.0@ == child.0@ { assert(point.cut.basis.database.0 =~= child.0); }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BranchRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(29);
        put_bytes(&mut out, 10, &self.database);
        put_number(&mut out, 16, self.version);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    pub(super) fn decode(bytes: &[u8]) -> std::result::Result<Self, FieldError> {
        let (database, rest) = take_fixed::<16>(bytes, 10)?;
        let (version, rest) = take_number(rest, 16)?;
        end(rest)?;
        let out = Self { database, version };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PointRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(92);
        put_bytes(&mut out, 10, &self.database);
        put_number(&mut out, 16, self.version);
        put_signed(&mut out, 24, self.time);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    fn decode(bytes: &[u8]) -> std::result::Result<Self, FieldError> {
        let (database, rest) = take_fixed::<16>(bytes, 10)?;
        let (version, rest) = take_number(rest, 16)?;
        let (time, rest) = take_signed(rest, 24)?;
        end(rest)?;
        let out = Self { database, version, time };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures point_said(point, out.fields())))]
    fn of(point: ForkPoint) -> Self {
        Self {
            database: point.cut.basis.database.0, version: point.cut.basis.version.0, time: point.cut.system_time.0,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures point_said(out, self.fields())))]
    fn point(self) -> ForkPoint {
        ForkPoint {
            cut: TimedCut { basis: Cut::new(self.database, self.version), system_time: Timestamp(self.time) },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LossRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(173);
        put_bytes(&mut out, 10, &self.lost);
        match &self.at {
            None => {
                let empty: [u8; 0] = [];
                #[cfg(verus_keep_ghost)]
                proof! { assert(empty@ =~= Seq::<u8>::empty()); }
                put_bytes(&mut out, 18, &empty);
            }
            Some(point) => put_bytes(&mut out, 26, point.encode().as_slice()),
        }
        if let Some(root) = &self.imported_root { put_bytes(&mut out, 34, root); }
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(25))]
    fn decode(bytes: &[u8]) -> std::result::Result<Self, FieldError> {
        let (lost, rest) = take_fixed::<16>(bytes, 10)?;
        let (at, rest) = if has(rest, 18) {
            let (_empty, rest) = take_fixed::<0>(rest, 18)?;
            #[cfg(verus_keep_ghost)]
            proof! { assert(_empty@ =~= Seq::<u8>::empty()); }
            (None, rest)
        } else {
            let (point, rest) = take_bytes(rest, 26)?;
            (Some(PointRecord::decode(point)?), rest)
        };
        let (imported_root, rest) = if has(rest, 34) {
            let (digest, rest) = take_fixed::<32>(rest, 34)?;
            (Some(digest), rest)
        } else {
            (None, rest)
        };
        end(rest)?;
        let out = Self { lost, at, imported_root };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CreatedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(135);
        put_bytes(&mut out, 10, &self.database);
        put_number(&mut out, 16, self.writer_epoch);
        put_bytes(&mut out, 34, &self.statement);
        put_bytes(&mut out, 42, &self.audience);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(25))]
    fn decode(bytes: &[u8]) -> std::result::Result<Self, FieldError> {
        let (database, rest) = take_fixed::<16>(bytes, 10)?;
        let (writer_epoch, rest) = take_number(rest, 16)?;
        let (statement, rest) = take_fixed::<32>(rest, 34)?;
        let (audience, rest) = take_fixed::<32>(rest, 42)?;
        end(rest)?;
        let out = Self { database, writer_epoch, statement, audience };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl OriginRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((origin, rest)) ==>
            bytes@ == origin.image() + rest@ && Self::parse(bytes@) == Some((origin.fields(), rest@)),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    fn decode(bytes: &[u8]) -> std::result::Result<(Self, &[u8]), FieldError> {
        if has(bytes, 18) {
            let (point, rest) = take_bytes(bytes, 18)?;
            Ok((Self::Branch(BranchRecord::decode(point)?), rest))
        } else {
            let (loss, rest) = take_bytes(bytes, 26)?;
            Ok((Self::Loss(LossRecord::decode(loss)?), rest))
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(297);
        put_bytes(&mut out, 10, &self.child);
        match &self.origin {
            OriginRecord::Branch(point) => put_bytes(&mut out, 18, point.encode().as_slice()),
            OriginRecord::Loss(loss) => put_bytes(&mut out, 26, loss.encode().as_slice()),
        }
        put_bytes(&mut out, 34, &self.statement);
        put_bytes(&mut out, 42, &self.audience);
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
    fn decode(bytes: &[u8]) -> std::result::Result<Self, FieldError> {
        let (child, rest) = take_fixed::<16>(bytes, 10)?;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost r1 = rest@; }
        let (origin, rest) = OriginRecord::decode(rest)?;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost r2 = rest@; }
        let (statement, rest) = take_fixed::<32>(rest, 34)?;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost r3 = rest@; }
        let (audience, rest) = take_fixed::<32>(rest, 42)?;
        end(rest)?;
        let out = Self { child, origin, statement, audience };
        #[cfg(verus_keep_ghost)]
        proof! {
            forked_decode_ok(out, child, origin, statement, audience, bytes@, r1, r2, r3, rest@);
        }
        Ok(out)
    }

    /// The fork that the record names, or the reason why no birth is one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == self.fields().admitted(),
        out matches Ok(fork) ==> said(Birth::Forked(fork), self.fields()),
    ))]
    fn fork(self) -> Result<ForkedBirth> {
        let Some(statement) = BirthStatement::new(self.statement) else { return Err(super::unset_statement()); };
        let terms = BirthTerms { statement, audience: AudienceDigest::new(self.audience) };
        let child = DatabaseId(self.child);
        let origin = match self.origin {
            OriginRecord::Branch(point) => ForkOrigin::Branch { from: Cut::new(point.database, point.version) },
            OriginRecord::Loss(loss) => {
                let lost = DatabaseId(loss.lost);
                let start = match loss.at {
                    None => LossStart::Empty,
                    Some(point) => LossStart::At(point.point()),
                };
                if let Some(root) = loss.imported_root {
                    let LossStart::At(point) = start else { return Err(super::unfit_import()); };
                    return ForkedBirth::imported(child, lost, point, root, terms);
                }
                ForkOrigin::SucceedsLoss { lost, start }
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(origin_said(origin, self.origin.fields()));
            continues_by_name(origin, child);
        }
        ForkedBirth::new(child, origin, terms)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl BirthRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.image()))]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        match self {
            Self::Created(created) => put_bytes(&mut out, 10, created.encode().as_slice()),
            Self::Forked(fork) => put_bytes(&mut out, 18, fork.encode().as_slice()),
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(out@ =~= self.image()); }
        out
    }

    /// Exactly the bytes that `encode` writes, and no others.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(record) ==> record.image() == bytes@ && Self::parse(bytes@) == Some(record.fields()),
        out is Err ==> Self::parse(bytes@) is None,
    ))]
    #[cfg_attr(verus_keep_ghost, verifier::rlimit(25))]
    pub fn decode(bytes: &[u8]) -> std::result::Result<Self, FieldError> {
        let out = if has(bytes, 10) {
            let (created, rest) = take_bytes(bytes, 10)?;
            end(rest)?;
            Self::Created(CreatedRecord::decode(created)?)
        } else {
            let (fork, rest) = take_bytes(bytes, 18)?;
            end(rest)?;
            Self::Forked(ForkedRecord::decode(fork)?)
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(out.image() =~= bytes@); }
        Ok(out)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures said(birth, out.fields())))]
    fn of(birth: Birth) -> Self {
        match birth {
            Birth::Created { database, writer_epoch, terms } => Self::Created(CreatedRecord {
                database: database.0, writer_epoch: writer_epoch.0,
                statement: terms.statement.bytes(), audience: terms.audience.bytes(),
            }),
            Birth::Forked(fork) => {
                let (child, from, terms) = (fork.child(), fork.origin(), fork.terms());
                let origin = match from {
                    ForkOrigin::Branch { from } => OriginRecord::Branch(BranchRecord { database: from.database.0, version: from.version.0 }),
                    ForkOrigin::SucceedsLoss { lost, start } => OriginRecord::Loss(LossRecord {
                        lost: lost.0,
                        at: match start { LossStart::Empty => None, LossStart::At(point) => Some(PointRecord::of(point)) },
                        imported_root: fork.imported_root(),
                    }),
                };
                #[cfg(verus_keep_ghost)]
                proof! {
                    fork.a_branch_imports_nothing(from);
                    assert(fork.bears(child) && fork.comes_from(from) && origin_said(from, origin.fields()));
                }
                Self::Forked(ForkedRecord {
                    child: child.0, origin, statement: terms.statement.bytes(), audience: terms.audience.bytes(),
                })
            }
        }
    }

    /// The birth that the record names, or the reason why there is none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == self.fields().admitted(),
        out matches Ok(birth) ==> said(birth, self.fields()),
    ))]
    fn birth(self) -> Result<Birth> {
        match self {
            Self::Created(created) => {
                let Some(statement) = BirthStatement::new(created.statement) else { return Err(super::unset_statement()); };
                Ok(Birth::Created {
                    database: DatabaseId(created.database), writer_epoch: WriterEpoch(created.writer_epoch), 
                    terms: BirthTerms { statement, audience: AudienceDigest::new(created.audience) },
                })
            }
            Self::Forked(fork) => match fork.fork() {
                Ok(fork) => Ok(Birth::Forked(fork)),
                Err(refusal) => Err(refusal),
            },
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Birth {
    /// The one image of this birth.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures imaged(self, out@)))]
    pub fn canonical_bytes(self) -> Vec<u8> {
        let record = BirthRecord::of(self);
        #[cfg(verus_keep_ghost)]
        proof! { assert(said(self, record.fields())); }
        record.encode()
    }

    /// The birth whose image is exactly `bytes`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(birth) ==> imaged(birth, bytes@),
        out is Err ==> forall|record: BirthRecord| record.fields().admitted() ==> #[trigger] record.image() != bytes@,
    ))]
    pub fn from_canonical_bytes(bytes: &[u8]) -> Result<Self> {
        let record = match BirthRecord::decode(bytes) {
            Ok(record) => record,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|other: BirthRecord| other.fields().admitted()
                        implies #[trigger] other.image() != bytes@ by { other.read_back(); }
                }
                return Err(super::unread_birth(error));
            }
        };
        let birth = record.birth();
        #[cfg(verus_keep_ghost)]
        proof! {
            if birth is Err {
                assert forall|other: BirthRecord| other.fields().admitted() implies #[trigger] other.image() != bytes@ by {
                    if other.image() == bytes@ { BirthRecord::injective(other, record); }
                }
            } else {
                assert(said(birth->Ok_0, record.fields()));
            }
        }
        birth
    }
}
