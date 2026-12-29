//! Where a frame stands on its database's version line, and the address that its unit and its associated data bind.
//!
//! An address never names the frame's log position. So it has to tell any two frames of one database apart by itself: the
//! ordinals of two streams differ, and on one line two positions have two versions. The Verus area is `signed_header`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Lsn;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Result;

use super::version_line;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The stream a frame belongs to (SHARD-v1 §1, V9).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FrameStream {
    /// Home's stream, whose authority is the writer epoch its entry carries: the only stream at N = 1.
    Home,
    /// Another shard's stream, with the `(shard, epoch, home epoch)` its grant named.
    Shard { shard: std::num::NonZeroU32, epoch: u64, home_epoch: u64 },
    /// The placement-control stream of a home prepared for a split.
    Control,
}

/// Where a frame sits on its database's version line (SHARD-v1 §3 step 4, §11 F2): its stream, its version as an
/// offset from its own log position, and its ordinal among its stream's frames at that version.
/// The header elides each one while it holds its N = 1 value, so a database that never split writes none.
///
/// The offset is signed. In aligned mode it is the stream's constant `d ≥ 0`. In stage 1 home appends every shard's
/// frames to its one log in arrival order, and versions increase only along each stream (V1), so a frame granted early
/// and appended late lands above its version and its offset is negative.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FrameCoordinates {
    pub stream: FrameStream,
    /// `version − lsn`.
    pub offset: i64,
    pub ordinal: u32,
}

/// What a frame's associated data and its keyring unit name bind besides its database (SHARD-v1 §3 step 4, §11 F3).
/// It never names the frame's log position.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct FrameAddress {
    pub stream: u32,
    pub version: Version,
    pub ordinal: u32,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether two frames belong to one stream. The epochs say who wrote a frame, not which stream it is on.
pub open spec fn one_stream(one: FrameStream, other: FrameStream) -> bool {
    match (one, other) {
        (FrameStream::Home, FrameStream::Home) => true,
        (FrameStream::Control, FrameStream::Control) => true,
        (FrameStream::Shard { shard: a, .. }, FrameStream::Shard { shard: b, .. }) => a@ == b@,
        _ => false,
    }
}

/// Whether a stream bears a number that no other stream has. A shard may not bear the reserved number of the control stream.
pub open spec fn has_own_number(stream: FrameStream) -> bool {
    stream matches FrameStream::Shard { shard, .. } ==> shard@ != u32::MAX
}

/// Distinct streams have distinct ordinals.
pub open spec fn numbers_apart(one: FrameStream, first: u32, other: FrameStream, second: u32) -> bool {
    has_own_number(one) && has_own_number(other) ==> (first == second <==> one_stream(one, other))
}

pub closed spec fn number(stream: FrameStream) -> u32 {
    match stream {
        FrameStream::Home => 0,
        FrameStream::Control => u32::MAX,
        FrameStream::Shard { shard, .. } => shard@,
    }
}

pub proof fn streams_have_their_numbers(one: FrameStream, other: FrameStream)
    ensures numbers_apart(one, number(one), other, number(other)),
{
    broadcast use vstd::std_specs::nonzero::axiom_nonzero_is_not_zero;
    if let FrameStream::Shard { shard, .. } = one { assert(shard@ != 0); }
    if let FrameStream::Shard { shard, .. } = other { assert(shard@ != 0); }
}

impl FrameCoordinates {
    /// Home's only stream while no shard was split from it, on a line that never runs behind the log.
    pub open spec fn one_line(self) -> bool {
        self.stream is Home && self.ordinal == 0 && self.offset >= 0
    }
}

} // verus!

// Cargo Verus does not know Logkeeper's positions, so what a contract says of them holds in the areas.
#[cfg(verus_keep_ghost)]
verus! {

impl FrameCoordinates {
    /// Whether the frame at log position `at` has a version, which is then `at + offset`.
    pub open spec fn versioned(self, at: Lsn) -> bool {
        0 <= at.0 + self.offset <= u64::MAX
    }

    pub open spec fn names(self, at: Lsn, address: FrameAddress) -> bool {
        &&& address.stream == number(self.stream)
        &&& address.version.0 == at.0 + self.offset
        &&& address.ordinal == self.ordinal
    }
}

} // verus!

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default stream.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for FrameStream {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Home))]
    fn default() -> Self { Self::Home }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for FrameCoordinates {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stream is Home, out.offset == 0, out.ordinal == 0,
    ))]
    fn default() -> Self { Self::aligned(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameStream {
    /// The reserved stream ordinal of placement control, outside the shard ID space.
    pub const CONTROL_ORDINAL: u32 = u32::MAX;

    /// The stream's ordinal in a frame address.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == number(self),
        forall|other: FrameStream| #[trigger] numbers_apart(self, out, other, number(other)),
    ))]
    pub fn ordinal(self) -> u32 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: FrameStream| #[trigger] numbers_apart(self, number(self), other, number(other)) by {
                streams_have_their_numbers(self, other);
            }
        }
        match self {
            Self::Home => 0,
            Self::Control => Self::CONTROL_ORDINAL,
            Self::Shard { shard, .. } => shard.get(),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameCoordinates {
    /// Home's frame in a stream whose versions are the log positions plus `offset`: in that aligned stream every frame
    /// has a version of its own, so its ordinal is 0.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stream is Home, out.ordinal == 0, out.offset == offset,
    ))]
    pub fn aligned(offset: i64) -> Self {
        Self { stream: FrameStream::Home, offset, ordinal: 0 }
    }

    /// The coordinates that a one-stream replay can use as its own alignment.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == self.one_line(),
        out matches Ok(line) ==> line == self,
    ))]
    pub fn require_aligned(self) -> Result<Self> {
        if self.offset >= 0 && self.ordinal == 0 && matches!(self.stream, FrameStream::Home) {
            return Ok(self);
        }
        Err(super::unsupported_stream(self))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameCoordinates {
    /// Home's alignment at an authenticated predecessor cut: the line on which the log position `at` holds `version`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (0 <= version.0 - at.0 <= i64::MAX),
        out matches Ok(line) ==> line.one_line() && at.0 + line.offset == version.0,
    ))]
    pub fn aligned_at(at: Lsn, version: Version) -> Result<Self> {
        match version_line::alignment(at.0, version.0) {
            Some(offset) => Ok(Self::aligned(offset)),
            None => Err(super::unaligned_cut()),
        }
    }

    /// The version of the frame at its log position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == self.versioned(at),
        out matches Ok(version) ==> version.0 == at.0 + self.offset,
    ))]
    pub fn version(&self, at: Lsn) -> Result<Version> {
        match version_line::version(at.0, self.offset) {
            Some(version) => Ok(Version(version)),
            None => Err(super::unmapped_version()),
        }
    }

    /// The log position of a version at this frame's offset.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == (0 <= version.0 - self.offset <= u64::MAX),
        out matches Some(at) ==> at.0 + self.offset == version.0,
    ))]
    pub fn lsn(&self, version: Version) -> Option<Lsn> {
        match version_line::position(version.0, self.offset) {
            Some(at) => Some(Lsn(at)),
            None => None,
        }
    }

    /// Does this frame name a strictly earlier cut at the supplied version?
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (publication.0 <= through.0 || self.versioned(through)),
        out matches Ok(earlier) ==> earlier == (through.0 < publication.0 && through.0 + self.offset == frontier.0),
    ))]
    pub fn earlier_cut(&self, publication: Lsn, through: Lsn, frontier: Version) -> Result<bool> {
        match version_line::earlier_cut(publication.0, through.0, frontier.0, self.offset) {
            Some(earlier) => Ok(earlier),
            None => Err(super::unmapped_version()),
        }
    }

    /// The log position of a version that a record of this stream holds.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (0 <= version.0 - self.offset <= u64::MAX),
        out matches Ok(at) ==> at.0 + self.offset == version.0,
    ))]
    pub fn own_lsn(&self, version: Version) -> Result<Lsn> {
        match self.lsn(version) {
            Some(at) => Ok(at),
            None => Err(super::unheld_version()),
        }
    }

    /// Refuses a record whose version is not the one that this line has at its log position.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (at.0 + self.offset == version.0),
    ))]
    pub fn check_aligned(&self, at: Lsn, version: Version) -> Result<()> {
        match self.version(at) {
            Ok(held) if held.0 == version.0 => Ok(()),
            _ => Err(super::misaligned(at, version, self.offset)),
        }
    }

    /// What the frame at its log position binds besides its database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (self.versioned(at) && has_own_number(self.stream)),
        out matches Ok(address) ==> self.names(at, address),
    ))]
    pub fn address(&self, at: Lsn) -> Result<FrameAddress> {
        let Ok(version) = self.version(at) else { return Err(super::malformed()); };
        match self.stream {
            FrameStream::Shard { shard, .. } if shard.get() == FrameStream::CONTROL_ORDINAL => Err(super::malformed()),
            stream => Ok(FrameAddress { stream: stream.ordinal(), version, ordinal: self.ordinal }),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameAddress {
    /// Home's frame at `at` on a line whose versions are its log positions, as in a new database. The log of a child begins at
    /// one and its versions above those that it inherits, so the birth of a child takes its address from its root.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|line: FrameCoordinates| line.one_line() && line.offset == 0 ==> #[trigger] line.names(at, out),
    ))]
    pub fn birth(at: Lsn) -> Self {
        Self { stream: FrameStream::Home.ordinal(), version: Version(at.0), ordinal: 0 }
    }
}
