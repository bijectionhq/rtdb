//! Who stores for a database, how a write is announced, and which mark of a disposal ends the writer.
//!
//! Each file of a sealed family and each root is announced before its first byte, by a claim or by the admission of its name.
//! The disposal lists both, so nothing is stored that it does not find. What a relative of the database still writes or reads
//! waits for the later of the two marks. `verification/verus/unit_publication` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
use crate::unit_name::KeyFamily;

/// A permanent mark of a disposal, and the moment from which it may be written.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EndMark {
    /// Once the database goes and nobody can miss what its own writers still hold. A drop, an unborn child and an unsealed fork
    /// reach that before the final retirement is recorded, and a declared loss only with the decision about its retention holds.
    Writers,
    /// Once no relative can need the erases that the database issued: nothing is linked to it, nothing can be linked again, and
    /// nobody reads a patch of it, also no fork beside a declared loss. Until then its erase jobs go on, because its relatives
    /// read what they store, and its relatives write there too.
    Erases,
}

/// What stores for a database, by how it announces a write.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriterKind {
    /// A writer epoch or a worker under it. It claims each file.
    Epoch,
    /// A log record that names a file. It claims the file.
    LogTail,
    /// A rewrite. It claims each file.
    Rewrite,
    /// The staging of a protected payload. It records the custody first.
    StagedPayload,
    /// A birth or a checkpoint. The admission of the name of its root object announces it.
    Root,
    /// An erase job. It claims each patch and each file that it rewrites for a relative.
    EraseJob,
    /// An entry, a page, a puncture marker or the marker of a settled entry of the erase ledger. The admission of its name
    /// announces it. The writer of a relative records here which punctures its own log shows.
    EraseLedger,
    /// A progress record of an erase. The admission of its name announces it. The writer of a relative records here a root
    /// that owes an erase which is not retired.
    EraseProgress,
}

/// How a write to a family of names is announced.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Announcement {
    /// The sealer claims the name before its first byte.
    Claim,
    /// The admission of the name tells of this writer.
    Name(WriterKind),
    /// The family holds no unit and no root, so this protocol does not reach it. It holds wrapped keys, digests, ids and
    /// positions.
    Nothing,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A relative of the database still needs what this writer stores, after the database's own writers have ended.
pub open spec fn serves_relatives(kind: WriterKind) -> bool {
    kind is EraseJob || kind is EraseLedger || kind is EraseProgress
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriterKind {
    #[cfg(test)]
    pub(super) const ALL: [Self; 8] = [
        Self::Epoch, Self::LogTail, Self::Rewrite, Self::StagedPayload, Self::Root, Self::EraseJob, Self::EraseLedger, Self::EraseProgress,
    ];

    /// The mark that ends this kind.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Erases) == serves_relatives(self)))]
    pub fn ended_by(self) -> EndMark {
        match self {
            Self::Epoch | Self::LogTail | Self::Rewrite | Self::StagedPayload | Self::Root => EndMark::Writers,
            Self::EraseJob | Self::EraseLedger | Self::EraseProgress => EndMark::Erases,
        }
    }
}

/// How a write to a name of `family` is announced.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Claim) == (family is Object || family is CatalogPage || family is ErasurePatch || family is AdapterEvidence),
        (out is Nothing) == !(family.storage() is Unit || family is RootOfPositions),
        out matches Announcement::Name(kind) ==> {
            &&& (kind is Root) == (family is RootOfPositions)
            &&& (kind is EraseLedger) == (family is EraseLedger)
            &&& (kind is EraseProgress) == (family is EraseProgress)
        },
))]
pub(crate) fn announcement(family: KeyFamily) -> Announcement {
    match family {
        KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch | KeyFamily::AdapterEvidence => Announcement::Claim,
        KeyFamily::RootOfPositions => Announcement::Name(WriterKind::Root),
        KeyFamily::EraseLedger => Announcement::Name(WriterKind::EraseLedger),
        KeyFamily::EraseProgress => Announcement::Name(WriterKind::EraseProgress),
        KeyFamily::WrappedTokenKey | KeyFamily::HeldAnswer | KeyFamily::ManifestOfIds | KeyFamily::CollectionOfNames =>
            Announcement::Nothing,
    }
}
