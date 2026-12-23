//! What a caller must hold before a call opens the writer of a database.
//!
//! The Verus area `writer_access` proves over the verb table that every call that changes state asks for a grant that lets
//! it, and that nothing passes the first check without its grant.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::protocol::Verb;

/// A call that opens the writer of its database.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum WriterVerb {
    /// `binds_unit` says that the key is the address of a unit binding that the caller may write.
    Place { binds_unit: bool },
    AdmitPublicationPart,
    Publish,
    PublishPages,
    Abandon,
    PinFeed,
    ReleaseFeedPin,
    ReadPinRegister,
    Handoff,
    /// `at_epoch` says that the request names a writer epoch.
    EraseStatus { at_epoch: bool },
    RaiseFloor,
    SwapFenceLineage,
    /// `writes` says that the first submit of the session does more than erase.
    Submit { writes: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Grant {
    Read,
    Write,
    HandoffWriter,
    Erase,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) struct Needs {
    pub(super) grant: Grant,
    /// The answer tells of the whole database, so a caller that sees only some labels gets none.
    pub(super) whole: bool,
    /// The call wakes a suspended database at once.
    pub(super) wakes: bool,
}

/// What the first check of a data call answers. It knows only the request and the caller.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum Entry {
    Admitted,
    LacksRight,
    NeedsName,
    AnotherPool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn wire(call: WriterVerb) -> Verb {
    match call {
        WriterVerb::Place { .. } => Verb::Place,
        WriterVerb::AdmitPublicationPart => Verb::AdmitPublicationPart,
        WriterVerb::Publish => Verb::Publish,
        WriterVerb::PublishPages => Verb::PublishPages,
        WriterVerb::Abandon => Verb::Abandon,
        WriterVerb::PinFeed => Verb::PinFeed,
        WriterVerb::ReleaseFeedPin => Verb::ReleaseFeedPin,
        WriterVerb::ReadPinRegister => Verb::ReadPinRegister,
        WriterVerb::Handoff => Verb::Handoff,
        WriterVerb::EraseStatus { .. } => Verb::EraseStatus,
        WriterVerb::RaiseFloor => Verb::RaiseFloor,
        WriterVerb::SwapFenceLineage => Verb::SwapFenceLineage,
        WriterVerb::Submit { .. } => Verb::Submit,
    }
}

pub(super) open spec fn asked(call: WriterVerb) -> Needs {
    match call {
        WriterVerb::Place { binds_unit } =>
            Needs { grant: if binds_unit { Grant::Write } else { Grant::Read }, whole: false, wakes: false },
        WriterVerb::AdmitPublicationPart | WriterVerb::Publish | WriterVerb::PublishPages | WriterVerb::Abandon
        | WriterVerb::RaiseFloor | WriterVerb::SwapFenceLineage =>
            Needs { grant: Grant::Write, whole: false, wakes: false },
        WriterVerb::PinFeed | WriterVerb::ReleaseFeedPin | WriterVerb::ReadPinRegister =>
            Needs { grant: Grant::Write, whole: true, wakes: false },
        WriterVerb::Handoff => Needs { grant: Grant::HandoffWriter, whole: true, wakes: false },
        WriterVerb::EraseStatus { at_epoch } => Needs { grant: Grant::Erase, whole: false, wakes: !at_epoch },
        WriterVerb::Submit { writes } =>
            Needs { grant: if writes { Grant::Write } else { Grant::Erase }, whole: false, wakes: false },
    }
}

} // verus!

/// The verb whose policy gives the effect of a refusal of `call`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == wire(call)))]
pub(super) fn verb_of(call: WriterVerb) -> Verb {
    match call {
        WriterVerb::Place { .. } => Verb::Place,
        WriterVerb::AdmitPublicationPart => Verb::AdmitPublicationPart,
        WriterVerb::Publish => Verb::Publish,
        WriterVerb::PublishPages => Verb::PublishPages,
        WriterVerb::Abandon => Verb::Abandon,
        WriterVerb::PinFeed => Verb::PinFeed,
        WriterVerb::ReleaseFeedPin => Verb::ReleaseFeedPin,
        WriterVerb::ReadPinRegister => Verb::ReadPinRegister,
        WriterVerb::Handoff => Verb::Handoff,
        WriterVerb::EraseStatus { .. } => Verb::EraseStatus,
        WriterVerb::RaiseFloor => Verb::RaiseFloor,
        WriterVerb::SwapFenceLineage => Verb::SwapFenceLineage,
        WriterVerb::Submit { .. } => Verb::Submit,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == asked(call)))]
pub(super) fn needs(call: WriterVerb) -> Needs {
    match call {
        WriterVerb::Place { binds_unit } =>
            Needs { grant: if binds_unit { Grant::Write } else { Grant::Read }, whole: false, wakes: false },
        WriterVerb::AdmitPublicationPart | WriterVerb::Publish | WriterVerb::PublishPages | WriterVerb::Abandon
        | WriterVerb::RaiseFloor | WriterVerb::SwapFenceLineage =>
            Needs { grant: Grant::Write, whole: false, wakes: false },
        // The pin register lists what every reader of the database holds.
        WriterVerb::PinFeed | WriterVerb::ReleaseFeedPin | WriterVerb::ReadPinRegister =>
            Needs { grant: Grant::Write, whole: true, wakes: false },
        WriterVerb::Handoff => Needs { grant: Grant::HandoffWriter, whole: true, wakes: false },
        // Under the authority of the database, the status wakes a suspended one for its erasure. A writer epoch asks the
        // writer that serves.
        WriterVerb::EraseStatus { at_epoch } => Needs { grant: Grant::Erase, whole: false, wakes: !at_epoch },
        // A session opens under one right. Each submit is then checked for all the rights that it asks.
        WriterVerb::Submit { writes } =>
            Needs { grant: if writes { Grant::Write } else { Grant::Erase }, whole: false, wakes: false },
    }
}

/// `named` is `None` outside pool ingress. There, it says whether the request names its database. `of_pool` says that no
/// capability of another pool came with the call.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admitted == (holds && (named matches Some(n) ==> n && of_pool)),
        out is LacksRight == !holds,
        out is NeedsName == (holds && named == Some(false)),
))]
pub(super) fn enter(holds: bool, named: Option<bool>, of_pool: bool) -> Entry {
    if !holds {
        return Entry::LacksRight;
    }
    match named {
        Some(false) => Entry::NeedsName,
        Some(true) => if of_pool { Entry::Admitted } else { Entry::AnotherPool },
        None => Entry::Admitted,
    }
}
