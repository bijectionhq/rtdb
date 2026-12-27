//! Every RPC that answers with a typed refusal, and what it can do to durable state.
//!
//! The effect of a refusal follows from this table. The match names every verb, so a new one is classified where it is added.
//! The Verus area `refusal_effect` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Verb {
    ReadFences,
    OwnerCounterPage,
    ObserveTransitions,
    ReadGlobalGenerations,
    SubscribeGlobalChanges,
    ListFenceEnrollments,
    SwapFenceLineage,
    ReadFenceActor,
    Read,
    PlanJoinOrder,
    ReadIndex,
    FamilyRelayCapabilities,
    FamilyScan,
    FamilyMemberPage,
    DescendantBindingProbe,
    WatchIndexCoverage,
    Place,
    PlaceCensus,
    Submit,
    AdmitPublicationPart,
    Publish,
    PublishPages,
    Abandon,
    Changes,
    SealedChanges,
    SealedRead,
    LookupReactionLane,
    LookupReactionLayout,
    PendingRowDues,
    ReactionDebt,
    PinFeed,
    ReleaseFeedPin,
    ReadPinRegister,
    Handoff,
    EraseStatus,
    ReadRecoveryCertificate,
    RetainedFootprint,
    RestorableFloors,
    RetainedFloor,
    RaiseFloor,
    LogicalCensus,
    Capabilities,
    ReadCellRecovery,
    ReadSurvivingRecoveryCertificate,
    FenceRegionLoss,
    ImportRegionLoss,
    RecordDestroyedRegion,
    ReleaseRegionImport,
    SetCellAccount,
    GetCellAccount,
    ListCellAccounts,
    ResolveFenceActor,
    RebuildFenceRegisters,
    ReadFenceRebuild,
    DisposeFenceRebuildMember,
    WatchSession,
    Heads,
    SealsAfter,
    RestoreChain,
    ForkFilterOpening,
    GrantRoots,
    RotateGrantRoot,
    FeedPosition,
    PoolWatch,
    PoolHeadReplay,
    ArmedDeadlines,
    PendingOwnerCounterWakes,
    FiredDeadlines,
    ServingScope,
    WriterContinuation,
    Route,
    DatabaseEnd,
    ForkAttachable,
    RetirePool,
    RouteChanges,
    RouteSnapshot,
    PoolEnvelope,
    ConfirmScopes,
    Create,
    Drop,
    Fork,
    DiscardFork,
    Attach,
    Restore,
    SealTerminal,
    Suspend,
    ReadSuspension,
    ListForks,
    Resume,
    ReadLossHolds,
    DecideLossHolds,
    CreateInstallation,
    DeleteInstallation,
    ReadGrantRoots,
    RegisterGrantRoot,
    RemoveGrantRoot,
    WidenGrantRoot,
    RevokePrincipal,
}

/// What a verb can do to durable state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Work {
    Reads,
    Changes,
    /// A write under the retry key of the caller. The effect of its refusal covers every attempt under that key, so only a
    /// writer that compared the receipt of the key can answer NOT_APPLIED.
    ChangesUnderKey,
    /// A lifecycle order, which its caller repeats under a retry key, an id or a name of its own. Only a process that knows that
    /// no attempt of the order was ever recorded can answer NOT_APPLIED, before and after the hand-off.
    ChangesByOrder,
}

#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns work(verb)))]
pub(crate) fn work(verb: Verb) -> Work {
    match verb {
        Verb::Submit | Verb::Publish | Verb::PublishPages => Work::ChangesUnderKey,
        Verb::SwapFenceLineage | Verb::AdmitPublicationPart | Verb::Abandon | Verb::PinFeed | Verb::ReleaseFeedPin
        | Verb::Handoff | Verb::RaiseFloor | Verb::FenceRegionLoss | Verb::ImportRegionLoss
        | Verb::RecordDestroyedRegion | Verb::ReleaseRegionImport | Verb::SetCellAccount | Verb::RebuildFenceRegisters
        | Verb::DisposeFenceRebuildMember | Verb::RotateGrantRoot | Verb::DecideLossHolds
        | Verb::RegisterGrantRoot | Verb::RemoveGrantRoot | Verb::WidenGrantRoot | Verb::RevokePrincipal => Work::Changes,
        Verb::RetirePool | Verb::Create | Verb::Drop | Verb::Fork | Verb::DiscardFork | Verb::Attach | Verb::Restore
        | Verb::SealTerminal | Verb::Suspend | Verb::Resume | Verb::CreateInstallation
        | Verb::DeleteInstallation => Work::ChangesByOrder,
        Verb::ReadFences | Verb::OwnerCounterPage | Verb::ReadGlobalGenerations | Verb::ObserveTransitions | Verb::SubscribeGlobalChanges
        | Verb::ListFenceEnrollments | Verb::ReadFenceActor | Verb::Read | Verb::PlanJoinOrder | Verb::ReadIndex
        | Verb::FamilyRelayCapabilities | Verb::FamilyScan | Verb::FamilyMemberPage | Verb::DescendantBindingProbe
        | Verb::WatchIndexCoverage | Verb::Place | Verb::PlaceCensus | Verb::Changes | Verb::SealedChanges
        | Verb::SealedRead | Verb::LookupReactionLane | Verb::LookupReactionLayout | Verb::PendingRowDues
        | Verb::ReactionDebt | Verb::ReadPinRegister | Verb::EraseStatus | Verb::ReadRecoveryCertificate
        | Verb::RetainedFootprint | Verb::RestorableFloors | Verb::RetainedFloor | Verb::LogicalCensus
        | Verb::Capabilities | Verb::ReadCellRecovery | Verb::ReadSurvivingRecoveryCertificate | Verb::GetCellAccount
        | Verb::ListCellAccounts | Verb::ResolveFenceActor | Verb::ReadFenceRebuild | Verb::WatchSession
        | Verb::Heads | Verb::SealsAfter | Verb::RestoreChain | Verb::ForkFilterOpening | Verb::GrantRoots
        | Verb::FeedPosition | Verb::PoolWatch | Verb::PoolHeadReplay | Verb::ArmedDeadlines
        | Verb::PendingOwnerCounterWakes | Verb::FiredDeadlines | Verb::ServingScope | Verb::WriterContinuation
        | Verb::Route | Verb::DatabaseEnd | Verb::ForkAttachable | Verb::RouteChanges | Verb::RouteSnapshot | Verb::PoolEnvelope | Verb::ConfirmScopes
        | Verb::ReadSuspension | Verb::ListForks | Verb::ReadLossHolds | Verb::ReadGrantRoots => Work::Reads,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesUnderKey)))]
pub(crate) fn is_keyed_write(verb: Verb) -> bool {
    match work(verb) {
        Work::ChangesUnderKey => true,
        Work::Reads | Work::Changes | Work::ChangesByOrder => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesByOrder)))]
pub(crate) fn is_order(verb: Verb) -> bool {
    match work(verb) {
        Work::ChangesByOrder => true,
        Work::Reads | Work::Changes | Work::ChangesUnderKey => false,
    }
}

/// Whether the refusal of an order leaves open what an earlier attempt did. `settled`: no attempt of the order was ever
/// recorded, or its recorded decision is that it did nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesByOrder && !settled)))]
pub(crate) fn order_is_open(verb: Verb, settled: bool) -> bool {
    is_order(verb) && !settled
}

/// Whether a caller sends the verb again as the same write or order, so that a refusal speaks of every attempt at it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesUnderKey || work(verb) is ChangesByOrder)))]
pub(crate) fn is_repeatable(verb: Verb) -> bool {
    is_keyed_write(verb) || is_order(verb)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(work(verb) is Reads)))]
pub(crate) fn is_mutating(verb: Verb) -> bool {
    match work(verb) {
        Work::Changes | Work::ChangesUnderKey | Work::ChangesByOrder => true,
        Work::Reads => false,
    }
}
