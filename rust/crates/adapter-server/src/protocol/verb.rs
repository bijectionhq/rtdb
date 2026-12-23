//! RPCs whose refusal effects use the shared verb policy.

macro_rules! verbs {
    ($($name:ident),+ $(,)?) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub enum Verb {
            $($name),+
        }

        impl Verb {
            pub(crate) fn from_method(method: &str) -> Option<Self> {
                match method { $(stringify!($name) => Some(Self::$name),)+ _ => None }
            }
        }

        #[cfg(test)]
        impl Verb {
            pub(super) const ALL: &[Self] = &[$(Self::$name),+];

            pub(super) const fn name(self) -> &'static str {
                match self { $(Self::$name => stringify!($name)),+ }
            }
        }
    };
}

verbs! {
    ReadFences,
    OwnerCounterPage,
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

impl Verb {
    /// The verb of a gRPC path, by its method name.
    pub(crate) fn from_path(path: &str) -> Option<Self> {
        path.rsplit_once('/').and_then(|(_, method)| Self::from_method(method))
    }

    /// Whether this verb orders a write under the caller's retry key. The effect of its refusal covers every attempt
    /// under that key, so only a writer that compared the key's receipt can answer NOT_APPLIED.
    pub fn is_keyed_write(self) -> bool {
        matches!(self, Self::Submit | Self::Publish | Self::PublishPages)
    }

    /// Whether this verb can mutate durable state.
    pub fn is_mutating(self) -> bool {
        matches!(
            self,
            Self::Submit
                | Self::AdmitPublicationPart
                | Self::Publish
                | Self::Abandon
                | Self::PinFeed
                | Self::ReleaseFeedPin
                | Self::RaiseFloor
                | Self::Handoff
                | Self::RetirePool
                | Self::RotateGrantRoot
                | Self::Create
                | Self::Drop
                | Self::Fork
                | Self::DiscardFork
                | Self::Attach
                | Self::Restore
                | Self::SealTerminal
                | Self::Suspend
                | Self::PublishPages
                | Self::SwapFenceLineage
                | Self::FenceRegionLoss
                | Self::ImportRegionLoss
                | Self::RecordDestroyedRegion
                | Self::RebuildFenceRegisters
                | Self::DisposeFenceRebuildMember
                | Self::SetCellAccount
                | Self::CreateInstallation
                | Self::DeleteInstallation
                | Self::RegisterGrantRoot
                | Self::RemoveGrantRoot
                | Self::WidenGrantRoot
                | Self::RevokePrincipal
                | Self::Resume
                | Self::DecideLossHolds
        )
    }
}
