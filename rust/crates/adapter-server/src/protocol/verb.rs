//! The adapter verbs, named: which RPC of `rtdb.data.v1.Data` or `rtdb.cell.v1.Cell` answered, so that a refusal's
//! effect follows from its verb ([`super::status::effect_for`]).

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verb {
    Submit,
    AdmitPublicationPart,
    Publish,
    Abandon,
    Read,
    Changes,
    SealedChanges,
    SealedRead,
    PendingRowDues,
    PinFeed,
    ReleaseFeedPin,
    Handoff,
    EraseStatus,
    Heads,
    RetainedFootprint,
    RestorableFloors,
    RetainedFloor,
    RaiseFloor,
    LogicalCensus,
    PoolWatch,
    PoolHeadReplay,
    ArmedDeadlines,
    FiredDeadlines,
    FeedPosition,
    SealsAfter,
    RestoreChain,
    ForkFilterOpening,
    GrantRoots,
    RotateGrantRoot,
    Capabilities,
    ServingScope,
    Route,
    RouteChanges,
    RouteSnapshot,
    PoolEnvelope,
    RetirePool,
    ConfirmScopes,
    WatchSession,
    Create,
    Drop,
    Fork,
    DiscardFork,
    Attach,
    Restore,
    SealTerminal,
    BindSource,
    UnbindSource,
    Suspend,
    ReadSuspension,
    Resume,
}

impl Verb {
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
                | Self::BindSource
                | Self::UnbindSource
                | Self::Suspend
                | Self::Resume
        )
    }
}
