//! RPCs whose refusal effects use the shared verb policy.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod ingress_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table;

pub use table::Verb;

/// The names of the verbs. A test build does not compile while a verb is absent here.
macro_rules! verbs {
    ($($name:ident),+ $(,)?) => {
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

impl Verb {
    /// The verb of a gRPC path, by its method name.
    pub(crate) fn from_path(path: &str) -> Option<Self> {
        let start = ingress_step::method_start(path.as_bytes())?;
        Self::from_method(path.get(start..)?)
    }

    /// Whether this verb orders a write under the caller's retry key. The effect of its refusal covers every attempt
    /// under that key, so only a writer that compared the key's receipt can answer NOT_APPLIED.
    pub fn is_keyed_write(self) -> bool { table::is_keyed_write(self) }

    /// Whether this verb is a lifecycle order that its caller repeats.
    pub fn is_order(self) -> bool { table::is_order(self) }

    /// Whether a refusal of this verb leaves an earlier attempt at the order open, unless the order is `settled`.
    pub(crate) fn order_is_open(self, settled: bool) -> bool { table::order_is_open(self, settled) }

    /// Whether a refusal of this verb speaks of every attempt at the same write or order.
    pub fn is_repeatable(self) -> bool { table::is_repeatable(self) }

    /// Whether this verb can mutate durable state.
    pub fn is_mutating(self) -> bool { table::is_mutating(self) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_refusal_verb_round_trips_only_as_a_complete_method() {
        for &verb in Verb::ALL {
            let method = verb.name();
            assert_eq!(Verb::from_path(&format!("/服务/sub/{method}")), Some(verb));
            assert_eq!(Verb::from_path(&format!("/{method}")), Some(verb));
            assert_eq!(Verb::from_path(method), None);
            assert_eq!(Verb::from_path(&format!("/{method}/")), None);
            assert_eq!(Verb::from_path(&format!("/{method}.extra")), None);
        }
        assert_eq!(Verb::from_path(""), None);
        assert_eq!(Verb::from_path("/Submit/Read"), Some(Verb::Read));
    }
}
