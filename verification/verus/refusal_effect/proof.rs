#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;
#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/ending.rs"]
pub mod ending;
#[path = "../../../rust/crates/adapter-services/src/protocol/status/class.rs"]
mod class;
#[path = "../../../rust/crates/adapter-services/src/protocol/status/effect.rs"]
mod effect;
#[path = "../../../rust/crates/adapter-services/src/protocol/verb/table.rs"]
mod table;
use table::Verb;

mod laws;

// The class reads only the constructor. An arbitrary token distinguishes invalid-request details
// so the subscription filter must preserve the one it received.
pub enum Reason {
    AppendEnvelopeExceeded(()), AssertFailed(()), BackupErased(()), BasisAfterPredecessor(()), BasisRetired(()),
    BirthEndedUnborn(()), BirthPoolUncovered(()), Busy(()), Cancelled(()), CapacityExceeded(()),
    CertificateRequired(()), ClockExhausted(()), ConfigurationDrift(()), Conflict(()), ConstraintAboveWriter(()),
    CounterBound(()), CounterType(()), CursorExpired(()), CutRetired(()), CutUnsealable(()), DatabaseIdTaken(()),
    Duplicate(()), EraseRetired(()), EraseStagingHeld(()), Erased(()), ErasedAggregateField(()), ErasureBehind(()),
    ErasureFenced(()), ErasureIssuedByAncestor(()), Expired(()), FeedPinLapsed(()), Fenced(()), Forbidden(()),
    ForkIdSpent(()), FounderAuthorityIntegrity(()), FounderUndeclared(()), FusionImageConflict(()),
    GenerationBelowFloor(()), GenerationEnded(()), Gone(()), GrantRootRotationNotAuthorized(()), HeadMoved(()),
    HistoryTruncated(()), IncarnationChanged(()), IncompatibleDefinition(()), IncompleteHistory(()),
    IndexBuilding(()), Internal(()), InvalidMutation(()), InvalidPredicate(()), InvalidReadWitness(()),
    InvalidRequest(u64), KeyConflict(()), KeyExpired(()), KeyMissing(()), LeadsTooFar(()),
    LifecycleCapabilityRequired(()), LimitExceeded(()), LogRegressed(()), MemberIpv4(()), Moved(()), NameTaken(()),
    NoBirthPool(()), NoDecision(()), NoStableActor(()), NotAFounder(()), NotAfterPredecessor(()), NotErasable(()),
    NotForkedAt(()), NotResident(()), NotSeat(()), NotWriter(()), OutOfWindow(()), OutsideWindow(()), Overloaded(()),
    PinConflict(()), PoolClosed(()), PoolNotEmpty(()), ProtectedRowUnreadable(()), PublicationWrongDatabase(()),
    RankedContinuationStale(()), ReadOvertaken(()), Redirect(()), ReplicationDiffers(()), ReservationDisabled(()),
    RestoreGivenUp(()), RetryAnotherPlace(()), RetryBirthRebound(()), RetryHistoryLost(()), RetryUnverifiable(()),
    RowPageUnbounded(()), SealUnavailable(()), SpanBusy(()), StagingExhausted(()), Suspended(()), Terminal(()),
    Unauthorized(()), Unavailable(()), Undone(()), Unindexed(()), UnitErasedSinceDecision(()), UnknownTable(()),
    UnrecordableDecision(()), Unsupported(()), VectorUncalibrated(()), VectorWork(()), VersionMismatch(()),
    Withdrawn(()), Withheld(()), WriterEpochStale(()), WriterQuarantined(()), ZeroVector(()),
}

#[path = "../../../rust/crates/adapter-services/src/protocol/status/reason.rs"]
mod reason;

fn main() {}
