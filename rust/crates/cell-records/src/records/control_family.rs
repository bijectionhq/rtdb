//! The register families of the control plane, and what each one declares.
//!
//! No two families share a name, so none reads or lists a record of another, and a family whose grant only creates never
//! replaces a record. `verification/verus/control_family` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use rtdb_register_schema::register::creates_only;
use rtdb_register_schema::register::{GrantClass, RegisterFamily, WriteDiscipline};

use super::OWNER;

/// Scope for control-plane register families whose grant class is structurally create-only for
/// pool nodes (`cell-create` or `pool-create`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CreateOnlyScope {
    Cell,
    Pool,
}

/// The append records and checkpoint shards retained by one pool membership history.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MembershipHistory {
    Delta,
    Checkpoint,
}

/// Every control-plane register family listed by `rtdb-cell-records` (T2, T46).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ControlFamily {
    /// Cell-scoped database placement, written only by settling a route journal entry.
    Route,
    /// Cell-scoped optional name binding independent of database placement.
    RouteName,
    /// The immutable placement class declared when a pool opens.
    PoolClass,
    /// One tenure and durable move intent per placement class.
    PoolClassBalance,
    /// Create-only route journal partitioned by pool, at consecutive positions within a partition.
    RouteJournal,
    /// Control-owned route journal CAS tip and retention floor for each pool.
    RouteJournalBounds,
    /// The permanent cell-scoped projection of a pool closure.
    RoutePoolClosure,
    /// The permanent admission fence set before draining a pool.
    RoutePoolDrain,
    /// Pool-local index of routes and admitted relocations for retirement and snapshots.
    RoutePoolReference,
    /// The control-owned commissioning record of one named genesis database.
    GenesisDatabase,
    /// Pool-scoped name state (`Bound | Dropped | Moved | Retiring`).
    Name,
    /// Cell-scoped create-only name/birth binding.
    NameBinding,
    /// Cell-scoped evidence published after a declared-loss seal.
    DeclaredLoss,
    /// Pool-scoped create-only drop evidence (its existence replaces `Sealed -> Dropped`).
    DropEvidence,
    /// Cell-scoped create-only terminal-seal evidence keyed by database and predecessor head version.
    TerminalSealEvidence,
    /// Cell-scoped create-only quarantine evidence referenced by `Standing`.
    QuarantineEvidence,
    /// Pool-scoped member record (`member/<node>`, no `alias/`), written by its own process. Control writes it once more,
    /// to settle a process that an operator states has ended.
    Member,
    /// Cell control replicas share one conditional roster in their reserved pool.
    ControlMembers,
    /// Pool-scoped membership history retained under the published summary's floors.
    MembershipHistory(MembershipHistory),
    /// Pool-scoped membership summary: the log head, the newest checkpoint, and every member's lease and load.
    MembershipSummary,
    /// Pool-scoped per-database due report record (`{position, set}` authority, T11a-I).
    DueReport,
    /// Pool-scoped due time index projection stamped with `ReportPosition`.
    DueTimeIndex,
    /// Pool-scoped due shard topology.
    DueBuckets,
    /// Pool-scoped due item execution / `Escalated` state (T34).
    DueItemState,
    /// Pool-scoped unified lifecycle receipt ordered by `issued_at` (T37).
    Receipt,
    /// Pool-scoped single `expired_through` receipt watermark (T37).
    ReceiptWatermark,
    /// Control-owned durable tenure, cursor, and backlog state for bounded pool receipt reclamation.
    ReceiptSweep,
    /// Cell-scoped monotone keeper-witnessed restore time fence.
    RestoreTimeFence,
    /// Per-database lifecycle decisions in the cell register bucket.
    DatabaseStanding,
    /// Cell-scoped evidence of a database's newest parked end.
    ParkedSeal,
    /// Cell-scoped create-only reverse index `(db -> pool/name)` used by register disposal.
    NameIndex,
    /// Cell-scoped mutable writer equivocation quarantine record (`Pending | Verified | Accepted`).
    Quarantine,
    /// The cell's grant root set: one register every pool admits chains under, written only by the control process.
    GrantRoots,
    /// Immutable terminal trust facts, keyed by authenticated Submit principal.
    TerminalPrincipalRevocation,
    /// Control's original birth for one full retry key in an authenticated principal's namespace.
    PrincipalReceiptBirth,
    /// Control's monotone keeper-witnessed lower bound for safe reclamation of expired bounded receipt births.
    PrincipalReceiptBirthFloor,
    /// The nondeletable authority cut and its verified closure evidence for one cell.
    AuthorityCut,
    /// Control-signed authority for a founder family.
    FounderAuthority,
    FounderTrust,
    ReservationLimits,
    /// A pool's activated signer slot, which only that pool trusts.
    PoolSigner,
    /// Pool-scoped lifecycle request retry receipt.
    LifecycleRetry,
    /// A replacement Cell's claims for one declared regional loss import: the source database's import record and the
    /// replacement database's source mapping.
    RegionImport,
    /// The RTDB builds that may write in one cell, by generation.
    StoreAdmission,
    /// Pool-scoped record that a moved database may still have segments on record that this pool wrote.
    PoolSegmentHold,
    /// Cell-scoped end of a database whose birth record disposal deleted.
    EndedDatabase,
    /// Cell-scoped trace of a birth that ended before its database was born.
    UnbornBirth,
    /// Who ordered the replacement of one KEK generation of a pool. Control alone reads and writes it.
    PoolKekOrder,
    /// What Control waits for in one pool before it deletes expired receipts, copied to where nodes may read it.
    PoolClockStatement,
    /// Pool-scoped record that a node keeps logs of its own on the pool's keepers, written before the first one is born.
    ServedLog,
    /// The last node of a pool that ended itself because its served log was lost.
    ServedExit,
    /// Cell-scoped operator statement that what the logs of an ended node still held is given up.
    ServedLogGivenUp,
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use vstd::string::axiom_new_strlit_view_id;

impl ControlFamily {
    /// The access policy for each family, independent of its key name and write discipline.
    pub open spec fn required_grant(self) -> GrantClass {
        match self {
            Self::Route | Self::RouteName | Self::RouteJournal | Self::RouteJournalBounds
            | Self::RoutePoolClosure | Self::RoutePoolDrain | Self::RoutePoolReference
            | Self::PoolClassBalance | Self::GenesisDatabase | Self::GrantRoots
            | Self::FounderAuthority | Self::FounderTrust | Self::ReservationLimits
            | Self::StoreAdmission | Self::PoolClockStatement | Self::ServedLogGivenUp => GrantClass::CellAdmin,
            Self::ReceiptSweep | Self::PrincipalReceiptBirth | Self::PrincipalReceiptBirthFloor
            | Self::AuthorityCut | Self::RegionImport | Self::PoolKekOrder => GrantClass::CellControlOnly,
            Self::TerminalPrincipalRevocation => GrantClass::CellTrustCreateOnly,
            Self::NameBinding | Self::DeclaredLoss | Self::TerminalSealEvidence | Self::QuarantineEvidence
            | Self::NameIndex | Self::EndedDatabase | Self::UnbornBirth => GrantClass::CellCreateOnly,
            Self::RestoreTimeFence | Self::ParkedSeal | Self::Quarantine | Self::DatabaseStanding => GrantClass::CellMutable,
            Self::Member => GrantClass::SelfOwned,
            Self::PoolClass => GrantClass::PoolCreateOnly,
            Self::Name | Self::DropEvidence | Self::ControlMembers | Self::MembershipHistory(_)
            | Self::MembershipSummary | Self::DueReport | Self::DueTimeIndex | Self::DueBuckets
            | Self::DueItemState | Self::Receipt | Self::ReceiptWatermark | Self::PoolSigner
            | Self::LifecycleRetry | Self::PoolSegmentHold | Self::ServedLog | Self::ServedExit => GrantClass::PoolMutable,
        }
    }

    /// Families with the same grant can differ in whether a writer may replace or delete a record.
    pub open spec fn required_discipline(self) -> WriteDiscipline {
        match self {
            Self::PoolClass | Self::RoutePoolClosure | Self::RoutePoolDrain | Self::QuarantineEvidence
            | Self::TerminalPrincipalRevocation | Self::EndedDatabase | Self::UnbornBirth
            | Self::ServedLogGivenUp => WriteDiscipline::CreateOnly,
            Self::RouteJournal | Self::RoutePoolReference | Self::NameBinding | Self::DeclaredLoss
            | Self::DropEvidence | Self::TerminalSealEvidence | Self::MembershipHistory(_)
            | Self::DueTimeIndex | Self::NameIndex | Self::PrincipalReceiptBirth
            | Self::ServedLog => WriteDiscipline::CreateThenDelete,
            Self::RouteName | Self::PoolClassBalance | Self::GenesisDatabase | Self::RouteJournalBounds
            | Self::ControlMembers | Self::MembershipSummary | Self::DueBuckets | Self::ReceiptWatermark
            | Self::ReceiptSweep | Self::GrantRoots | Self::PrincipalReceiptBirthFloor | Self::AuthorityCut
            | Self::FounderAuthority | Self::FounderTrust | Self::PoolSigner | Self::ReservationLimits
            | Self::RegionImport | Self::StoreAdmission | Self::PoolKekOrder | Self::PoolClockStatement
            | Self::ServedExit | Self::DatabaseStanding => WriteDiscipline::Cas,
            Self::Route | Self::Name | Self::Member | Self::DueReport | Self::DueItemState | Self::Receipt
            | Self::RestoreTimeFence | Self::ParkedSeal | Self::Quarantine | Self::LifecycleRetry
            | Self::PoolSegmentHold => WriteDiscipline::CasThenDelete,
        }
    }

    /// The envelope format that readers and writers use for each family.
    pub open spec fn required_format(self) -> u32 {
        match self {
            Self::RouteName | Self::PoolClass | Self::PoolClassBalance | Self::RoutePoolDrain
            | Self::DeclaredLoss | Self::DropEvidence | Self::ControlMembers | Self::MembershipHistory(_)
            | Self::DueReport | Self::DueTimeIndex | Self::DueBuckets | Self::DueItemState
            | Self::ReceiptWatermark | Self::RestoreTimeFence | Self::NameIndex | Self::Quarantine
            | Self::TerminalPrincipalRevocation | Self::AuthorityCut | Self::FounderTrust | Self::PoolSigner
            | Self::StoreAdmission | Self::PoolSegmentHold | Self::EndedDatabase | Self::UnbornBirth
            | Self::PoolKekOrder | Self::PoolClockStatement | Self::ServedLog | Self::ServedExit
            | Self::ServedLogGivenUp | Self::DatabaseStanding => 1,
            Self::RoutePoolClosure | Self::RoutePoolReference | Self::Name | Self::TerminalSealEvidence
            | Self::QuarantineEvidence | Self::MembershipSummary | Self::Receipt | Self::ParkedSeal
            | Self::ReservationLimits | Self::RegionImport => 2,
            Self::GenesisDatabase | Self::Member | Self::ReceiptSweep | Self::FounderAuthority => 3,
            Self::RouteJournal | Self::PrincipalReceiptBirthFloor => 4,
            Self::LifecycleRetry => 5,
            Self::Route | Self::RouteJournalBounds | Self::PrincipalReceiptBirth => 6,
            Self::GrantRoots => 9,
            Self::NameBinding => 12,
        }
    }
}

/// The control-plane family whose records are kept under `word`.
pub open spec fn family_named(word: Seq<char>) -> Option<ControlFamily> {
    if word == "route"@ {
        Some(ControlFamily::Route)
    } else if word == "route-name"@ {
        Some(ControlFamily::RouteName)
    } else if word == "route-journal"@ {
        Some(ControlFamily::RouteJournal)
    } else if word == "pool-class"@ {
        Some(ControlFamily::PoolClass)
    } else if word == "pool-class-balance"@ {
        Some(ControlFamily::PoolClassBalance)
    } else if word == "route-pool-reference"@ {
        Some(ControlFamily::RoutePoolReference)
    } else if word == "route-pool-closure"@ {
        Some(ControlFamily::RoutePoolClosure)
    } else if word == "route-pool-drain"@ {
        Some(ControlFamily::RoutePoolDrain)
    } else if word == "genesis-database"@ {
        Some(ControlFamily::GenesisDatabase)
    } else if word == "route-journal-bounds"@ {
        Some(ControlFamily::RouteJournalBounds)
    } else if word == "name"@ {
        Some(ControlFamily::Name)
    } else if word == "name-binding"@ {
        Some(ControlFamily::NameBinding)
    } else if word == "declared-loss"@ {
        Some(ControlFamily::DeclaredLoss)
    } else if word == "dropped"@ {
        Some(ControlFamily::DropEvidence)
    } else if word == "terminal-seal"@ {
        Some(ControlFamily::TerminalSealEvidence)
    } else if word == "quarantine-evidence"@ {
        Some(ControlFamily::QuarantineEvidence)
    } else if word == "member"@ {
        Some(ControlFamily::Member)
    } else if word == "control-members"@ {
        Some(ControlFamily::ControlMembers)
    } else if word == "membership-summary"@ {
        Some(ControlFamily::MembershipSummary)
    } else if word == "due-report"@ {
        Some(ControlFamily::DueReport)
    } else if word == "due-time"@ {
        Some(ControlFamily::DueTimeIndex)
    } else if word == "due-shards"@ {
        Some(ControlFamily::DueBuckets)
    } else if word == "due-item"@ {
        Some(ControlFamily::DueItemState)
    } else if word == "receipt"@ {
        Some(ControlFamily::Receipt)
    } else if word == "receipt-watermark"@ {
        Some(ControlFamily::ReceiptWatermark)
    } else if word == "receipt-sweep"@ {
        Some(ControlFamily::ReceiptSweep)
    } else if word == "restore-time-fence"@ {
        Some(ControlFamily::RestoreTimeFence)
    } else if word == "database-standing"@ {
        Some(ControlFamily::DatabaseStanding)
    } else if word == "parked-seal"@ {
        Some(ControlFamily::ParkedSeal)
    } else if word == "name-index"@ {
        Some(ControlFamily::NameIndex)
    } else if word == "quarantine"@ {
        Some(ControlFamily::Quarantine)
    } else if word == "grant-roots"@ {
        Some(ControlFamily::GrantRoots)
    } else if word == "terminal-principal-revocation"@ {
        Some(ControlFamily::TerminalPrincipalRevocation)
    } else if word == "principal-receipt-birth"@ {
        Some(ControlFamily::PrincipalReceiptBirth)
    } else if word == "principal-receipt-birth-floor"@ {
        Some(ControlFamily::PrincipalReceiptBirthFloor)
    } else if word == "authority-cut"@ {
        Some(ControlFamily::AuthorityCut)
    } else if word == "founder-authority"@ {
        Some(ControlFamily::FounderAuthority)
    } else if word == "founder-trust"@ {
        Some(ControlFamily::FounderTrust)
    } else if word == "pool-signer"@ {
        Some(ControlFamily::PoolSigner)
    } else if word == "lifecycle-retry"@ {
        Some(ControlFamily::LifecycleRetry)
    } else if word == "reservation-limits"@ {
        Some(ControlFamily::ReservationLimits)
    } else if word == "region-import"@ {
        Some(ControlFamily::RegionImport)
    } else if word == "store-admission"@ {
        Some(ControlFamily::StoreAdmission)
    } else if word == "pool-segment-hold"@ {
        Some(ControlFamily::PoolSegmentHold)
    } else if word == "ended-database"@ {
        Some(ControlFamily::EndedDatabase)
    } else if word == "unborn-birth"@ {
        Some(ControlFamily::UnbornBirth)
    } else if word == "pool-kek-order"@ {
        Some(ControlFamily::PoolKekOrder)
    } else if word == "pool-clock-statement"@ {
        Some(ControlFamily::PoolClockStatement)
    } else if word == "served-log"@ {
        Some(ControlFamily::ServedLog)
    } else if word == "served-exit"@ {
        Some(ControlFamily::ServedExit)
    } else if word == "served-log-given-up"@ {
        Some(ControlFamily::ServedLogGivenUp)
    } else if word == "membership-log"@ {
        Some(ControlFamily::MembershipHistory(MembershipHistory::Delta))
    } else if word == "membership-view"@ {
        Some(ControlFamily::MembershipHistory(MembershipHistory::Checkpoint))
    } else {
        None
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ControlFamily {
    /// Constructs a node-create-only [`RegisterFamily`] whose [`GrantClass`] is structurally
    /// derived from `scope` (`CellCreateOnly` or `PoolCreateOnly`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.class() == (if scope is Cell { GrantClass::CellCreateOnly } else { GrantClass::PoolCreateOnly }),
        out.holder().word() == "rtdb-cell-records"@,
        out.discipline() == write_discipline, out.name() == family@, out.version() == format,
    ))]
    pub const fn create_only(
        scope: CreateOnlyScope,
        write_discipline: WriteDiscipline,
        family: &'static str,
        format: u32,
    ) -> RegisterFamily {
        let grant_class = match scope {
            CreateOnlyScope::Cell => GrantClass::CellCreateOnly,
            CreateOnlyScope::Pool => GrantClass::PoolCreateOnly,
        };
        RegisterFamily::new(grant_class, write_discipline, OWNER, family, format)
    }

    /// Exhaustive declaration mapping every control family to its [`RegisterFamily`].
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        family_named(out.name()) == Some(self),
        out.holder().word() == "rtdb-cell-records"@,
        out.class() == self.required_grant(),
        out.discipline() == self.required_discipline(),
        out.version() == self.required_format(),
        creates_only(out.class()) ==> out.discipline() is CreateOnly || out.discipline() is CreateThenDelete,
        out.version() > 0,
    ))]
    pub const fn declaration(self) -> RegisterFamily {
        match self {
            Self::Route => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CasThenDelete, OWNER, "route", 6),
            Self::RouteName => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "route-name", 1),
            Self::RouteJournal => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateThenDelete, OWNER, "route-journal", 4),
            Self::PoolClass => Self::create_only(CreateOnlyScope::Pool, WriteDiscipline::CreateOnly, "pool-class", 1),
            Self::PoolClassBalance => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "pool-class-balance", 1),
            Self::RoutePoolReference => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateThenDelete, OWNER, "route-pool-reference", 2),
            Self::RoutePoolClosure => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "route-pool-closure", 2),
            Self::RoutePoolDrain => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "route-pool-drain", 1),
            Self::GenesisDatabase => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "genesis-database", 3),
            Self::RouteJournalBounds => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "route-journal-bounds", 6),
            Self::Name => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "name", 2),
            Self::NameBinding => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-binding", 12),
            Self::DeclaredLoss => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "declared-loss", 1),
            Self::DropEvidence => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "dropped", 1),
            Self::TerminalSealEvidence => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "terminal-seal", 2),
            Self::QuarantineEvidence => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "quarantine-evidence", 2),
            Self::Member => RegisterFamily::new(GrantClass::SelfOwned, WriteDiscipline::CasThenDelete, OWNER, "member", 3),
            Self::ControlMembers => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "control-members", 1),
            Self::MembershipHistory(history) => {
                let family = match history {
                    MembershipHistory::Delta => "membership-log",
                    MembershipHistory::Checkpoint => "membership-view",
                };
                RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, family, 1)
            }
            Self::MembershipSummary => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "membership-summary", 2),
            Self::DueReport => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "due-report", 1),
            Self::DueTimeIndex => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "due-time", 1),
            Self::DueBuckets => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "due-shards", 1),
            Self::DueItemState => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "due-item", 1),
            Self::Receipt => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "receipt", 2),
            Self::ReceiptWatermark => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "receipt-watermark", 1),
            Self::ReceiptSweep => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "receipt-sweep", 3,
            ),
            Self::RestoreTimeFence => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "restore-time-fence", 1),
            Self::DatabaseStanding => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::Cas, OWNER, "database-standing", 1),
            Self::ParkedSeal => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "parked-seal", 2),
            Self::NameIndex => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateThenDelete, "name-index", 1),
            Self::Quarantine => RegisterFamily::new(GrantClass::CellMutable, WriteDiscipline::CasThenDelete, OWNER, "quarantine", 1),

            Self::GrantRoots => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "grant-roots", 9),
            Self::TerminalPrincipalRevocation => RegisterFamily::new(
                GrantClass::CellTrustCreateOnly, WriteDiscipline::CreateOnly, OWNER, "terminal-principal-revocation", 1,
            ),
            Self::PrincipalReceiptBirth => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::CreateThenDelete, OWNER, "principal-receipt-birth", 6,
            ),
            Self::PrincipalReceiptBirthFloor => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "principal-receipt-birth-floor", 4,
            ),
            Self::AuthorityCut => RegisterFamily::new(
                GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "authority-cut", 1,
            ),
            Self::FounderAuthority => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "founder-authority", 3),
            Self::FounderTrust => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "founder-trust", 1),
            Self::PoolSigner => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "pool-signer", 1),
            Self::LifecycleRetry => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "lifecycle-retry", 5),
            Self::ReservationLimits => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "reservation-limits", 2),
            Self::RegionImport => RegisterFamily::new(GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "region-import", 2),
            Self::StoreAdmission => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "store-admission", 1),
            Self::PoolSegmentHold => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CasThenDelete, OWNER, "pool-segment-hold", 1),
            Self::EndedDatabase => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "ended-database", 1),
            Self::UnbornBirth => Self::create_only(CreateOnlyScope::Cell, WriteDiscipline::CreateOnly, "unborn-birth", 1),
            Self::PoolKekOrder => RegisterFamily::new(GrantClass::CellControlOnly, WriteDiscipline::Cas, OWNER, "pool-kek-order", 1),
            Self::PoolClockStatement => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::Cas, OWNER, "pool-clock-statement", 1),
            Self::ServedLog => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::CreateThenDelete, OWNER, "served-log", 1),
            Self::ServedExit => RegisterFamily::new(GrantClass::PoolMutable, WriteDiscipline::Cas, OWNER, "served-exit", 1),
            Self::ServedLogGivenUp => RegisterFamily::new(GrantClass::CellAdmin, WriteDiscipline::CreateOnly, OWNER, "served-log-given-up", 1),
        }
    }
}
