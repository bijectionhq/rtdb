//! Each register family owns one declaration and uses that declaration for all keys.
use rtdb_cell_evidence::destruction_family::keeper_destruction_family;
use rtdb_register_schema::register::{Owner, RegisterKey, RegisterPrefix};
use rtdb_value::error::Result;

mod control_family;
pub use control_family::{ControlFamily, CreateOnlyScope, MembershipHistory};

const OWNER: Owner = rtdb_register_schema::register_owner!();

impl ControlFamily {
    pub const ALL: [Self; 59] = [
        Self::Route,
        Self::RouteName,
        Self::PoolClass,
        Self::PoolClassBalance,
        Self::RouteJournal,
        Self::RouteJournalBounds,
        Self::RoutePoolClosure,
        Self::RoutePoolDrain,
        Self::RoutePoolReference,
        Self::GenesisDatabase,
        Self::Name,
        Self::NameBinding,
        Self::DeclaredLoss,
        Self::DropEvidence,
        Self::TerminalSealEvidence,
        Self::QuarantineEvidence,
        Self::Member,
        Self::ControlMembers,
        Self::MembershipHistory(MembershipHistory::Delta),
        Self::MembershipHistory(MembershipHistory::Checkpoint),
        Self::MembershipSummary,
        Self::DueReport,
        Self::DueTimeIndex,
        Self::DueBuckets,
        Self::DueItemState,
        Self::FiredRowDues,
        Self::Receipt,
        Self::ReceiptWatermark,
        Self::ReceiptSweep,
        Self::ForkDisposition,
        Self::CensusFence,
        Self::ParkedSeal,
        Self::NameIndex,
        Self::Quarantine,
        Self::GrantRoots,
        Self::TerminalPrincipalRevocation,
        Self::PrincipalReceiptBirth,
        Self::PrincipalReceiptBirthFloor,
        Self::AuthorityCut,
        Self::FounderAuthority,
        Self::FounderTrust,
        Self::ReservationLimits,
        Self::PoolSigner,
        Self::LifecycleRetry,
        Self::RegionImport,
        Self::StoreAdmission,
        Self::PoolSegmentHold,
        Self::DestroyedKeeperStore,
        Self::EndedDatabase,
        Self::UnbornBirth,
        Self::PoolKekOrder,
        Self::PoolClockStatement,
        Self::ServedLog,
        Self::ServedExit,
        Self::ServedLogGivenUp,
    ];

    pub fn key(self, scope: &str, suffix: &[&str]) -> Result<RegisterKey> {
        self.declaration().key(scope, suffix)
    }

    pub fn prefix(self, scope: &str, suffix: &[&str]) -> Result<RegisterPrefix> {
        self.declaration().prefix(scope, suffix)
    }
}

#[test]
fn every_control_family_has_unique_name_and_declaring_crate_owner() {
    let mut names = std::collections::BTreeSet::new();
    for family in ControlFamily::ALL {
        let decl = family.declaration();
        let owner = if matches!(family, ControlFamily::DestroyedKeeperStore) { "rtdb-cell-evidence" } else { env!("CARGO_PKG_NAME") };
        assert_eq!(decl.owner().as_str(), owner);
        assert!(names.insert(decl.family()), "duplicate family name {}", decl.family());
        let key = family.key("scope-1", &["item"]).unwrap();
        assert!(key.as_str().starts_with("rtdb/"));
    }
}

