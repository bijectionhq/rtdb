//! Each register family owns one declaration and uses that declaration for all keys.
use rtdb_register_schema::register::{Owner, RegisterKey, RegisterPrefix};
use rtdb_value::error::Result;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_family;
pub use control_family::{ControlFamily, CreateOnlyScope, MembershipHistory};

#[cfg_attr(verus_keep_ghost, verus_spec(ensures OWNER.word() == "rtdb-cell-records"@))]
const OWNER: Owner = rtdb_register_schema::register_owner!();

impl ControlFamily {
    pub const ALL: [Self; 53] = [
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
        Self::Receipt,
        Self::ReceiptWatermark,
        Self::ReceiptSweep,
        Self::RestoreTimeFence,
        Self::DatabaseStanding,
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
        assert_eq!(decl.owner().as_str(), env!("CARGO_PKG_NAME"));
        assert!(names.insert(decl.family()), "duplicate family name {}", decl.family());
    }
}

#[test]
fn control_addresses_preserve_the_declared_family_scope_and_suffix() {
    for family in ControlFamily::ALL {
        let decl = family.declaration();
        let suffix = &["partition", "item"];
        let key = family.key("scope-1", suffix).unwrap();
        assert!(key.as_str().starts_with("rtdb/"));
        assert_eq!(key, decl.key("scope-1", suffix).unwrap());
        assert_eq!(family.prefix("scope-1", suffix).unwrap(), decl.prefix("scope-1", suffix).unwrap());
        assert!(family.key("bad/scope", suffix).is_err());
        assert!(family.prefix("bad/scope", suffix).is_err());
        assert!(family.key("scope-1", &["partition", ""]).is_err());
        assert!(family.prefix("scope-1", &["partition", ""]).is_err());
    }
}

