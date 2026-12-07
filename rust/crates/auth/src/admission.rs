use rtdb_value::{error::Result, timestamp::Timestamp};
use rtdb_trust::rights::{Right, RightSet};

use super::{Authority, DatabaseAccess, GrantKind, Principal, Scope, VerifiedLabelScope, VerifiedWorkloadGrant, forbidden};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Connect,
    Close,
    UnscopedRoute,
    Sql(DatabaseAccess),
    Query,
    Changes,
    Capabilities,
    ScopedAction,
    ExactRead,
    Transact,
    Transaction(DatabaseAccess),
    TxStatus,
    OriginalCustody,
    CreateDeployment,
    ManagedWorkload,
    StoreRoute,
    StoreReadRoute,
    Store(DatabaseAccess),
    StoreControl,
    StoreContract,
    FencedStore,
    Adapter,
    PoolAdapter,
}

pub enum Permit<'a> {
    Unscoped,
    Labelled(&'a VerifiedLabelScope),
    Workload(GrantView<'a>),
}

#[derive(Clone, Copy)]
pub struct GrantView<'a>(&'a VerifiedWorkloadGrant);

impl<'a> GrantView<'a> {
    pub fn grant(self) -> &'a VerifiedWorkloadGrant { self.0 }
    pub fn kind(self) -> GrantKind { self.0.kind() }

    pub fn check_attachment(self, database_id: [u8; 16], now: Timestamp) -> Result<()> {
        self.0.check_database_id(database_id)?;
        self.0.revalidate(now)
    }
}

impl Principal {
    pub fn rights_on(&self, database: &str) -> RightSet {
        match &self.authority {
            Authority::Configured { policy, .. } => policy.rights_on(database),
            Authority::Scoped { .. } => RightSet::NONE,
        }
    }

    pub fn may_handoff_writer(&self, database: &str) -> bool {
        self.rights_on(database).contains(Right::HandoffWriter)
    }

    fn authorize_configured(&self, user: &str, database: &str, access: DatabaseAccess) -> Result<()> {
        let rights = self.rights_on(database);
        let needed = match access {
            DatabaseAccess::Read => Right::Read,
            DatabaseAccess::Write => Right::Write,
        };
        if rights.contains(needed) {
            return Ok(());
        }
        if rights.contains(Right::Read) {
            Err(forbidden("xtdb.authz/read-only-grant", format!("{user} may only read database '{database}'")))
        } else {
            Err(forbidden("xtdb.authz/database-not-granted", format!("{user} has no access to database '{database}'")))
        }
    }

    pub fn permits(&self, verb: Verb, database: Option<&str>) -> Result<Permit<'_>> {
        match &self.authority {
            Authority::Configured { account, .. } => {
                if let Some((database, access)) = database.zip(verb.database_access()) {
                    self.authorize_configured(account.subject(), database, access)?;
                }
                Ok(Permit::Unscoped)
            }
            Authority::Scoped { scope: Scope::Labels(scope), .. } => {
                if !verb.allows_labels() {
                    return Err(forbidden("rtdb.auth/scoped-route", "The credential requires the scoped RTDB v1 route"));
                }
                if let Some(database) = database {
                    scope.admit_database_name(database)?;
                }
                Ok(Permit::Labelled(scope))
            }
            Authority::Scoped { scope: Scope::Workload(grant), .. } => {
                if matches!(verb, Verb::Sql(_)) {
                    return Err(forbidden("rtdb.auth/scoped-route", "The credential requires a scoped database route"));
                }
                grant.admit_route(verb, database)?;
                Ok(Permit::Workload(GrantView(grant)))
            }
        }
    }
}

impl Verb {
    fn database_access(self) -> Option<DatabaseAccess> {
        match self {
            Self::Query | Self::Changes | Self::ScopedAction => Some(DatabaseAccess::Read),
            Self::TxStatus => Some(DatabaseAccess::Write),
            Self::Sql(access) | Self::Store(access) | Self::Transaction(access) => Some(access),
            _ => None,
        }
    }

    fn allows_labels(self) -> bool {
        matches!(self, Self::Connect | Self::Close | Self::Query | Self::Changes | Self::Capabilities
            | Self::ScopedAction | Self::Transact | Self::Transaction(_) | Self::TxStatus
            | Self::StoreRoute | Self::StoreReadRoute)
    }
}

impl GrantKind {
    pub(super) fn allows(self, verb: Verb) -> bool {
        use Verb::*;
        match self {
            Self::Direct | Self::Footprint | Self::Feed | Self::Serving => matches!(verb, Connect | Close | Adapter | PoolAdapter),
            Self::Provisioning => matches!(verb, Connect | Close | StoreRoute | StoreReadRoute | StoreContract
                | Store(_) | PoolAdapter),
            Self::Store => matches!(verb, Connect | Close | StoreRoute | StoreReadRoute | StoreContract
                | Store(_) | FencedStore),
            Self::PlacementFence(_) => matches!(verb, Connect | StoreControl | StoreContract | FencedStore | PoolAdapter),
            Self::OriginalCustody => matches!(verb, Connect | OriginalCustody),
            Self::FundedAppointment => matches!(verb, Connect | Capabilities | Transact | TxStatus),
            Self::CustodyReader => matches!(verb, Connect | Query | Capabilities),
            Self::RootReader => matches!(verb, Connect | Query | Changes | Capabilities),
            Self::Assignment => matches!(verb, Connect | ManagedWorkload | TxStatus),
            Self::Create => matches!(verb, Connect | CreateDeployment),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::memory::MemoryBudget;

    #[test]
    fn exact_database_denial_takes_precedence_over_a_static_default() {
        let grants = [("*".to_owned(), RightSet::only(Right::Read).with(Right::Write)), ("closed".to_owned(), RightSet::NONE)].into();
        let caller = Principal::configured(crate::AccountIdentity::Local(crate::UserName::new("reader").unwrap()), crate::AccessPolicy::from_config(Some(grants)), &MemoryBudget::new(1 << 20)).unwrap();
        assert!(matches!(caller.permits(Verb::Query, Some("open")), Ok(Permit::Unscoped)));
        assert!(caller.permits(Verb::Query, Some("closed")).is_err());
    }

    #[test]
    fn workload_roles_only_admit_their_own_operations() {
        assert!(GrantKind::RootReader.allows(Verb::Changes));
        assert!(!GrantKind::CustodyReader.allows(Verb::Changes));
        assert!(!GrantKind::Assignment.allows(Verb::CreateDeployment));
        assert!(GrantKind::FundedAppointment.allows(Verb::TxStatus));
        assert!(!GrantKind::FundedAppointment.allows(Verb::ManagedWorkload));
        assert!(GrantKind::Provisioning.allows(Verb::PoolAdapter));
        assert!(!GrantKind::Store.allows(Verb::PoolAdapter));
    }
}
