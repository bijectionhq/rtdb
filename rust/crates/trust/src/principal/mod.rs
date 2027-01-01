//! Who acts, and what the actor may do to a database.
//!
//! A [`Principal`] is an account that a configuration names, or a database role authenticated by the listener. This module decides
//! its rights, its stable actor and the retry-key space it owns. It proves nobody: `rtdb-auth` checks passwords,
//! asks identity providers and reads login rules, and gives the proved account here. So a database that has no listener and
//! no network links Trust alone.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod policy_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod principal_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod principal_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod principal_w46_step;
pub mod errors;

use std::collections::{BTreeMap, BTreeSet};
use principal_w46_step::DatabaseControl;
use rtdb_domain::typed_tables::TableName;
use std::sync::Arc;

use async_trait::async_trait;
use bijection_effects::WallTime;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_crypto::KeyDigest;
use rtdb_domain::tenant::AccountIncarnation;
use crate::{
    acl::{Coverage},
    actor::OwnerId,
    rights::{Grant, Right, RightSet},
    session::DatabaseSession,
};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_domain::scope::{ScopeFilter}};
use serde::{Deserialize, Serialize};

pub const ROOT_USERNAME: &str = "rtdb";

/// A configured account's admitted read of one database, which only its authenticated [`Principal`] produces.
pub struct ConfiguredRead {
    scope: ScopeFilter,
}

impl ConfiguredRead {
    pub fn reader_scope(&self) -> &ScopeFilter {
        &self.scope
    }
}

/// One whole footprint admitted by a configured account's current grant.
pub struct ConfiguredFootprint {
    _private: (),
}

pub const ROW_VISIBILITY: &str = "row-visibility";

/// Admits a read projection that has no row visibility filter.
pub fn require_unrestricted_read(scope: &ScopeFilter) -> Result<()> {
    if *scope == ScopeFilter::Database {
        return Ok(());
    }
    Err(hides_rows())
}

/// The refusal of an operation on the whole database to a caller that sees only some of its rows.
pub fn hides_rows() -> Anomaly {
    Anomaly::from_code(errors::RESTRICTED_READ_PROJECTION, "This operation requires unrestricted row visibility")
        .with_context("feature", ROW_VISIBILITY.into())
}

/// A configured ACL remains usable only while the host observes its revision.
pub struct CellPolicy {
    check_revision: Box<dyn Fn() -> Result<()> + Send + Sync>,
}

impl CellPolicy {
    pub fn new(check: impl Fn() -> Result<()> + Send + Sync + 'static) -> Self {
        Self { check_revision: Box::new(check) }
    }

    fn check(&self) -> Result<()> { (self.check_revision)() }
}

/// The method by which a login proves its account.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Method {
    Trust,
    Password,
    DeviceAuth,
    ClientCredentials,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PolicyGrant {
    pub rights: RightSet,
    control: DatabaseControl,
    read_tables: BTreeSet<TableName>,
}

impl PolicyGrant {
    pub fn rights(rights: RightSet) -> Self {
        Self { rights, control: DatabaseControl::Denied, read_tables: BTreeSet::new() }
    }

    /// A table role conveys no authority on a database-wide path.
    pub fn table_reader(tables: BTreeSet<TableName>) -> Result<Self> {
        if !principal_w46_step::has_table_role(Some(tables.len())) {
            return Err(Anomaly::from_code(errors::DATABASE_NOT_GRANTED, "A table reader needs a named table"));
        }
        Ok(Self { read_tables: tables, ..Self::rights(RightSet::NONE) })
    }

    fn digest(&self, actor: &rtdb_domain::tenant::PrincipalIdentity, database: &str) -> [u8; 32] {
        use sha2::{Digest, Sha256};
        let grant = crate::actor::configured_grant(actor, database, self.rights, self.controls());
        if !principal_w46_step::has_table_role(Some(self.read_tables.len())) { return grant; }
        let mut hash = Sha256::new_with_prefix(b"rtdb/table-reader/v1\0");
        hash.update(grant);
        for table in &self.read_tables {
            for part in [&table.schema, &table.name] {
                hash.update((part.len() as u64).to_be_bytes());
                hash.update(part.as_bytes());
            }
        }
        hash.finalize().into()
    }

    /// Control authorizes whole-database operator actions.
    pub fn with_control(mut self) -> Result<Self> {
        self.control = principal_w46_step::grant_control(self.read_tables.len()).ok_or_else(|| {
            Anomaly::from_code(self::errors::DATABASE_NOT_GRANTED, "A table role cannot control the database")
        })?;
        Ok(self)
    }

    /// Whether it authorizes whole-database operator actions.
    pub fn controls(&self) -> bool { principal_w46_step::allows_control(Some(self.control)) }

    fn memory_bytes(&self) -> usize {
        self.read_tables.iter().fold(0usize, |bytes, table| {
            principal_w41_step::charge_table(bytes, table.schema.capacity(), table.name.capacity())
        })
    }
}

#[derive(Debug)]
pub struct AccessPolicy {
    default: PolicyGrant,
    overrides: BTreeMap<String, PolicyGrant>,
    retained: usize,
    some_footprint: bool,
}

impl PartialEq for AccessPolicy {
    fn eq(&self, other: &Self) -> bool {
        (&self.default, &self.overrides) == (&other.default, &other.overrides)
    }
}

impl Eq for AccessPolicy {}

impl AccessPolicy {
    pub fn new(default: RightSet, overrides: BTreeMap<String, RightSet>) -> Arc<Self> {
        Self::from_grants(
            PolicyGrant::rights(default),
            overrides.into_iter().map(|(db, rights)| (db, PolicyGrant::rights(rights))).collect(),
        )
    }

    pub fn from_grants(default: PolicyGrant, overrides: BTreeMap<String, PolicyGrant>) -> Arc<Self> {
        // Any principal can outlive the authenticator and retain the entire policy.
        let base = principal_w41_step::charged(default.memory_bytes(), size_of::<Self>(), size_of::<[usize; 2]>());
        let initial = (base, policy_step::include_footprint(false, default.rights));
        let (retained, some_footprint) = overrides.iter().fold(initial, |(bytes, seen), (name, grant)| {
            (
                principal_w41_step::charge_override(bytes, name.capacity(), grant.memory_bytes()),
                policy_step::include_footprint(seen, grant.rights),
            )
        });
        Arc::new(Self { default, overrides, retained, some_footprint })
    }

    /// The fixed policy of the single root account.
    pub fn superuser() -> Result<Arc<Self>> {
        let grant = PolicyGrant::rights(RightSet::ALL).with_control()?;
        Ok(Self::from_grants(grant, BTreeMap::new()))
    }

    /// The grant identities that enter the sorted policy revision for one configured account.
    /// Include the same implicit denial as [`Self::for_account`] if the map has no default.
    pub fn account_grant_ids<'a>(
        grants: &'a BTreeMap<String, PolicyGrant>, actor: &'a rtdb_domain::tenant::PrincipalIdentity,
    ) -> impl Iterator<Item = [u8; 32]> + 'a {
        let implicit = policy_step::needs_implicit_denial(grants).then(|| PolicyGrant::rights(RightSet::NONE).digest(actor, "*"));
        implicit.into_iter().chain(grants.iter().map(move |(database, grant)| grant.digest(actor, database)))
    }

    /// The policy that `grants` gives one account: no right at all where they name neither a database nor the default `*`.
    pub fn for_account(grants: Option<&BTreeMap<String, PolicyGrant>>) -> Arc<Self> {
        let mut overrides = grants.cloned().unwrap_or_default();
        let default = overrides.remove("*").unwrap_or_else(|| PolicyGrant::rights(RightSet::NONE));
        Self::from_grants(default, overrides)
    }

    pub fn grant_on(&self, database: &str) -> &PolicyGrant {
        self.deciding(database).1
    }

    /// The entry that decides `database`, with the name that it stands under in the configuration.
    fn deciding<'n>(&self, database: &'n str) -> (&'n str, &PolicyGrant) {
        policy_step::deciding(&self.overrides, &self.default, database)
    }

    pub fn rights_on(&self, database: &str) -> RightSet {
        self.grant_on(database).rights
    }

    /// Whether the default or any named database grants the read of a whole footprint.
    fn grants_some_footprint(&self) -> bool {
        self.some_footprint
    }

    /// The stable identity of the configured entry that decides `database` for the proved `actor`.
    pub fn grant_id_on(&self, actor: &rtdb_domain::tenant::PrincipalIdentity, database: &str) -> [u8; 32] {
        let (key, grant) = self.deciding(database);
        grant.digest(actor, key)
    }

    fn memory_bytes(&self) -> usize {
        self.retained
    }
}


#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct UserName(String);

impl UserName {
    pub fn new(name: &str) -> Result<Self> {
        if !principal_step::local_name(name.len(), name.contains('\0')) {
            return Err(Anomaly::from_code(self::errors::USER_NAME, "A user name must be nonempty and contain no NUL"));
        }
        Ok(Self(name.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct OidcSub(String);

impl OidcSub {
    pub fn new(subject: &str) -> Result<Self> {
        if !principal_step::has_subject(subject.len()) {
            return Err(Anomaly::from_code(self::errors::OIDC_SUBJECT, "The OIDC subject must be nonempty"));
        }
        Ok(Self(subject.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub enum AccountIdentity {
    Oidc { issuer: String, sub: OidcSub },
    /// A local account of the node's configuration: its name, by which the same configuration lists its grants, and its
    /// incarnation, which separates the people a name was given to. A proved account always carries the incarnation
    /// its configuration lists; only a name trusted without proof that the configuration does not list has none. Such
    /// a name is no tenant member and no stable actor, and on a cell node it holds no grant
    /// (the configured policy digest refuses it).
    Local { name: UserName, incarnation: Option<AccountIncarnation> },
}

impl AccountIdentity {
    /// The single root account.
    pub fn root() -> Result<Self> {
        Ok(Self::Local { name: UserName::new(ROOT_USERNAME)?, incarnation: Some(AccountIncarnation::ROOT) })
    }

    pub fn subject(&self) -> &str {
        match self {
            Self::Oidc { sub, .. } => sub.as_str(),
            Self::Local { name, .. } => name.as_str(),
        }
    }

    fn memory_bytes(&self) -> usize {
        match self {
            Self::Oidc { issuer, sub } => principal_w41_step::charged(issuer.len(), sub.0.capacity(), 0),
            Self::Local { name, .. } => name.0.capacity(),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum Identity {
    Account(AccountIdentity),
    Key(KeyDigest),
}

/// The provider's proof of one account. It ends, and the provider alone can renew it.
#[async_trait]
pub trait CredentialRefresh: Send + Sync {
    /// Renews the proof once it has ended, and refuses unless the provider still names `subject`.
    async fn revalidate(&self, subject: &str) -> Result<()>;
}

/// An account returned by credential verification, with its provider proof lifetime.
#[derive(Clone)]
pub struct ProvedAccount {
    pub identity: AccountIdentity,
    /// What renews the proof with its provider, or none for an account that the node's own configuration proves.
    pub refresh: Option<Arc<dyn CredentialRefresh>>,
    /// The login that the rules let in, or none before they did.
    pub entry: Option<Entry>,
}

/// By which method a login was made and the name it was asked for: what the login rules are read for.
#[derive(Clone, Debug)]
pub struct Entry {
    pub by: Method,
    pub asked: Option<String>,
}

impl Entry {
    fn memory_bytes(&self) -> usize { self.asked.as_ref().map_or(0, String::capacity) }
}

impl std::fmt::Debug for ProvedAccount {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProvedAccount").field("identity", &self.identity).finish_non_exhaustive()
    }
}

impl ProvedAccount {
    pub fn subject(&self) -> &str { self.identity.subject() }
}

#[derive(Clone, Debug)]
pub enum TokenSubject {
    Account(ProvedAccount),
    KeyOnly,
}

enum Authority {
    Configured {
        account: AccountIdentity,
        policy: Arc<AccessPolicy>,
        proof: AccountProof,
        refresh: Option<Arc<dyn CredentialRefresh>>,
        cell: Option<Arc<CellPolicy>>,
        entry: Option<Entry>,
    },
    Role {
        bearer: TokenSubject,
        role: DatabaseSession,
    },
}

pub use principal_step::AccountProof;

/// What a node's configuration admits for one account. The code that proves accounts forms it, and nothing else.
pub struct ConfiguredAuthority {
    pub account: AccountIdentity,
    pub policy: Arc<AccessPolicy>,
    pub proof: AccountProof,
    pub refresh: Option<Arc<dyn CredentialRefresh>>,
    /// The recorded policy that every decision is read against, or none outside any cell.
    pub cell: Option<Arc<CellPolicy>>,
    pub entry: Option<Entry>,
}

impl Authority {
    fn receipt_owner(&self) -> OwnerId {
        match self {
            Self::Configured { account, .. }
            | Self::Role { bearer: TokenSubject::Account(ProvedAccount { identity: account, .. }), .. } => match account {
                AccountIdentity::Local { name, incarnation: Some(id) } => OwnerId::account(name.as_str(), id.as_bytes()),
                AccountIdentity::Local { name, incarnation: None } => OwnerId::named(name.as_str()),
                AccountIdentity::Oidc { issuer, sub } => OwnerId::oidc(issuer, sub.as_str()),
            },
            Self::Role { bearer: TokenSubject::KeyOnly, role } =>
                OwnerId::member(role.cell(), &role.subject_key()),
        }
    }
}

/// The tenant identity `account` names; none for a local name without an incarnation.
fn account_member(account: &AccountIdentity) -> Option<rtdb_domain::tenant::TenantMember<'_>> {
    use rtdb_domain::tenant::TenantMember;
    match account {
        AccountIdentity::Local { name, incarnation } =>
            incarnation.map(|incarnation| TenantMember::Local { subject: name.as_str(), incarnation }),
        AccountIdentity::Oidc { issuer, sub } => Some(TenantMember::Oidc { issuer: issuer.as_str(), subject: sub.as_str() }),
    }
}

pub struct Principal {
    authority: Authority,
    namespace: OwnerId,
    _reservation: Arc<MemoryReservation>,
}

impl Principal {
    /// The principal of an account that a node's configuration names.
    pub fn configured(authority: ConfiguredAuthority, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let ConfiguredAuthority { account, policy, proof, refresh, cell, entry } = authority;
        Self::admit(Authority::Configured { account, policy, proof, refresh, cell, entry }, memory)
    }

    /// The root account of a database that an application holds in its own process: it is in no cell, no login rule let it
    /// in, and no credential proves it.
    pub fn embedded_owner(memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::configured(ConfiguredAuthority {
            account: AccountIdentity::root()?, policy: AccessPolicy::superuser()?, proof: AccountProof::EmbeddedOwner,
            refresh: None, cell: None, entry: None,
        }, memory)
    }

    pub fn account_role(
        account: ProvedAccount,
        role: DatabaseSession,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        Self::admit(Authority::Role { bearer: TokenSubject::Account(account), role }, memory)
    }

    pub fn keyed(role: DatabaseSession, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::admit(Authority::Role { bearer: TokenSubject::KeyOnly, role }, memory)
    }

    fn coverage_memory_bytes(coverage: &Coverage) -> usize {
        match coverage {
            Coverage::Cell => 0,
            Coverage::KeyRanges { ranges } => ranges.iter().fold(0usize, |bytes, range| {
                let entry = principal_step::key_range_memory_bytes(range.start().len(), range.end().map_or(0, <[u8]>::len));
                principal_w41_step::charged(bytes, entry, 0)
            }),
            Coverage::Database { birth_key, .. } => birth_key.capacity(),
        }
    }

    fn bearer_sizes(bearer: &TokenSubject) -> Option<(usize, usize)> {
        match bearer {
            TokenSubject::Account(account) => Some((
                account.identity.memory_bytes(),
                account.entry.as_ref().map_or(0, Entry::memory_bytes),
            )),
            TokenSubject::KeyOnly => None,
        }
    }

    fn authority_heap_bytes(authority: &Authority) -> usize {
        match authority {
            Authority::Configured { account, policy, entry, .. } => principal_step::configured_heap_bytes(
                account.memory_bytes(),
                policy.memory_bytes(),
                entry.as_ref().map_or(0, Entry::memory_bytes),
            ),
            Authority::Role { bearer, role } => {
                let bearer_bytes = principal_step::bearer_heap_bytes(Self::bearer_sizes(bearer));
                principal_step::role_heap_bytes(
                    bearer_bytes,
                    Self::coverage_memory_bytes(role.coverage()),
                    role.signed_token().len(),
                )
            }
        }
    }

    fn admit(authority: Authority, memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        let heap = Self::authority_heap_bytes(&authority);
        let bytes = principal_step::principal_allocation_bytes(heap, std::mem::size_of::<Self>()).ok_or_else(|| {
            Anomaly::from_code(self::errors::PRINCIPAL_ALLOCATION, "Principal allocation exceeds addressable memory")
        })?;
        let reservation = memory.reserve(bytes)?;
        let namespace = authority.receipt_owner();
        Ok(Arc::new(Self { authority, namespace, _reservation: reservation }))
    }

    pub fn identity(&self) -> Identity {
        match &self.authority {
            Authority::Configured { account, .. }
            | Authority::Role { bearer: TokenSubject::Account(ProvedAccount { identity: account, .. }), .. } => {
                Identity::Account(account.clone())
            }
            Authority::Role { bearer: TokenSubject::KeyOnly, role } => {
                Identity::Key(role.subject_key())
            }
        }
    }

    pub fn account(&self) -> Option<&AccountIdentity> {
        match &self.authority {
            Authority::Configured { account, .. }
            | Authority::Role { bearer: TokenSubject::Account(ProvedAccount { identity: account, .. }), .. } => Some(account),
            Authority::Role { bearer: TokenSubject::KeyOnly, .. } => None,
        }
    }

    pub fn user_id(&self) -> Option<&str> {
        self.account().map(AccountIdentity::subject)
    }

    /// The tenant identity of this principal, independent of its operation rights.
    pub fn tenant_member(&self) -> Option<rtdb_domain::tenant::TenantMember<'_>> {
        use rtdb_domain::tenant::TenantMember;

        match &self.authority {
            Authority::Configured { account, proof, .. } => {
                if proof.identifies_member() { account_member(account) } else { None }
            }
            Authority::Role { bearer: TokenSubject::Account(account), .. } => account_member(&account.identity),
            Authority::Role { bearer: TokenSubject::KeyOnly, role } =>
                Some(TenantMember::CapabilityKey {
                    cell: role.cell(),
                    key_digest: role.subject_key(),
                }),
        }
    }

    /// The authenticated, stable actor of this principal in `realm`: the one derivation every actor-keyed structure
    /// (permit provenance, birth bindings) uses. A bearer names its cell and signed subject,
    /// a proved local account names its realm, name and incarnation, and an OIDC account its issuer-qualified identity.
    /// No grant, receipt-namespace input or label
    /// enters it. A named configured account, and a role for another cell have none.
    pub fn stable_actor(&self, realm: &rtdb_domain::names::CellName) -> Option<rtdb_domain::tenant::PrincipalIdentity> {
        rtdb_domain::tenant::PrincipalIdentity::from_member(realm, self.tenant_member()?)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn configured_account(&self) -> Option<&AccountIdentity> {
        match &self.authority {
            Authority::Configured { account, .. } => Some(account),
            Authority::Role { .. } => None,
        }
    }

    pub fn proved_account(&self) -> Option<ProvedAccount> {
        match &self.authority {
            Authority::Configured { account, proof, refresh, entry, .. } => proof.proves_account().then(|| {
                ProvedAccount { identity: account.clone(), refresh: refresh.clone(), entry: entry.clone() }
            }),
            Authority::Role { bearer: TokenSubject::Account(account), .. } => Some(account.clone()),
            Authority::Role { bearer: TokenSubject::KeyOnly, .. } => None,
        }
    }

    /// The login that let this principal in, or none where it holds its rights by its key alone or the embedding owns it.
    pub fn entry(&self) -> Option<&Entry> {
        match &self.authority {
            Authority::Configured { entry, .. } => entry.as_ref(),
            Authority::Role { bearer: TokenSubject::Account(account), .. } => account.entry.as_ref(),
            Authority::Role { bearer: TokenSubject::KeyOnly, .. } => None,
        }
    }

    pub fn is_keyed_only(&self) -> bool {
        matches!(self.authority, Authority::Role { bearer: TokenSubject::KeyOnly, .. })
    }

    pub fn requires_table_check(&self, database: &str) -> bool {
        let tables = match &self.authority {
            Authority::Configured { policy, .. } => Some(policy.grant_on(database).read_tables.len()),
            Authority::Role { .. } => None,
        };
        principal_w46_step::has_table_role(tables)
    }

    /// Only the decoded typed read that supplied every predicate may use this call-local principal.
    pub fn bind_table_read<'a>(
        &self, database: &str, tables: impl Iterator<Item = &'a TableName>, memory: &Arc<MemoryBudget>,
    ) -> Result<Arc<Self>> {
        let refused = || Anomaly::from_code(errors::DATABASE_NOT_GRANTED, "The read exceeds its table role");
        let Authority::Configured { account, policy, proof, refresh, cell, entry } = &self.authority else { return Err(refused()); };
        if let Some(cell) = cell { cell.check()?; }
        let allowed = &policy.grant_on(database).read_tables;
        let mut requested = tables.peekable();
        let nonempty = requested.peek().is_some();
        let covered = requested.all(|table| allowed.contains(table));
        let read = principal_w46_step::table_read_rights(nonempty, covered).ok_or_else(refused)?;
        Self::configured(ConfiguredAuthority {
            account: account.clone(), proof: *proof, cell: cell.clone(), refresh: refresh.clone(), entry: entry.clone(),
            policy: AccessPolicy::new(RightSet::NONE, [(database.to_owned(), read)].into()),
        }, memory)
    }

    pub fn role_session(&self) -> Option<&DatabaseSession> {
        match &self.authority {
            Authority::Role { role, .. } => Some(role),
            Authority::Configured { .. } => None,
        }
    }

    pub fn has_role_session(&self) -> bool {
        matches!(self.authority, Authority::Role { .. })
    }

    /// The namespace every keyed write of this principal is decided under, on every surface (Native, SQL, Data
    /// adapter): a function of its stable actor alone, so it survives a narrowed or widened grant, a
    /// reissued token and a new credential of the same actor. A receipt found there is disclosed
    /// only under the current credential's authorization and reader scope.
    pub fn receipt_owner(&self) -> OwnerId {
        self.namespace
    }

    pub fn rights_on(&self, database: &str) -> RightSet {
        policy_step::configured_rights(match &self.authority {
            Authority::Configured { policy, .. } => Some(policy.rights_on(database)),
            Authority::Role { .. } => None,
        })
    }

    /// The row visibility of this authority after admission to read the named database.
    /// A proved account beside a role does not contribute any configured rights.
    pub fn reader_scope(&self, database: &str) -> ScopeFilter {
        match &self.authority {
            Authority::Configured { policy, .. } => {
                let grant = policy.grant_on(database);
                grant.rights.reader_scope()
            }
            Authority::Role { role, .. } => role.reader_scope(),
        }
    }

    pub fn may_handoff_writer(&self, database: &str) -> bool {
        self.rights_on(database).contains(Right::HandoffWriter)
    }

    /// Checks the actor and possession of Erase.
    /// Role callers still admit the exact target, whose birth decides a birth-gated Erase.
    pub fn require_erasure(&self, database: &str) -> Result<()> {
        let rights = self.role_session().map_or_else(|| self.rights_on(database), DatabaseSession::held_rights);
        if principal_step::over_whole_database(self.tenant_member().is_some(), rights.contains(Right::Erase)) {
            return Ok(());
        }
        Err(Anomaly::from_code(self::errors::DATABASE_NOT_GRANTED, "Erasure requires authority over the whole database"))
    }

    pub fn decision_visibility(&self, database: &str) -> rtdb_domain::scope::DecisionScope {
        let rights = self.role_session().map_or_else(|| self.rights_on(database), DatabaseSession::rights);
        rights.decision_visibility()
    }

    /// Admits every right in `needed` under one configured grant, and returns the visibility the caller must enforce.
    /// An empty set admits nothing.
    pub fn authorize_scoped(&self, database: &str, needed: impl Into<RightSet>) -> Result<ScopeFilter> {
        let needed = needed.into();
        match &self.authority {
            Authority::Configured { account, policy, cell, .. } => {
                principal_w46_step::revision_gate(cell.as_deref().map(CellPolicy::check))?;
                let grant = policy.grant_on(database);
                let user = account.subject();
                match grant.rights.grant(needed) {
                    Grant::Whole => Ok(grant.rights.reader_scope()),
                    Grant::ReadOnly => Err(Anomaly::from_code(self::errors::READ_ONLY_GRANT, format!("{user} may only read database '{database}'"))),
                    Grant::Refused => Err(Anomaly::from_code(self::errors::DATABASE_NOT_GRANTED, format!("{user} has no access to database '{database}'"))),
                }
            }
            Authority::Role { .. } => Err(Anomaly::from_code(self::errors::ROLE_TARGET, "A role must be authorized against its target coordinates")),
        }
    }

    /// Admits a configured account's read of `database` against its current configured grant, for one answer page.
    pub fn configured_read(&self, database: &str) -> Result<ConfiguredRead> {
        Ok(ConfiguredRead { scope: self.authorize_scoped(database, Right::Read)? })
    }

    pub fn configured_footprint(&self, database: &str) -> Result<ConfiguredFootprint> {
        self.authorize_whole(database, Right::ReadFootprint)?;
        Ok(ConfiguredFootprint { _private: () })
    }

    /// Whether a configured account may read the footprint of any database at all. Each database is still judged by its name.
    pub fn reads_some_footprint(&self) -> Result<bool> {
        let Authority::Configured { policy, cell, .. } = &self.authority else { return Ok(false) };
        if let Some(cell) = cell {
            cell.check()?;
        }
        Ok(policy.grants_some_footprint())
    }

    pub fn authorize_control(&self, database: &str) -> Result<()> {
        let mark = match &self.authority {
            Authority::Configured { policy, cell, .. } => {
                principal_w46_step::revision_gate(cell.as_deref().map(CellPolicy::check))?;
                Some(policy.grant_on(database).control)
            }
            Authority::Role { .. } => None,
        };
        if principal_w46_step::allows_control(mark) {
            return Ok(());
        }
        Err(Anomaly::from_code(self::errors::DATABASE_NOT_GRANTED, "Database control is required"))
    }

    /// Admits a configured right for an operation with no row visibility filter.
    pub fn authorize_whole(&self, database: &str, right: Right) -> Result<()> {
        self.authorize_scoped(database, right).map(drop)
    }

    pub async fn revalidate(&self, now: Timestamp) -> Result<()> {
        match &self.authority {
            Authority::Configured { account, refresh, cell, .. } => {
                principal_w46_step::revision_gate(cell.as_deref().map(CellPolicy::check))?;
                if let Some(credentials) = refresh {
                    credentials.revalidate(account.subject()).await?;
                }
                Ok(())
            }
            Authority::Role { bearer, role } => {
                role.check(WallTime::from_micros(now.0))?;
                if let TokenSubject::Account(ProvedAccount { identity, refresh: Some(credentials), .. }) = bearer {
                    credentials.revalidate(identity.subject()).await?;
                    role.check(WallTime::from_micros(now.0))?;
                }
                Ok(())
            }
        }
    }
}

/// The refusal of a caller that nothing let in.
pub fn authentication_required() -> Anomaly {
    Anomaly::from_code(
        self::errors::NO_MATCHING_RULE,
        "Authentication is required",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_policies_charge_each_holder_for_the_map_and_only_compare_grants() {
        let reader = PolicyGrant::table_reader(BTreeSet::from([TableName { schema: "app".into(), name: "items".into() }])).unwrap();
        let footprint = PolicyGrant::rights(RightSet::only(Right::ReadFootprint));
        let mut name = String::with_capacity(4096);
        name.push_str("orders");
        let policy = AccessPolicy::from_grants(reader.clone(), [(name, footprint.clone())].into());
        let compact = AccessPolicy::from_grants(reader, [("orders".to_owned(), footprint)].into());
        assert_eq!(policy, compact);
        assert!(policy.memory_bytes() >= compact.memory_bytes() + 4000);
        assert!(policy.grants_some_footprint());
        assert!(AccessPolicy::superuser().unwrap().grants_some_footprint());
        assert!(!AccessPolicy::for_account(None).grants_some_footprint());

        let admit = |memory: &Arc<MemoryBudget>| Principal::configured(ConfiguredAuthority {
            account: AccountIdentity::root().unwrap(), policy: Arc::clone(&policy), proof: AccountProof::Named,
            refresh: None, cell: None, entry: None,
        }, memory);
        let budget = MemoryBudget::new(1 << 20);
        let first = admit(&budget).unwrap();
        let charge = budget.used_bytes();
        assert!(charge >= policy.memory_bytes() + size_of::<Principal>());
        assert!(admit(&MemoryBudget::new(charge - 1)).is_err());
        let second = admit(&budget).unwrap();
        assert_eq!(budget.used_bytes(), 2 * charge);
        drop(first);
        assert_eq!(budget.used_bytes(), charge);
        drop(second);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn borrowed_grant_ids_match_the_deciding_entries_of_each_account() {
        use rtdb_domain::tenant::PrincipalIdentity;

        let local = PrincipalIdentity::Local {
            realm: rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap(),
            subject: "alice".into(), incarnation: AccountIncarnation::from_bytes([1; 16]),
        };
        let oidc = PrincipalIdentity::Oidc { issuer: "https://issuer.example".into(), subject: "alice".into() };
        let table = TableName { schema: "app".into(), name: "items".into() };
        let reader = PolicyGrant::table_reader(BTreeSet::from([table])).unwrap();
        let control = PolicyGrant::rights(RightSet::only(Right::Read)).with_control().unwrap();
        let mut grants = BTreeMap::new();
        for entry in [None, Some(("orders", reader.clone())), Some(("*", control)), Some(("archive", reader))] {
            if let Some((key, grant)) = entry { grants.insert(key.to_owned(), grant); }
            let policy = AccessPolicy::for_account(Some(&grants));
            for actor in [&local, &oidc] {
                let mut expected = vec![policy.grant_id_on(actor, "unlisted")];
                for name in grants.keys().filter(|name| name.as_str() != "*") {
                    expected.push(policy.grant_id_on(actor, name));
                }
                let mut actual = AccessPolicy::account_grant_ids(&grants, actor).collect::<Vec<_>>();
                actual.sort_unstable();
                expected.sort_unstable();
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn whole_database_control_is_explicit_and_unavailable_to_table_readers() {
        let grant = PolicyGrant::rights(RightSet::ALL);
        assert!(!grant.controls());
        assert!(grant.with_control().unwrap().controls());
        let table = TableName { schema: "public".into(), name: "orders".into() };
        let reader = PolicyGrant::table_reader(BTreeSet::from([table])).unwrap();
        assert!(!reader.controls());
        assert!(reader.with_control().is_err());
    }

    /// C07-2: a name trusted without proof that the configuration does not list has no incarnation, so it is nobody's
    /// tenant member.
    #[test]
    fn a_local_account_without_an_incarnation_is_no_tenant_member() {
        let name = UserName::new("alice").unwrap();
        assert!(account_member(&AccountIdentity::Local { name: name.clone(), incarnation: None }).is_none());
        assert!(account_member(&AccountIdentity::Local { name, incarnation: Some(AccountIncarnation::ROOT) }).is_some());
    }

    #[test]
    fn embedded_ownership_identifies_a_member_without_proving_credentials() {
        assert!(AccountProof::EmbeddedOwner.identifies_member());
        assert!(!AccountProof::EmbeddedOwner.proves_account());
        assert!(!AccountProof::Named.identifies_member());
        assert!(!AccountProof::Named.proves_account());
        assert!(AccountProof::Proved.identifies_member());
        assert!(AccountProof::Proved.proves_account());
    }

    #[test]
    fn only_a_local_name_excludes_nul() {
        assert!(UserName::new("").is_err());
        assert!(OidcSub::new("").is_err());
        assert!(UserName::new("x\0y").is_err());
        assert!(OidcSub::new("x\0y").is_ok());
    }
}
