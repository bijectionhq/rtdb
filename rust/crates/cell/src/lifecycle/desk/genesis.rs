#[path = "genesis_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod genesis_step;

use std::collections::BTreeSet;

use rtdb_database::attached::TenantAccess;
use rtdb_format::census::CensusRegister;
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, Pool, Tagged};
use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::names::PoolName;
use rtdb_domain::tenant::{AccountIncarnation, TenantSelectors};
use serde::{Deserialize, Serialize};

use super::{IdClaim, LifecycleAct, LifecycleDesk};
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_records::name::DatabaseName;
use rtdb_history::lineage::{BirthStatement, DatabaseClass};
use rtdb_cell_records::records::{ControlFamily, ControlRecords, LifecycleOutcome, NameRecord, NamedRecord};

/// The one local account the deployment selects as this genesis database's creator: its name and its incarnation, the
/// nil UUID for the single root account.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum GenesisCreator {
    Granted { subject: String, incarnation: AccountIncarnation },
}

impl GenesisCreator {
    pub fn for_account(subject: impl rtdb_value::error::Wording, incarnation: AccountIncarnation) -> Self {
        Self::Granted { subject: subject.worded(), incarnation }
    }
}

/// One database whose initial pool, name and id are fixed by the cell's deployment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GenesisDatabase {
    pub name: DatabaseName,
    pub database_id: Db,
    pub pool: Pool,
    pub access: GenesisCreator,
    /// 64 lowercase hexadecimal digits, signed in the birth. RTDB never interprets it.
    pub statement: BirthStatement,
    pub stale_work_bound_micros: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "TenantSelectors::deserialize_present")]
    pub tenant_grants: Option<TenantSelectors>,
    /// Explicit Erase and Export extensions for stable assigned keys of the restricted audience.
    #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
    pub explicit_ceilings: rtdb_domain::tenant::ExplicitCeilings,
}

impl GenesisDatabase {
    pub(crate) fn validate_all(databases: &[Self]) -> Result<()> {
        let mut names = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for database in databases {
            PoolName::try_from(database.pool.to_string())?;
            rtdb_cell_records::pool_name::data_pool(database.pool.as_str())?;
            if database.database_id.0.is_nil() || !names.insert(&database.name) || !ids.insert(database.database_id) {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::CONFIGURATION,
                    "Genesis databases need distinct names and distinct, non-nil database ids"));
            }
            let GenesisCreator::Granted { subject, .. } = &database.access;
            if subject.trim().is_empty() || subject.contains('\0') {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::CONFIGURATION,
                    "A genesis database requires a named creating account"));
            }
            // The creator is a local account, so every capability key an extension names is one of the tenant grants.
            let granted = database.explicit_ceilings.is_empty() || database.tenant_grants.as_ref()
                .is_some_and(|grants| database.explicit_ceilings.require_within(grants).is_ok());
            if !granted {
                return Err(Anomaly::from_code(rtdb_cell_records::errors::CONFIGURATION,
                    "A genesis explicit ceiling names a distinct capability key of the database's tenant grants"));
            }
        }
        Ok(())
    }

    pub(crate) fn conflict(&self) -> Anomaly {
        Anomaly::from_code(rtdb_cell_records::errors::GENESIS_DATABASE_CONFLICT,
            format!("Genesis database {} ({}) conflicts with a prior binding or declaration", self.name, self.database_id))
    }

    fn audience(&self, cell: &Cell) -> Result<TenantSelectors> {
        let GenesisCreator::Granted { subject, incarnation } = &self.access;
        TenantSelectors::for_local(
            rtdb_domain::names::CellName::try_from(cell.to_string())?, subject, *incarnation, self.tenant_grants.clone(),
        )
    }

    pub(super) fn birth_access(&self, cell: &Cell) -> Result<TenantAccess> {
        let identities = self.audience(cell)?;
        self.explicit_ceilings.require_within(&identities)?;
        Ok(TenantAccess::restricted(identities, self.explicit_ceilings.clone()))
    }

    pub(crate) fn matches_birth(name: &DatabaseName, access: &TenantAccess, statement: BirthStatement, birth: &NamedRecord) -> bool {
        genesis_step::matches_birth(genesis_step::Birth {
            same_name: birth.name.as_deref() == Some(name.as_str()),
            data: birth.class == DatabaseClass::Data,
            standalone: birth.custody == rtdb_history::disposal::Custody::Standalone,
            same_access: birth.birth_access.as_ref() == Some(access),
            same_statement: birth.statement == Some(statement),
            provisioned: birth.provisioned.is_some(),
            forked: birth.fork_source.is_some(),
            successor: birth.succeeds.is_some(),
        })
    }

    pub(crate) async fn require_pending(
        records: &ControlRecords, cell: &Cell, pool: &Pool, name: &DatabaseName, db: Db, access: &TenantAccess,
        statement: BirthStatement,
    ) -> Result<Self> {
        let declared = Self::declared(records, cell, name, db, access, statement).await?;
        let matching = declared.filter(|record| genesis_step::in_pool(record.database.pool.as_str(), pool.as_str()));
        let record = genesis_step::required(matching).map_err(|()| {
            Anomaly::from_code(rtdb_cell_records::errors::GENESIS_DATABASE_CONFLICT,
                format!("Genesis database {name} ({db}) conflicts with a prior binding or declaration"))
        })?;
        genesis_step::pending(record.created, record.database).map_err(|()| {
            Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, format!("Genesis already finished creating {name}"))
        })
    }

    /// The deployment's declaration of this birth.
    async fn declared(
        records: &ControlRecords, cell: &Cell, name: &DatabaseName, db: Db, access: &TenantAccess, statement: BirthStatement,
    ) -> Result<Option<GenesisRecord>> {
        let key = ControlFamily::GenesisDatabase.key(cell.as_str(), &[name.as_str()])?;
        let record = records.store().family::<GenesisRecord>(ControlFamily::GenesisDatabase.declaration()).read(&key).await?;
        let Some(record) = record.map(|record| record.value) else { return Ok(None) };
        let declaration = &record.database;
        let same_id = genesis_step::same_database(declaration.database_id.0.as_u128(), db.0.as_u128());
        let same_name = genesis_step::same_name(declaration.name.as_str(), name.as_str());
        if !genesis_step::check_access(same_id, same_name) {
            return Ok(None);
        }
        let exact = genesis_step::exact_terms(declaration.birth_access(cell)? == *access, declaration.statement == statement);
        Ok(genesis_step::declaration(exact, record))
    }

    /// The pool in which genesis still has to finish `birth`. The declaration fixes name, id and pool for good, and the control
    /// process repeats it at every start. So an id that ended before genesis finished would refuse the deployment for good.
    pub(crate) async fn awaited_in(records: &ControlRecords, cell: &Cell, db: Db, birth: &NamedRecord) -> Result<Option<Pool>> {
        let (Some(name), Some(access), Some(statement)) = (birth.name.as_deref(), birth.birth_access.as_ref(), birth.statement) else {
            return Ok(None);
        };
        let Ok(name) = DatabaseName::parse(name) else { return Ok(None) };
        if !Self::matches_birth(&name, access, statement, birth) {
            return Ok(None);
        }
        let declared = Self::declared(records, cell, &name, db, access, statement).await?;
        Ok(declared.and_then(|record| genesis_step::awaited(record.created, record.database.pool)))
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GenesisRecord {
    database: GenesisDatabase,
    created: bool,
}

impl LifecycleDesk {
    pub(crate) async fn genesis_database(&self, database: &GenesisDatabase) -> Result<()> {
        let budget = &DispatchBudget::standard(&self.monotonic);
        let GenesisDatabase { name, database_id, pool, statement, .. } = database;
        let access = database.birth_access(&self.cell)?;
        let key = ControlFamily::GenesisDatabase.key(self.cell.as_str(), &[name.as_str()])?;
        let register = self.records.store().family::<GenesisRecord>(ControlFamily::GenesisDatabase.declaration());
        let current = match register.read(&key).await? {
            Some(current) => current,
            None => {
                let pending = GenesisRecord { database: database.clone(), created: false };
                match register.create(&key, &pending).await? {
                    CasOutcome::Applied(tag) => Tagged { value: pending, tag },
                    CasOutcome::Conflict => register.read(&key).await?.ok_or_else(||
                        Anomaly::from_code(rtdb_cell_records::errors::ACT_OUTCOME, format!("Genesis declaration for {name} is unavailable")))?,
                }
            }
        };
        if current.value.database != *database {
            return Err(database.conflict());
        }

        let route = self.records.read_named_route(&self.cell, name.as_str()).await?;
        if route.as_ref().is_some_and(|route| route.value.database != *database_id) {
            return Err(database.conflict());
        }
        if current.value.created {
            return Ok(());
        }
        let routed_pool = route.as_ref().map_or(pool, |route| &route.value.pool);
        let bound = self.records.name(routed_pool, name.as_str()).await?;
        match bound.as_ref().map(|bound| &bound.value) {
            Some(bound) if bound.database() != *database_id => return Err(database.conflict()),
            Some(NameRecord::Moved { .. }) => return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_IN_FLIGHT,
                format!("Genesis database {name} is moving"))),
            Some(_) if route.is_some() => {
                if !self.records.named(&self.cell, *database_id).await?
                    .is_some_and(|birth| GenesisDatabase::matches_birth(name, &access, *statement, &birth.value))
                {
                    return Err(database.conflict());
                }
            }
            Some(NameRecord::Dropped { .. } | NameRecord::Retiring { .. }) =>
                return Err(Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("Genesis database {name} already ended"))),
            Some(NameRecord::Bound { .. }) | None => {
                if routed_pool != pool {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::MOVE_IN_FLIGHT, format!("Genesis database {name} is moving")));
                }
                self.records.require_open_route_pool(&self.cell, pool).await?;
                let outcome = self.dispatch(pool, LifecycleAct::Create {
                    custody_edep: None,
                    name: name.clone(),
                    db: *database_id,
                    window: self.policy.resolve(None)?,
                    custody: rtdb_history::disposal::Custody::Standalone, class: DatabaseClass::Data,
                    census: CensusRegister::ungrouped(),
                    access: access.clone(),
                    statement: *statement,
                    claim: IdClaim::Genesis,
                }, budget).await?;
                if !matches!(outcome, LifecycleOutcome::Created { database, pool: ref born_pool, .. }
                    if database == *database_id && born_pool == pool)
                {
                    return Err(Anomaly::from_code(rtdb_cell_records::errors::ACT_ANSWER, format!("Unexpected genesis outcome for {name}")));
                }
            }
        }
        let completed = GenesisRecord { database: database.clone(), created: true };
        // A CAS loss can only be another replica's completion of the same declaration.
        let _ = register.cas(Expected::held(&current.tag), &completed).await?;
        Ok(())
    }
}
