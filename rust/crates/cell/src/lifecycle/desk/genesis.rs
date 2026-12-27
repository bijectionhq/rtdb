#[path = "genesis_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod genesis_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod genesis_w34_step;
use genesis_w34_step::{Name, Need, Progress};

use std::collections::BTreeSet;

use rtdb_history::attachment::tenant_access::TenantAccess;
use rtdb_register_schema::register::RegisterKey;
use rtdb_store::register::{CasOutcome, Cell, Db, Expected, Pool, Tagged};
use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::names::PoolName;
use rtdb_domain::tenant::{AccountIncarnation, TenantSelectors};
use serde::{Deserialize, Serialize};

use super::{IdClaim, LifecycleAct, LifecycleDesk};
use rtdb_cell_membership::dispatch::DispatchBudget;
use rtdb_cell_registers::name::DatabaseName;
use rtdb_history::lineage::{BirthStatement, LineagePolicy};
use rtdb_cell_records::records::ControlFamily;
use rtdb_cell_registers::records::{ControlRecords, LifecycleOutcome, NameRecord, NamedRecord};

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
            rtdb_cell_registers::pool_name::data_pool(database.pool.as_str())?;
            let (new_name, new_id) = (names.insert(&database.name), ids.insert(database.database_id));
            if !genesis_w34_step::is_distinct(database.database_id.0.is_nil(), new_name, new_id) {
                return Err(Anomaly::from_code(rtdb_cell_registers::errors::CONFIGURATION,
                    "Genesis databases need distinct names and distinct, non-nil database ids"));
            }
            Self::validate_access(database)?;
        }
        Ok(())
    }

    fn validate_access(database: &Self) -> Result<()> {
        let GenesisCreator::Granted { subject, .. } = &database.access;
        if subject.trim().is_empty() || subject.contains('\0') {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::CONFIGURATION,
                "A genesis database requires a named creating account"));
        }
        // The creator is a local account, so every capability key an extension names is one of the tenant grants.
        let within = database.tenant_grants.as_ref().map(|grants| database.explicit_ceilings.require_within(grants).is_ok());
        if !genesis_w34_step::is_granted(database.explicit_ceilings.is_empty(), within) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::CONFIGURATION,
                "A genesis explicit ceiling names a distinct capability key of the database's tenant grants"));
        }
        Ok(())
    }

    pub(crate) fn conflict(&self) -> Anomaly {
        Anomaly::from_code(rtdb_cell_registers::errors::GENESIS_DATABASE_CONFLICT,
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
            mutable: birth.lineage_policy == LineagePolicy::Mutable,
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
            Anomaly::from_code(rtdb_cell_registers::errors::GENESIS_DATABASE_CONFLICT,
                format!("Genesis database {name} ({db}) conflicts with a prior binding or declaration"))
        })?;
        genesis_step::pending(record.created, record.database).map_err(|()| {
            Anomaly::from_code(rtdb_cell_registers::errors::ACT_OUTCOME, format!("Genesis already finished creating {name}"))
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

/// What genesis reads in the record of its name.
fn name_of(record: &NameRecord) -> Name {
    match record {
        NameRecord::Bound { .. } => Name::Bound,
        NameRecord::Moved { .. } => Name::Moved,
        NameRecord::Dropped { .. } | NameRecord::Retiring { .. } => Name::Ended,
    }
}

fn is_moving(name: &DatabaseName) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::MOVE_IN_FLIGHT, format!("Genesis database {name} is moving"))
}

impl LifecycleDesk {
    /// The declaration that stands under the name of `database`: the first one, whoever made it.
    async fn genesis_declaration(&self, database: &GenesisDatabase, key: &RegisterKey) -> Result<Tagged<GenesisRecord>> {
        let register = self.records.store().family::<GenesisRecord>(ControlFamily::GenesisDatabase.declaration());
        if let Some(current) = register.read(key).await? { return Ok(current); }
        let pending = GenesisRecord { database: database.clone(), created: false };
        match register.create(key, &pending).await? {
            CasOutcome::Applied(tag) => Ok(Tagged { value: pending, tag }),
            CasOutcome::Conflict => register.read(key).await?.ok_or_else(|| Anomaly::from_code(
                rtdb_cell_registers::errors::ACT_OUTCOME, format!("Genesis declaration for {} is unavailable", database.name))),
        }
    }

    /// Leaves the declared birth made, by this call or by an earlier one. `routed` is the pool that the route leads to.
    async fn finish_genesis(
        &self, database: &GenesisDatabase, access: TenantAccess, routed: Option<&Pool>, budget: &DispatchBudget,
    ) -> Result<()> {
        let GenesisDatabase { name, database_id, pool, statement, .. } = database;
        let home = genesis_w34_step::home(routed, pool);
        let bound = self.records.name(home, name.as_str()).await?;
        let found = bound.map(|bound| (bound.value.database() == *database_id, name_of(&bound.value)));
        match genesis_w34_step::need(found, routed.is_some(), home == pool) {
            Need::Conflict => Err(database.conflict()),
            Need::Moving => Err(is_moving(name)),
            Need::Ended => Err(Anomaly::from_code(rtdb_cell_registers::errors::PLANNED_ENDED, format!("Genesis database {name} already ended"))),
            Need::Compare => self.records.named(&self.cell, *database_id).await?
                .is_some_and(|birth| GenesisDatabase::matches_birth(name, &access, *statement, &birth.value))
                .then_some(()).ok_or_else(|| database.conflict()),
            Need::Create => self.create_genesis(database, &access, budget).await,
        }
    }

    pub(crate) async fn genesis_database(&self, database: &GenesisDatabase) -> Result<()> {
        let budget = &DispatchBudget::standard(&self.monotonic);
        let access = database.birth_access(&self.cell)?;
        let key = ControlFamily::GenesisDatabase.key(self.cell.as_str(), &[database.name.as_str()])?;
        let current = self.genesis_declaration(database, &key).await?;
        if current.value.database != *database {
            return Err(database.conflict());
        }

        let route = self.records.read_named_route(&self.cell, database.name.as_str()).await?;
        let routed = route.as_ref().map(|route| route.value.database.0.as_u128());
        match genesis_w34_step::progress(routed, database.database_id.0.as_u128(), current.value.created) {
            Progress::Conflict => return Err(database.conflict()),
            Progress::Finished => return Ok(()),
            Progress::Owed => {}
        }
        self.finish_genesis(database, access, route.as_ref().map(|route| &route.value.pool), budget).await?;
        let completed = GenesisRecord { database: database.clone(), created: true };
        let register = self.records.store().family::<GenesisRecord>(ControlFamily::GenesisDatabase.declaration());
        // A CAS loss can only be another replica's completion of the same declaration.
        let _ = register.cas(Expected::held(&current.tag), &completed).await?;
        Ok(())
    }

    async fn create_genesis(&self, database: &GenesisDatabase, access: &TenantAccess, budget: &DispatchBudget) -> Result<()> {
        let GenesisDatabase { name, database_id, pool, statement, .. } = database;
        self.records.require_open_route_pool(&self.cell, pool).await?;
        let outcome = self.dispatch(pool, LifecycleAct::Create {
            custody_edep: None,
            name: name.clone(),
            db: *database_id,
            window: self.policy.resolve(None)?,
            custody: rtdb_history::disposal::Custody::Standalone, lineage_policy: LineagePolicy::Mutable,
            access: access.clone(),
            statement: *statement,
            claim: IdClaim::Genesis,
        }, budget).await?;
        let born = match &outcome {
            LifecycleOutcome::Created { database, pool: born_pool, .. } => Some((database.0.as_u128(), born_pool == pool)),
            _ => None,
        };
        if !genesis_w34_step::is_declared_birth(born, database_id.0.as_u128()) {
            return Err(Anomaly::from_code(rtdb_cell_registers::errors::ACT_ANSWER, format!("Unexpected genesis outcome for {name}")));
        }
        Ok(())
    }
}
