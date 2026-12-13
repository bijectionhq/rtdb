use std::collections::BTreeSet;

use rtdb_database::attached::TenantAccess;
use rtdb_format::census::CensusRegister;
use rtdb_store::register::{CasOutcome, Cell, Db, Pool, Tagged};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::names::PoolName;
use serde::{Deserialize, Serialize};

use super::{IdClaim, LifecycleAct, LifecycleDesk};
use crate::name::DatabaseName;
use crate::records::{ControlFamily, ControlRecords, DatabaseClass, LifecycleOutcome, NameRecord, NamedRecord};

/// One database whose initial pool, name and id are fixed by the cell's deployment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GenesisDatabase {
    pub name: DatabaseName,
    pub database_id: Db,
    pub pool: Pool,
    pub access: TenantAccess,
}

impl GenesisDatabase {
    pub(crate) fn validate_all(databases: &[Self]) -> Result<()> {
        let mut names = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for database in databases {
            PoolName::try_from(database.pool.to_string())?;
            crate::peer::data_pool(database.pool.as_str())?;
            if database.database_id.0.is_nil() || !names.insert(&database.name) || !ids.insert(database.database_id) {
                return Err(Anomaly::from_code(crate::errors::CONFIGURATION,
                    "Genesis databases need distinct names and distinct, non-nil database ids"));
            }
            if !matches!(&database.access, TenantAccess::Granted { principals }
                if principals.len() == 1 && principals.iter().all(|principal| !principal.trim().is_empty()))
            {
                return Err(Anomaly::from_code(crate::errors::CONFIGURATION,
                    "A genesis database requires exactly one creating principal"));
            }
        }
        Ok(())
    }

    pub(crate) fn conflict(&self) -> Anomaly {
        Anomaly::from_code(crate::errors::GENESIS_DATABASE_CONFLICT,
            format!("Genesis database {} ({}) conflicts with a prior binding or declaration", self.name, self.database_id))
    }

    pub(crate) fn matches_birth(&self, birth: &NamedRecord) -> bool {
        birth.name.as_deref() == Some(self.name.as_str())
            && birth.class == DatabaseClass::Data
            && birth.birth_access.as_ref() == Some(&self.access)
            && birth.provisioned.is_none()
            && birth.fork_source.is_none()
            && birth.succeeds.is_none()
    }

    pub(crate) async fn require_pending(&self, records: &ControlRecords, cell: &Cell) -> Result<()> {
        let key = ControlFamily::GenesisDatabase.key(cell.as_str(), &[self.name.as_str()])?;
        let record = records.store().family::<GenesisRecord>(ControlFamily::GenesisDatabase.declaration()).read(&key).await?;
        match record {
            Some(record) if record.value.database == *self && !record.value.created => Ok(()),
            Some(record) if record.value.database == *self => Err(Anomaly::from_code(crate::errors::ACT_OUTCOME,
                format!("Genesis already finished creating {}", self.name))),
            _ => Err(self.conflict()),
        }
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
        let GenesisDatabase { name, database_id, pool, access } = database;
        let key = ControlFamily::GenesisDatabase.key(self.cell.as_str(), &[name.as_str()])?;
        let register = self.records.store().family::<GenesisRecord>(ControlFamily::GenesisDatabase.declaration());
        let current = match register.read(&key).await? {
            Some(current) => current,
            None => {
                let pending = GenesisRecord { database: database.clone(), created: false };
                match register.create(&key, &pending).await? {
                    CasOutcome::Applied(tag) => Tagged { value: pending, tag },
                    CasOutcome::Conflict => register.read(&key).await?.ok_or_else(||
                        Anomaly::from_code(crate::errors::ACT_OUTCOME, format!("Genesis declaration for {name} is unavailable")))?,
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
            Some(NameRecord::Moved { .. }) => return Err(Anomaly::from_code(crate::errors::MOVE_IN_FLIGHT,
                format!("Genesis database {name} is moving"))),
            Some(_) if route.is_some() => {
                if !self.records.named(&self.cell, *database_id).await?
                    .is_some_and(|birth| database.matches_birth(&birth.value))
                {
                    return Err(database.conflict());
                }
            }
            Some(NameRecord::Dropped { .. } | NameRecord::Retiring { .. }) =>
                return Err(Anomaly::from_code(crate::errors::PLANNED_ENDED, format!("Genesis database {name} already ended"))),
            Some(NameRecord::Bound { .. }) | None => {
                if routed_pool != pool {
                    return Err(Anomaly::from_code(crate::errors::MOVE_IN_FLIGHT, format!("Genesis database {name} is moving")));
                }
                self.records.require_open_route_pool(&self.cell, pool).await?;
                let outcome = self.dispatch(pool, LifecycleAct::Create {
                    custody_edep: None,
                    name: name.clone(),
                    db: *database_id,
                    window: self.policy.resolve(None)?,
                    class: DatabaseClass::Data,
                    census: CensusRegister::ungrouped(),
                    access: access.clone(),
                    claim: IdClaim::Genesis,
                }).await?;
                if !matches!(outcome, LifecycleOutcome::Created { database, pool: ref born_pool, .. }
                    if database == *database_id && born_pool == pool)
                {
                    return Err(Anomaly::from_code(crate::errors::ACT_ANSWER, format!("Unexpected genesis outcome for {name}")));
                }
            }
        }
        let completed = GenesisRecord { database: database.clone(), created: true };
        // A CAS loss can only be another replica's completion of the same declaration.
        let _ = register.cas(&key, Some(&current.tag), &completed).await?;
        Ok(())
    }
}
