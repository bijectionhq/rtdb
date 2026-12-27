//! Requests and admission for database births and fork attachments placed through control.

#[path = "placement_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod placement_step;

use std::time::Duration;

use async_trait::async_trait;
use rtdb_cell_records::{name::DatabaseName, pool_class::PoolClass, records::LifecycleOutcome, standing::ReceiptKey};
use rtdb_history::lineage::{BirthStatement, LineagePolicy};
use rtdb_domain::tenant::{TenantSelector, TenantSelectors};
use rtdb_value::census::CensusRegister;
use rtdb_store::register::{Db, NodeId, Pool};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

use super::copy_export::CopyExportProof;
use super::placed_caller::CallerProof;
use super::desk::{CallerScope, FounderProvision, LifecycleDesk, LifecycleRequest, OrderRefused};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedCreate<A = rtdb_domain::tenant::TenantSelectors> {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custody_edep: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_work_bound_micros: Option<u64>,
    pub ordering: rtdb_typed::reservation::DatabaseOrdering,
    pub pool_class: PoolClass,
    pub name: DatabaseName,
    pub database: Db,
    pub history_window: Option<Duration>,
    pub custody: rtdb_history::disposal::Custody,
    pub lineage_policy: LineagePolicy,
    pub statement: BirthStatement,
    pub census: CensusRegister,
    pub audience: A,
    /// The birth's explicit Erase and Export extensions, each naming a stable assigned key of the final audience.
    #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
    pub ceilings: rtdb_domain::tenant::ExplicitCeilings,
    pub feed_key: Vec<u8>,
}

impl<A> PlacedCreate<A> {
    pub fn map_audience<B>(self, admit: impl FnOnce(A) -> Result<B>) -> Result<PlacedCreate<B>> {
        let Self { custody_edep, stale_work_bound_micros, ordering, pool_class, name, database, history_window, custody, lineage_policy, statement, census, audience, ceilings, feed_key } = self;
        Ok(PlacedCreate {
            custody_edep, stale_work_bound_micros, ordering, pool_class, name, database, history_window, custody, lineage_policy, statement, census,
            audience: admit(audience)?, ceilings, feed_key,
        })
    }
}

#[async_trait]
pub trait BirthPlacement: Send + Sync {
    async fn create(&self, order: &ReceiptKey, request: PlacedCreate, proof: CallerProof) -> std::result::Result<LifecycleOutcome, OrderRefused>;
    /// Its receipt has a key of its own for every call, so a refusal says nothing about an earlier call.
    async fn create_database(&self, order: &ReceiptKey, request: DatabaseCreate) -> Result<LifecycleOutcome>;
    async fn attach(&self, request: PlacedAttach) -> std::result::Result<LifecycleOutcome, OrderRefused>;
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DatabaseCreate {
    pub name: DatabaseName,
    pub database: Db,
    /// The caller named `database`. Otherwise the pool planned it for this call alone.
    pub id_chosen: bool,
    pub actor: TenantSelector,
    pub statement: BirthStatement,
}

impl DatabaseCreate {
    /// Admits the exact founder request that `node`, a live member of `pool`, brought. The certificate proves the pool. The
    /// account is the node's word, because it proved itself to the node alone.
    pub async fn admit(self, desk: &LifecycleDesk, pool: Pool, node: NodeId, order: &ReceiptKey, now: i64) -> Result<LifecycleOutcome> {
        if !placement_step::names_database(self.database.0.as_u128()) {
            return Err(Anomaly::from_code(rtdb_head_look::errors::DATABASE_ID, "A database needs a nonzero database ID"));
        }
        let principal = rtdb_trust::actor::administrator_principal(&self.actor);
        if matches!(self.actor, TenantSelector::CapabilityKey { .. }) || order.principal != principal {
            return Err(Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The administration authority is unavailable"));
        }
        let records = desk.records();
        let cell = desk.cell();
        records.require_current_actor(cell, &self.actor).await?;
        let audience = TenantSelectors::provision(self.actor.clone(), None)?;
        let caller = CallerScope::Pool { principal, pool: pool.clone() };
        let request = LifecycleRequest::Create {
            founder: FounderProvision::Declare { stale_work_bound_micros: None, id_chosen: self.id_chosen },
            name: self.name,
            pool,
            history_window: None,
            planned: self.database,
            custody: rtdb_history::disposal::Custody::Managed,
            lineage_policy: LineagePolicy::Mutable,
            statement: self.statement,
            census: CensusRegister::ungrouped(),
            custody_edep: None,
            audience,
            // The audience is the administrator's proved account, which takes Erase and Export from configured grants.
            ceilings: rtdb_domain::tenant::ExplicitCeilings::NONE,
        };
        let outcome = desk.admit_placed(&caller, order, now, request, node).await;
        records.require_current_actor(cell, &self.actor).await.map_err(Anomaly::with_prior_use_unknown)?;
        outcome.map_err(Anomaly::from)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedAttach {
    pub child: Db,
    pub source: rtdb_cell_records::records::ForkSource,
    pub feed_key: Vec<u8>,
    pub name: Option<DatabaseName>,
    pub reservation: ReceiptKey,
    pub audience: PlacedAttachAudience,
    /// The extensions this Attach declares: a fresh audience carries only these, and inherited history keeps its
    /// source's, which a declaration may restate but never widen.
    #[serde(default, skip_serializing_if = "rtdb_domain::tenant::ExplicitCeilings::is_empty")]
    pub ceilings: rtdb_domain::tenant::ExplicitCeilings,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum PlacedAttachAudience {
    Inherited { audience: TenantSelectors, proof: CallerProof },
    Fresh { audience: TenantSelectors, proof: CopyExportProof },
}
